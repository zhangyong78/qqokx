from __future__ import annotations

import json
import time
from decimal import Decimal, InvalidOperation

from PySide6.QtCore import QObject, QSettings, QThread, QTimer, Signal
from PySide6.QtWidgets import (QCheckBox, QDialog, QDialogButtonBox, QDoubleSpinBox,
    QFormLayout, QGroupBox, QHBoxLayout, QLabel, QLineEdit, QPushButton, QTextEdit, QVBoxLayout)

from okx_quant.btc_market_analyzer import load_btc_market_email_notifier
from okx_quant.okx_client import OkxRestClient
from roll_terminal_qt.runtime import load_runtime, profile_names
from okx_quant.market_price_alerts import (DEFAULT_SPOT_PAIRS, DEFAULT_PRICE_THRESHOLD, PriceAlertRule,
    merge_price_cooldown_state, send_price_alerts)
from okx_quant.market_opportunity_alerts import check_market_opportunities


def _number(value):
    try:
        result = Decimal(str(value))
        return result if result.is_finite() and result >= 0 else None
    except (InvalidOperation, ValueError, TypeError):
        return None


class _Worker(QThread):
    result_ready = Signal(object, object, object, object)

    def __init__(self, names, last_sent, recipient, price_rules=(), price_sent=None,
                 opportunity_state=None, flash_enabled=False, convertible_bond_enabled=False, client=None, parent=None):
        super().__init__(parent)
        self.names, self.last_sent = names, dict(last_sent)
        self.recipient = str(recipient or "").strip()
        self.price_rules = tuple(price_rules)
        self.price_sent = dict(price_sent or {})
        self.opportunity_state = dict(opportunity_state or {})
        self.flash_enabled = bool(flash_enabled)
        self.convertible_bond_enabled = bool(convertible_bond_enabled)
        self.client = client or OkxRestClient()

    def run(self):
        sent = merge_price_cooldown_state(self.last_sent, self.price_sent, replace_price_state=False)
        lines = []
        client = self.client
        notifier = load_btc_market_email_notifier()
        if self.price_rules:
            prices, price_lines = {}, []
            for rule in self.price_rules:
                try:
                    client.ensure_public_ws_market_watch(rule.inst_id, environment='live')
                    cached = client.get_cached_public_ticker_with_age(rule.inst_id, environment='live')
                    if cached is not None and cached[2] <= 30 and cached[1].last is not None:
                        prices[rule.inst_id] = cached[1].last
                    else:
                        prices[rule.inst_id] = client.get_ticker(rule.inst_id).last
                except Exception as exc:
                    price_lines.append(f'{rule.inst_id} | 报价未知，保留提醒状态：{exc}')
            rules = tuple(self.price_rules)
            def _send_price(subject, body):
                try:
                    return notifier is not None and notifier.send_message_sync(subject, body, recipients=(self.recipient,))
                except Exception:
                    return False
            next_price_sent, price_status = send_price_alerts(rules, prices, self.price_sent, _send_price)
            sent = merge_price_cooldown_state(sent, next_price_sent, replace_price_state=True)
            lines.extend(price_lines)
            lines.append('价格每15秒检查一次最新WS快照；无新鲜快照时回退REST。检查点之间的短暂越线仍可能漏检。')
            lines.extend(f'{key} | {value}' for key, value in price_status.items())
        for name in self.names:
            try:
                runtime = load_runtime(name)
                if runtime is None:
                    raise ValueError('账户配置不可用')
                env = runtime.environment
                account = client.get_account_overview(runtime.credentials, environment=env, prefer_cache=False)
                funding = client.get_funding_account_balances(runtime.credentials, environment=env)
                amounts = {}
                for item in funding:
                    ccy = str(item.get('ccy', '')).upper()
                    value = _number(item.get('availBal'))
                    if not ccy or value is None:
                        raise ValueError('资金账户可用余额字段缺失或无效')
                    amounts[ccy] = amounts.get(ccy, Decimal(0)) + value
                lines.append(f'{name} | {env} | 仅检查资金账户可用余额；赚币账户不纳入')
                known_currencies = set()
                incomplete_liabilities = False
                for asset in account.details:
                    ccy = str(asset.ccy or '').upper()
                    known_currencies.add(ccy)
                    raw = asset.raw or {}
                    debt = _number(raw.get('liab'))
                    if debt is None:
                        incomplete_liabilities = True
                        lines.append(f'  {ccy} 负债未知，请检查接口字段')
                        continue
                    key = json.dumps([name, env, ccy], ensure_ascii=False)
                    if debt <= 0:
                        sent[key] = 0
                        continue
                    qty = amounts.get(ccy, Decimal(0))
                    eligible = qty > 0
                    if not eligible:
                        sent[key] = 0
                    now = time.time()
                    line = f'  {ccy} 负债 {debt} | 资金账户可用 {qty} | {"符合提醒" if eligible else "资金账户无余额"}'
                    if eligible and now - float(self.last_sent.get(key, 0)) >= 1800:
                        body = f'账户：{name} ({env})\n币种：{ccy}\n交易账户负债：{debt} {ccy}\n资金账户可用：{qty} {ccy}\n请核对后处理还债。'
                        try:
                            ok = notifier is not None and notifier.send_message_sync(f'[QQOKX] 交易机会邮件提醒 | 可还债资金 {name} {ccy}', body, recipients=(self.recipient,))
                        except Exception:
                            ok = False
                        if ok:
                            sent[key] = now
                            line += ' | 邮件已发送'
                        else:
                            line += ' | 邮件发送失败或邮件未配置，将重试'
                    elif eligible:
                        previous = float(self.last_sent.get(key, 0))
                        line += ' | 上次发送 ' + time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(previous))
                    lines.append(line)
                if not incomplete_liabilities:
                    for old_key in self.last_sent:
                        try:
                            old_name, old_env, old_ccy = json.loads(old_key)
                            if old_name == name and old_env == env and old_ccy not in known_currencies:
                                sent[old_key] = 0
                        except (ValueError, TypeError):
                            continue
            except Exception as exc:
                lines.append(f'{name} | 查询失败：{exc}')
        opportunity_state, opportunity_lines = check_market_opportunities(
            self.opportunity_state,
            lambda subject, body: bool(notifier and notifier.send_message_sync(subject, body, recipients=(self.recipient,))),
            recipient=self.recipient,
            flash_enabled=self.flash_enabled,
            convertible_bond_enabled=self.convertible_bond_enabled,
        ) if self.flash_enabled or self.convertible_bond_enabled else (self.opportunity_state, [])
        self.result_ready.emit(lines, sent, opportunity_state, opportunity_lines)


class DebtReminderMonitor(QObject):
    changed = Signal()

    def __init__(self, parent=None):
        super().__init__(parent)
        self.settings = QSettings('qqokx', 'roll-terminal-qt')
        # Migrate the previous built-in threshold once; preserve any other custom values.
        if str(self.settings.value('price-alert/default-version', '0')) != '1':
            for inst_id in DEFAULT_SPOT_PAIRS:
                key = f'price-alert/{inst_id}/threshold'
                try:
                    previous = Decimal(str(self.settings.value(key, '')))
                except (InvalidOperation, ValueError, TypeError):
                    continue
                if previous == Decimal('0.9990'):
                    self.settings.setValue(key, DEFAULT_PRICE_THRESHOLD)
            self.settings.setValue('price-alert/default-version', '1')
            self.settings.sync()
        self.worker = None
        self.client = OkxRestClient()
        self._debt_check_pending = False
        self._opportunity_check_pending = False
        self.lines = ['等待检查；检测条件：交易账户有负债，且资金账户存在相同币种的可用余额（> 0）。']
        self.opportunity_lines = ['闪赚 / 可转债提醒：已关闭']
        self.checked = ''
        try:
            self.sent = json.loads(str(self.settings.value('debt-reminder/sent', '{}')))
            if not isinstance(self.sent, dict):
                self.sent = {}
        except (ValueError, TypeError):
            self.sent = {}
        self.timer = QTimer(self)
        self.timer.setInterval(1800000)
        self.timer.timeout.connect(lambda: self.check(include_prices=False, include_opportunities=False))
        self.timer.start()
        self.price_timer = QTimer(self)
        self.price_timer.setInterval(15000)
        self.price_timer.timeout.connect(self.check_prices)
        self.price_timer.start()
        self.opportunity_timer = QTimer(self)
        self.opportunity_timer.setInterval(900000)
        self.opportunity_timer.timeout.connect(self.check_opportunities)
        self.opportunity_timer.start()
        QTimer.singleShot(3000, self.check)

    def enabled(self):
        return str(self.settings.value('debt-reminder/enabled', 'true')).lower() in ('true', '1')

    def price_rules(self):
        rules = []
        for inst_id in DEFAULT_SPOT_PAIRS:
            enabled = str(self.settings.value(f'price-alert/{inst_id}/enabled', 'true')).lower() in ('true', '1')
            try:
                threshold = Decimal(str(self.settings.value(f'price-alert/{inst_id}/threshold', DEFAULT_PRICE_THRESHOLD)))
            except (InvalidOperation, ValueError, TypeError):
                threshold = Decimal(0)
            if enabled and threshold > 0:
                rules.append(PriceAlertRule(inst_id, threshold, True))
        return tuple(rules)

    def flash_earn_enabled(self):
        return str(self.settings.value('trade-opportunity/flash-enabled', 'false')).lower() in ('true', '1')

    def convertible_bond_enabled(self):
        return str(self.settings.value('trade-opportunity/convertible-bond-enabled', 'false')).lower() in ('true', '1')

    def check(self, include_prices=True, include_debt=True, include_opportunities=True):
        price_rules = self.price_rules() if include_prices else ()
        debt_enabled = self.enabled() if include_debt else False
        flash_enabled = include_opportunities and self.flash_earn_enabled()
        convertible_bond_enabled = include_opportunities and self.convertible_bond_enabled()
        if not debt_enabled and not price_rules and not flash_enabled and not convertible_bond_enabled:
            return
        if self.worker is not None and self.worker.isRunning():
            if debt_enabled:
                self._debt_check_pending = True
            if flash_enabled or convertible_bond_enabled:
                self._opportunity_check_pending = True
            return
        available = profile_names() if debt_enabled else []
        selected = [s.strip() for s in str(self.settings.value('debt-reminder/accounts', '')).split(',') if s.strip()] if debt_enabled else []
        names = selected or available
        recipient = str(self.settings.value('debt-reminder/recipient', 'conystar@126.com'))
        price_sent = {key[6:]: value for key, value in self.sent.items() if key.startswith('price:')}
        debt_sent = {key: value for key, value in self.sent.items() if not key.startswith('price:')}
        try:
            opportunity_state = json.loads(str(self.settings.value('trade-opportunity/state', '{}')))
            if not isinstance(opportunity_state, dict):
                opportunity_state = {}
        except (ValueError, TypeError):
            opportunity_state = {}
        self.worker = _Worker(names, debt_sent, recipient, price_rules, price_sent, opportunity_state,
                              flash_enabled, convertible_bond_enabled, self.client, self)
        self.worker.result_ready.connect(self._receive)
        self.worker.finished.connect(self._after_worker_finished)
        self.worker.start()

    def check_prices(self):
        self.check(include_prices=True, include_debt=False, include_opportunities=False)

    def check_opportunities(self):
        self.check(include_prices=False, include_debt=False, include_opportunities=True)

    def _receive(self, lines, sent, opportunity_state, opportunity_lines):
        self.lines = lines or ['本轮未检查账户/价格提醒']
        self.checked = time.strftime('%Y-%m-%d %H:%M:%S')
        self.sent = dict(sent)
        self.settings.setValue('debt-reminder/sent', json.dumps(self.sent, ensure_ascii=False))
        self.settings.sync()
        if opportunity_lines:
            self.opportunity_lines = list(opportunity_lines)
        self.settings.setValue('trade-opportunity/state', json.dumps(opportunity_state, ensure_ascii=False))
        self.settings.sync()
        self.changed.emit()
    def _after_worker_finished(self):
        if self._debt_check_pending:
            self._debt_check_pending = False
            QTimer.singleShot(0, self.check)
        elif self._opportunity_check_pending:
            self._opportunity_check_pending = False
            QTimer.singleShot(0, self.check_opportunities)

    def stop(self):
        self.timer.stop()
        self.price_timer.stop()
        self.opportunity_timer.stop()
        if self.worker is not None and self.worker.isRunning():
            self.worker.wait(2000)
        self.client.close()

    def is_running(self):
        return self.worker is not None and self.worker.isRunning()


class DebtReminderDialog(QDialog):
    def __init__(self, monitor, parent=None):
        super().__init__(parent)
        self.monitor = monitor
        self.setWindowTitle('交易机会邮件提醒')
        self.resize(860, 600)
        layout = QVBoxLayout(self)
        self.enabled_box = QCheckBox('启用还债机会提醒')
        self.enabled_box.setChecked(monitor.enabled())
        layout.addWidget(self.enabled_box)
        form = QFormLayout()
        self.accounts = QLineEdit(str(monitor.settings.value('debt-reminder/accounts', '')))
        self.accounts.setPlaceholderText('留空监控全部账户；填写账户名，用英文逗号分隔')
        form.addRow('监控账户', self.accounts)
        self.recipient = QLineEdit(str(monitor.settings.value('debt-reminder/recipient', 'conystar@126.com')))
        form.addRow('提醒收件邮箱', self.recipient)
        layout.addLayout(form)
        debt_help = QLabel('还债检测：每30分钟检查一次。交易账户某币种负债大于 0，且资金账户同币种可用余额大于 0 时提醒；余额不设最低数量或 USDT 门槛。赚币账户不参与检测。持续符合条件时每30分钟重发，负债或资金余额归零后停止提醒。')
        debt_help.setWordWrap(True)
        layout.addWidget(debt_help)
        prices = QGroupBox('现货价格机会提醒（价格 ≤ 阈值时发送）')
        price_layout = QFormLayout(prices)
        self.price_inputs = {}
        for inst_id in DEFAULT_SPOT_PAIRS:
            row = QHBoxLayout()
            enabled = QCheckBox(f'监控 {inst_id}')
            enabled.setChecked(str(monitor.settings.value(f'price-alert/{inst_id}/enabled', 'true')).lower() in ('true', '1'))
            threshold = QDoubleSpinBox()
            threshold.setRange(0.0, 100000000)
            threshold.setDecimals(8)
            threshold.setValue(float(monitor.settings.value(f'price-alert/{inst_id}/threshold', DEFAULT_PRICE_THRESHOLD)))
            row.addWidget(enabled)
            row.addWidget(QLabel('触发价'))
            row.addWidget(threshold)
            price_layout.addRow(inst_id, row)
            self.price_inputs[inst_id] = (enabled, threshold)
        layout.addWidget(prices)
        layout.addWidget(QLabel('每15秒检查一次最新WS行情快照；无新鲜快照时使用REST。持续低价每30分钟重发；恢复后重新触发。两次检查之间的短暂越线、断网或程序退出期间都可能漏检。'))
        layout.addWidget(QLabel('本机与服务器分别保存提醒状态。请仅在一个运行实例启用邮件发送，避免跨机器重复邮件。'))
        opportunity_box = QGroupBox('市场机会提醒（本地默认关闭，服务器为主要运行端）')
        opportunity_layout = QVBoxLayout(opportunity_box)
        self.flash_enabled_box = QCheckBox('监控 OKX 闪赚活动：新活动及开始 / 结束倒计时邮件提醒')
        self.flash_enabled_box.setChecked(monitor.flash_earn_enabled())
        self.convertible_bond_enabled_box = QCheckBox('监控 A 股可转债：申购日 10:00、14:00 邮件提醒')
        self.convertible_bond_enabled_box.setChecked(monitor.convertible_bond_enabled())
        opportunity_layout.addWidget(self.flash_enabled_box)
        opportunity_layout.addWidget(self.convertible_bond_enabled_box)
        opportunity_layout.addWidget(QLabel('每15分钟检查一次公开活动页和当日可转债数据；数据源暂不可用时会记录错误并在下轮重试。'))
        layout.addWidget(opportunity_box)
        self.status = QTextEdit()
        self.status.setReadOnly(True)
        layout.addWidget(self.status)
        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Save | QDialogButtonBox.StandardButton.Close)
        check = QPushButton('立即检查')
        buttons.addButton(check, QDialogButtonBox.ButtonRole.ActionRole)
        check.clicked.connect(monitor.check)
        buttons.accepted.connect(self.save)
        buttons.rejected.connect(self.reject)
        layout.addWidget(buttons)
        monitor.changed.connect(self.refresh)
        self.refresh()

    def refresh(self):
        self.status.setPlainText(f'上次检查：{self.monitor.checked or "尚未检查"}\n' + '\n'.join(self.monitor.lines + self.monitor.opportunity_lines))

    def save(self):
        s = self.monitor.settings
        s.setValue('debt-reminder/enabled', self.enabled_box.isChecked())
        s.setValue('debt-reminder/accounts', self.accounts.text().strip())
        s.setValue('debt-reminder/recipient', self.recipient.text().strip())
        s.setValue('trade-opportunity/flash-enabled', self.flash_enabled_box.isChecked())
        s.setValue('trade-opportunity/convertible-bond-enabled', self.convertible_bond_enabled_box.isChecked())
        for inst_id, (enabled, threshold) in self.price_inputs.items():
            s.setValue(f'price-alert/{inst_id}/enabled', enabled.isChecked())
            s.setValue(f'price-alert/{inst_id}/threshold', threshold.value())
        s.sync()
        self.monitor.check()
        self.accept()
