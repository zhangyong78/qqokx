"""Readable, snapshot-based statistics for the local replay trainer."""
from __future__ import annotations

import copy
import json
import math
import tkinter as tk
from datetime import datetime
from tkinter import messagebox, simpledialog, ttk

from .replay_training import CHINA, HOUR, grouped_stats, trade_stats


STATUS = {'closed': '已平仓', 'open': '持仓中', 'pending': '待成交', 'cancelled': '已撤销'}
SOURCES = {'mouse': 'RR工具', '8': '快捷多', '9': '快捷空'}
GROUPS = {'交易方向': 'side', '交易理由': 'tags', '理由组合': 'combination', '开仓月份': 'month',
          '历年同月': 'calendar_month', '开仓来源': 'source', 'EMA233斜率': 'slope233',
          'EMA233位置': 'side233', '同侧确认根数': 'confirmation', '均线交叉': 'cross', '入场形态': 'patterns'}


def number(value, digits=2, signed=False):
    if value is None:
        return '—'
    if math.isinf(value):
        return '∞'
    return format(value, f'{"+" if signed else ""},.{digits}f')


def price(value):
    if value is None or value <= 0:
        return '—'
    return number(value, 2 if value >= 1 else 6 if value >= .001 else 10).rstrip('0').rstrip('.') if value < 1 else number(value)


def timestamp(value):
    return datetime.fromtimestamp(value / 1000, CHINA).strftime('%Y-%m-%d %H:%M') if value is not None else '—'


def net_pnl(trade):
    if trade.status != 'closed' or trade.exit is None:
        return None
    return (trade.exit - trade.entry) * (1 if trade.side == 'long' else -1) * trade.qty - trade.fees


class TradeNoteDialog(simpledialog.Dialog):
    def __init__(self, parent, trade):
        self.note = trade.note or ''
        super().__init__(parent, title=f'编辑复盘备注 · #{trade.id}')

    def body(self, frame):
        ttk.Label(frame, text='备注会在回放到这笔交易的入场 K 线时显示。').pack(anchor='w', pady=(0, 6))
        self.editor = tk.Text(frame, width=50, height=7, wrap='word', font=('Microsoft YaHei UI', 10))
        self.editor.pack(fill='both', expand=True)
        self.editor.insert('1.0', self.note)
        return self.editor

    def buttonbox(self):
        buttons = ttk.Frame(self, padding=8)
        buttons.pack(fill='x')
        ttk.Button(buttons, text='取消', command=self.cancel).pack(side='right')
        ttk.Button(buttons, text='保存备注', command=self.ok).pack(side='right', padx=6)
        self.bind('<Escape>', self.cancel)

    def apply(self):
        self.result = self.editor.get('1.0', 'end-1c').strip()


class ReplayStatisticsWindow:
    def __init__(self, owner):
        self.owner = owner
        self.win = tk.Toplevel(owner.win)
        self.win.title('模拟交易与统计')
        self.win.geometry('1280x820')
        self.win.minsize(980,650)
        style = ttk.Style(self.win)
        style.configure('ReplayStats.Treeview', font=('Microsoft YaHei UI',10), rowheight=30)
        style.configure('ReplayStats.Treeview.Heading', font=('Microsoft YaHei UI',10,'bold'))
        toolbar = ttk.Frame(self.win,padding=(12,8))
        toolbar.pack(fill='x')
        self.caption = tk.StringVar(self.win)
        ttk.Label(toolbar,textvariable=self.caption,font=('Microsoft YaHei UI',10)).pack(side='left')
        ttk.Button(toolbar,text='清除历史记录',command=lambda:owner.clear_history(self.win)).pack(side='right')
        ttk.Button(toolbar,text='刷新统计',command=self.refresh).pack(side='right',padx=6)
        cards = ttk.Frame(self.win,padding=(12,0,12,6))
        cards.pack(fill='x')
        self.cards = {}
        for col,(key,label) in enumerate((('count','已平仓 / 笔'),('win_rate','胜率'),('net_pnl','净盈亏 / U'),
                                          ('total_r','累计净 R'),('profit_factor','盈利因子 PF'),('max_drawdown_r','最大回撤 / R'))):
            cards.columnconfigure(col,weight=1,uniform='card')
            box = ttk.Frame(cards,relief='groove',borderwidth=1,padding=(12,8))
            box.grid(row=0,column=col,sticky='nsew',padx=(0,6))
            ttk.Label(box,text=label,font=('Microsoft YaHei UI',10)).pack(anchor='w')
            value = ttk.Label(box,font=('Microsoft YaHei UI',19,'bold'))
            value.pack(anchor='w',pady=(3,0))
            self.cards[key] = value
        self.summary = tk.StringVar(self.win)
        ttk.Label(self.win,textvariable=self.summary,font=('Microsoft YaHei UI',10),padding=(12,3)).pack(fill='x')
        ttk.Label(self.win,text='统计范围：当前回放时点已平仓单；净盈亏与 R 已扣手续费。PF = 盈利单净利润合计 ÷ 亏损单净亏损合计。',
                  padding=(12,3),wraplength=1100).pack(fill='x')
        tabs = ttk.Notebook(self.win)
        tabs.pack(fill='both',expand=True,padx=12,pady=(6,12))
        trades_page = ttk.Frame(tabs)
        groups_page = ttk.Frame(tabs)
        metrics_page = ttk.Frame(tabs)
        tabs.add(trades_page,text='  交易明细  ')
        tabs.add(groups_page,text='  分组统计  ')
        tabs.add(metrics_page,text='  全部指标与口径  ')
        actions = ttk.Frame(trades_page, padding=(0,6))
        actions.pack(fill='x')
        self.note_button = ttk.Button(actions, text='编辑复盘备注', command=self.edit_note)
        self.review_button = ttk.Button(actions, text='回看本笔', command=self.review_trade)
        self.delete_button = ttk.Button(actions, text='删除选中交易', command=self.delete_trade)
        for button in (self.note_button, self.review_button, self.delete_button):
            button.pack(side='left', padx=(0,6))
        split = ttk.Panedwindow(trades_page,orient='vertical')
        split.pack(fill='both',expand=True)
        table_box = ttk.Frame(split)
        detail_box = ttk.Frame(split)
        split.add(table_box,weight=3)
        split.add(detail_box,weight=2)
        self.trades_tree = self.table(table_box,(
            ('id','编号',55),('side','方向',55),('status','状态',70),('entry_ts','入场时间（北京）',143),
            ('exit_ts','退出时间（北京）',143),('entry','入场 / 挂单价',105),('exit','退出价',90),
            ('pnl','净盈亏(U)',95),('r','净R',75),('fees','手续费(U)',90),
            ('note','复盘备注',130),('reason','退出 / 撤销原因',150)))
        self.trades_tree.bind('<<TreeviewSelect>>',self.select_trade)
        detail_tabs = ttk.Notebook(detail_box)
        detail_tabs.pack(fill='both',expand=True,pady=(6,0))
        self.detail = self.text_tab(detail_tabs,'  本笔详情  ')
        self.raw = self.text_tab(detail_tabs,'  参数与开仓上下文快照  ')
        grouping = ttk.Frame(groups_page,padding=6)
        grouping.pack(fill='x')
        ttk.Label(grouping,text='分组维度').pack(side='left',padx=(0,8))
        self.group = ttk.Combobox(grouping,values=list(GROUPS),state='readonly',width=18)
        self.group.set('交易方向')
        self.group.pack(side='left')
        self.group.bind('<<ComboboxSelected>>',lambda _e:self.populate_groups())
        ttk.Label(grouping,text='理由 / 形态允许一笔归入多组，各组不可直接相加。').pack(side='left',padx=12)
        self.groups_tree = self.table(groups_page,(
            ('name','分组',240),('count','已平仓(笔)',100),('win','胜率',100),('pnl','净盈亏(U)',120),
            ('r','平均净R',110),('pf','PF',100),('dd','最大回撤(R)',130)))
        self.metrics_tree = self.table(metrics_page,(('name','指标',210),('value','数值',160),('meaning','计算口径',650)))
        self.refresh()

    def table(self, parent, columns):
        frame = ttk.Frame(parent)
        frame.pack(fill='both',expand=True)
        frame.rowconfigure(0,weight=1)
        frame.columnconfigure(0,weight=1)
        tree = ttk.Treeview(frame,columns=[c[0] for c in columns],show='headings',selectmode='browse',style='ReplayStats.Treeview')
        for key,label,width in columns:
            tree.heading(key,text=label)
            tree.column(key,width=width,minwidth=50,anchor='w' if key in ('name','meaning','reason','note') else 'center',stretch=key in ('reason','meaning','name'))
        tree.grid(row=0,column=0,sticky='nsew')
        ttk.Scrollbar(frame,orient='vertical',command=tree.yview).grid(row=0,column=1,sticky='ns')
        ttk.Scrollbar(frame,orient='horizontal',command=tree.xview).grid(row=1,column=0,sticky='ew')
        tree.configure(yscrollcommand=frame.grid_slaves(row=0,column=1)[0].set,
                       xscrollcommand=frame.grid_slaves(row=1,column=0)[0].set)
        tree.tag_configure('gain',foreground='#08734c')
        tree.tag_configure('loss',foreground='#bd303d')
        tree.tag_configure('pending',foreground='#8a5b12')
        tree.tag_configure('even',background='#f0f4f8')
        return tree

    def text_tab(self, tabs, title):
        frame = ttk.Frame(tabs)
        tabs.add(frame,text=title)
        text = tk.Text(frame,wrap='word',height=7,font=('Microsoft YaHei UI',10),padx=10,pady=8,relief='flat')
        scroll = ttk.Scrollbar(frame,orient='vertical',command=text.yview)
        text.configure(yscrollcommand=scroll.set)
        scroll.pack(side='right',fill='y')
        text.pack(fill='both',expand=True)
        return text

    @staticmethod
    def set_text(widget, value):
        widget.configure(state='normal')
        widget.delete('1.0','end')
        widget.insert('end',value)
        widget.configure(state='disabled')

    def refresh(self):
        session = self.owner.session
        selected = self.selected_trade() if getattr(self, 'session', None) is session else None
        self.session = session
        self.open_events = {event['payload']['id']: event for event in session.events if event['kind'] == 'open'}
        self.trades = copy.deepcopy(session.trades)
        self.stats = stats = trade_stats(self.trades)
        self.caption.set(f'{self.owner.loaded_symbol} · 统计快照 {timestamp(self.owner.bars[self.owner.session.cursor].ts)}（回放K线开盘时间）')
        has_closed = stats['count'] > 0
        for key,label in self.cards.items():
            value = stats[key]
            rendered = str(value) if key=='count' else f'{value:.1%}' if key=='win_rate' else number(value,signed=key in ('net_pnl','total_r'))
            if not has_closed and key!='count': rendered='—'
            label.configure(text=rendered,foreground=('#08734c' if value>0 else '#bd303d' if value<0 else '#334155') if key in ('net_pnl','total_r') else '#172a40')
        closed_fees=sum(t.fees for t in self.trades if t.status=='closed')
        self.summary.set(f'盈利 {stats["wins"]} 笔  ·  亏损 {stats["losses"]} 笔  ·  持平 {stats["breakeven"]} 笔  ·  '
                         f'持仓 {sum(t.status=="open" for t in self.trades)} 笔  ·  待成交 {sum(t.status=="pending" for t in self.trades)} 笔  ·  已平仓手续费 {number(closed_fees)} U')
        self.trades_tree.delete(*self.trades_tree.get_children())
        self.by_row = {}
        for index,t in enumerate(reversed(self.trades)):
            pending=t.status=='pending'
            entry=t.params.get('limit_entry') if pending else t.entry if t.entry_i>=0 else None
            pnl=net_pnl(t)
            row=str(index)
            self.by_row[row]=t
            tone='pending' if pending else 'gain' if pnl is not None and pnl>0 else 'loss' if pnl is not None and pnl<0 else ''
            note = ' '.join((t.note or '').split())
            note_preview = note[:12] + '…' if len(note) > 12 else note or '—'
            self.trades_tree.insert('', 'end',iid=row,values=(f'#{t.id}','多' if t.side=='long' else '空',STATUS.get(t.status,t.status),
                timestamp(t.entry_ts),timestamp(t.exit_ts),price(entry),price(t.exit),number(pnl,signed=True),number(t.r_multiple(),signed=True),number(t.fees),note_preview,t.reason or '—'),
                tags=tuple(tag for tag in (tone,'even' if index%2==0 else '') if tag))
        rows=self.trades_tree.get_children()
        if rows:
            row = next((row for row in rows if selected and self.by_row[row].id == selected.id), rows[0])
            self.trades_tree.selection_set(row)
            self.trades_tree.see(row)
        else:
            self.set_text(self.detail,'暂无交易记录。完成模拟交易后，这里会显示本笔的价格、风险、费用和交易理由。')
            self.set_text(self.raw,'暂无参数快照。')
        self.select_trade()
        self.populate_groups()
        self.populate_metrics()

    def selected_trade(self):
        selection = self.trades_tree.selection()
        return self.by_row.get(selection[0]) if selection else None

    def current_trade(self, selected):
        session = self.owner.session
        if selected and session is self.session:
            opening = self.open_events.get(selected.id)
            if opening is not None and any(event is opening for event in session.events):
                trade = next((trade for trade in session.trades if trade.id == selected.id), None)
                if trade is not None and trade.status == selected.status:
                    return trade
        self.refresh()
        messagebox.showinfo('交易列表已刷新', '回放状态已变化，请重新选择一笔交易。', parent=self.win)
        return None

    def edit_note(self):
        self.owner.pause()
        selected = self.selected_trade()
        trade = self.current_trade(selected)
        if trade is None:
            return
        note = TradeNoteDialog(self.win, trade).result
        if note is None or note == trade.note or self.current_trade(selected) is None:
            return
        if self.owner.save_trade_change(lambda: self.session.set_trade_note(trade.id, note),
                                        f'已保存模拟交易 #{trade.id} 的备注', self.win):
            self.refresh()

    def delete_trade(self):
        self.owner.pause()
        selected = self.selected_trade()
        trade = self.current_trade(selected)
        if trade is None or trade.status != 'closed':
            return
        if not messagebox.askyesno('删除已平仓模拟交易',
                                   f'删除交易 #{trade.id} 的开平仓记录和备注？', parent=self.win):
            return
        if self.current_trade(selected) is not None and self.owner.save_trade_change(
                lambda: self.session.delete_trade(trade.id), f'已删除模拟交易 #{trade.id}', self.win):
            self.refresh()

    def review_trade(self):
        trade = self.current_trade(self.selected_trade())
        if trade is None or trade.entry_i < 0:
            return
        start = max(0, trade.entry_i-1)
        self.owner.move(start-self.session.cursor)
        if self.session.cursor == start:
            self.win.destroy()
            if self.owner.maximized_chart not in (None, '1H'):
                self.owner.toggle_chart('1H')
            self.owner.win.lift()
            self.owner.canvas.focus_set()
            self.owner.status.set(f'已定位到模拟交易 #{trade.id} 入场前，按空格播放。')

    def select_trade(self, _event=None):
        t = self.selected_trade()
        self.note_button.state(['!disabled'] if t else ['disabled'])
        self.review_button.state(['!disabled'] if t and t.entry_i >= 0 else ['disabled'])
        self.delete_button.state(['!disabled'] if t and t.status == 'closed' else ['disabled'])
        if t is None:
            return
        pending_entry=t.params.get('limit_entry') if t.entry_i<0 else t.entry
        target=t.target
        if t.status=='pending' and pending_entry is not None:
            target=None if t.params.get('dynamic_stop_enabled',False) else pending_entry+(pending_entry-t.stop)*float(t.params.get('rr',2))
        risk=t.original_risk*t.qty if t.entry_i>=0 else None
        hold=(t.exit_ts-t.entry_ts)/HOUR if t.exit_ts is not None and t.entry_ts is not None else None
        tags='、'.join(tag.get('name','') if isinstance(tag,dict) else str(tag) for tag in t.tags) or '未选择'
        self.set_text(self.detail,
            f'#{t.id}  {"做多" if t.side=="long" else "做空"} · {STATUS.get(t.status,t.status)} · 来源：{SOURCES.get(t.source,t.source)}\n'
            f'入场 / 挂单价 {price(pending_entry)}    止损 {price(t.stop)}    {"动态止盈" if target is None else "计划目标" if t.status=="pending" else "目标"} {price(target)}    退出 {price(t.exit)}\n'
            f'成交数量 {number(t.qty,6) if t.entry_i>=0 else "—"}    原始风险 {number(risk)} U    净盈亏 {number(net_pnl(t),signed=True)} U    净 R {number(t.r_multiple(),signed=True)}    手续费 {number(t.fees)} U\n'
            f'入场 {timestamp(t.entry_ts)}    退出 {timestamp(t.exit_ts)}    持仓 {number(hold)} 小时\n'
            f'退出 / 撤销原因：{t.reason or "—"}    时间口径：{t.exit_time_basis or "—"}\n'
            f'交易理由：{tags}\n复盘备注：{t.note or "—"}')
        self.set_text(self.raw, f'训练规则：{t.rule_version}\n\n参数快照\n{json.dumps(t.params,ensure_ascii=False,indent=2)}\n\n开仓上下文\n{json.dumps(t.context,ensure_ascii=False,indent=2)}')

    def populate_groups(self):
        self.groups_tree.delete(*self.groups_tree.get_children())
        field=GROUPS[self.group.get()]
        for index,(name,s) in enumerate(sorted(grouped_stats(self.trades,field).items())):
            if field=='side': name={'long':'做多','short':'做空'}.get(name,name)
            if field=='source': name=SOURCES.get(name,name)
            self.groups_tree.insert('','end',values=(name,s['count'],f'{s["win_rate"]:.1%}',number(s['net_pnl'],signed=True),number(s['avg_r'],signed=True),number(s['profit_factor']),number(s['max_drawdown_r'])),tags=('even',) if index%2==0 else ())

    def populate_metrics(self):
        s=self.stats
        self.metrics_tree.delete(*self.metrics_tree.get_children())
        metrics=(('平均净 R',number(s['avg_r']),'每笔扣费后盈亏 ÷ 该笔原始风险，再取平均'),
                 ('平均盈利 R',number(s['avg_win_r']),'净盈利单的平均 R'),('平均亏损 R',number(s['avg_loss_r']),'净亏损单的平均 R'),
                 ('盈亏比',number(s['payoff_ratio']),'平均盈利 R ÷ 平均亏损 R 的绝对值；无亏损时为 —'),
                 ('多头胜率',f'{s["long_win_rate"]:.1%}' if s['long_win_rate'] is not None else '—','仅统计已平仓多头'),
                 ('空头胜率',f'{s["short_win_rate"]:.1%}' if s['short_win_rate'] is not None else '—','仅统计已平仓空头'),
                 ('最大连续盈利',str(s['max_win_streak']),'按退出顺序，连续净盈利笔数'),('最大连续亏损',str(s['max_loss_streak']),'按退出顺序，连续净亏损笔数'),
                 ('平均持仓小时',number(s['avg_hold_hours']),'退出时间减入场时间；小时内触发按小时收盘估计'),
                 ('最大回撤 R',number(s['max_drawdown_r']),'已平仓累计净 R 从高点的最大回落，不含浮动盈亏'),
                 ('PF 无亏损时','∞ / —','有盈利、无亏损时为 ∞；暂无已平仓记录时为 —；分组小样本需结合笔数看'))
        for index,row in enumerate(metrics):
            if not s['count'] and index<len(metrics)-1:
                row=(row[0],'—',row[2])
            self.metrics_tree.insert('','end',values=row,tags=('even',) if index%2==0 else ())
