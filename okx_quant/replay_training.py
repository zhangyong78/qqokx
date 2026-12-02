"""Local-only replay data, causal indicators and deterministic simulation."""
from __future__ import annotations

import copy
import json
import math
import os
import sqlite3
import tempfile
from bisect import bisect_left
from contextlib import closing
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

HOUR = 3_600_000
CHINA = timezone(timedelta(hours=8))
RULE_VERSION = '1h-training-1'
REWIND_CACHE_BARS = 64


@dataclass
class Bar:
    ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    confirmed: bool = True


def _connect(path):
    uri = 'file:' + quote(str(Path(path).resolve()).replace('\\', '/'), safe=':/') + '?mode=ro'
    return closing(sqlite3.connect(uri, uri=True))


def load_symbols(db_path):
    if not Path(db_path).is_file():
        return []
    with _connect(db_path) as con:
        return [r[0] for r in con.execute("SELECT DISTINCT inst_id FROM candles WHERE bar='1H' ORDER BY inst_id")]


def load_bars(db_path, symbol, start=None, end=None):
    sql = "SELECT ts,open,high,low,close,volume FROM candles WHERE inst_id=? AND bar='1H' AND confirmed=1"
    args = [symbol]
    if start is not None:
        sql += ' AND ts>=?'
        args.append(start)
    if end is not None:
        sql += ' AND ts<=?'
        args.append(end)
    with _connect(db_path) as con:
        rows = con.execute(sql+' ORDER BY ts',args).fetchall()
    bars = [Bar(int(r[0]),*(float(x) for x in r[1:])) for r in rows]
    for b in bars:
        if (b.ts % HOUR or not all(math.isfinite(x) for x in (b.open,b.high,b.low,b.close,b.volume))
                or min(b.open,b.low,b.close) <= 0 or b.volume < 0
                or b.high < max(b.open,b.close,b.low) or b.low > min(b.open,b.close)):
            raise ValueError(f'本地OHLCV或整点时间无效：{symbol} {b.ts}')
    return bars


def bucket_start(ts,timeframe):
    step = {'1H':HOUR,'4H':4*HOUR,'1D':24*HOUR,'1W':168*HOUR}[timeframe]
    local = ts+8*HOUR
    anchor = 4*24*HOUR if timeframe == '1W' else 0
    return (local-anchor)//step*step+anchor-8*HOUR


def aggregate_bars(bars,timeframe):
    """Input must be the visible prefix; missing hours cannot form full candles."""
    step = {'1H':HOUR,'4H':4*HOUR,'1D':24*HOUR,'1W':168*HOUR}[timeframe]
    groups = {}
    for b in bars:
        groups.setdefault(bucket_start(b.ts,timeframe),[]).append(b)
    result = []
    for ts,group in groups.items():
        complete = (len(group) == step//HOUR and group[0].ts == ts
                    and all(b.confirmed and b.ts == ts+i*HOUR for i,b in enumerate(group)))
        result.append(Bar(ts,group[0].open,max(b.high for b in group),min(b.low for b in group),
                          group[-1].close,sum(b.volume for b in group),complete))
    return result


def ema(values,period):
    if period < 1:
        raise ValueError('EMA周期必须为正')
    out = [None]*len(values)
    alpha,value = 2/(period+1),None
    for i,x in enumerate(values):
        value = x if value is None else alpha*x+(1-alpha)*value
        if i >= period-1:
            out[i] = value
    return out


def fixed_rr_target(entry,risk_distance,side,rr,fee_rate,fee_multiplier=2.0):
    """Return a fixed target whose net reward reaches RR after fee compensation."""
    entry=float(entry)
    risk_distance=float(risk_distance)
    rr=float(rr)
    fee=float(fee_rate)*float(fee_multiplier)/2
    if side not in ('long','short') or entry<=0 or risk_distance<=0 or rr<=0 or fee<0 or fee>=1:
        raise ValueError('固定RR目标参数无效')
    if side=='long':
        target=(entry*(1+fee)+risk_distance*rr)/(1-fee)
    else:
        target=(entry*(1-fee)-risk_distance*rr)/(1+fee)
    if target<=0:
        raise ValueError('目标价无效，请调整 RR 或止损距离')
    return target


def patterns(bars,i,*,wick_body=2.,wick_range=.55,retrace=.6):
    if not 0 <= i < len(bars) or not bars[i].confirmed:
        return []
    if wick_body < 0 or not 0 < wick_range <= 1 or not 0 < retrace <= 1:
        raise ValueError('形态参数无效')
    b = bars[i]
    rng,body = b.high-b.low,abs(b.close-b.open)
    if rng <= 0:
        return []
    upper,lower = b.high-max(b.open,b.close),min(b.open,b.close)-b.low
    out = []
    for name,wick,other in (('长上影',upper,lower),('长下影',lower,upper)):
        if wick >= max(body*wick_body,rng*wick_range) and wick > other:
            out.append(name)
    def reversal(a,close,up):
        return (a.close < a.open and close >= a.close+abs(a.close-a.open)*retrace) if up else (
            a.close > a.open and close <= a.close-abs(a.close-a.open)*retrace)
    if i >= 1 and bars[i-1].confirmed and b.ts-bars[i-1].ts == HOUR:
        for up,name in ((True,'双线向上反转'),(False,'双线向下反转')):
            if reversal(bars[i-1],b.close,up):
                out.append(name)
    if i >= 2 and all(x.confirmed for x in bars[i-2:i+1]) and b.ts-bars[i-2].ts == 2*HOUR:
        a,m = bars[i-2:i]
        for up,name in ((True,'三线向上反转'),(False,'三线向下反转')):
            if not reversal(a,m.close,up) and reversal(a,b.close,up):
                out.append(name)
    return out


def context(bars,i,*,flat_pct=.01,gentle_pct=.05,steep_pct=.15,lookback=5,series=None,include_timeframes=True):
    if not 0 <= i < len(bars):
        return {}
    if not 0 <= flat_pct <= gentle_pct <= steep_pct or lookback < 1:
        raise ValueError('斜率参数无效')
    series = series or {p:ema([b.close for b in bars[:i+1]],p) for p in (21,55,114,233)}
    e = {str(p):series[p][i] for p in (21,55,114,233)}
    e233 = e['233']
    side,slope,slope_name,confirmation = '预热不足',None,'预热不足',0
    if e233 is not None:
        side = '线上' if bars[i].close >= e233 else '线下'
        for j in range(i,231,-1):
            if (bars[j].close >= series[233][j]) != (side == '线上'):
                break
            confirmation += 1
        prev = series[233][max(0,i-lookback)]
        if prev:
            slope = (e233/prev-1)*100/lookback
            slope_name = ('大角度向上' if slope >= steep_pct else '缓慢向上' if slope > flat_pct
                          else '趋于走平' if slope >= -flat_pct else '微微向下' if slope > -gentle_pct
                          else '缓慢向下' if slope > -steep_pct else '大角度向下')
    cross,duration = '预热不足',0
    if e['114'] is not None and e233 is not None:
        bullish = e['114'] >= e233
        cross = '114高于233' if bullish else '114低于233'
        for j in range(i,231,-1):
            if (series[114][j] >= series[233][j]) != bullish:
                break
            duration += 1
    timeframes = {}
    if include_timeframes:
        for tf in ('4H', '1D', '1W'):
            start = bisect_left(bars, bucket_start(bars[i].ts, tf), hi=i, key=lambda bar: bar.ts)
            timeframes[tf] = asdict(aggregate_bars(bars[start:i+1], tf)[0])
    return {'ema':e,'side233':side,'slope233':slope_name,'slope_pct':slope,
            'confirmation':confirmation,'cross':cross,'cross_hours':duration,
            'distance233_pct':(bars[i].close/e233-1)*100 if e233 else None,
            'spread_pct':(max(e.values())-min(e.values()))/bars[i].close*100 if all(v is not None for v in e.values()) else None,
            'patterns':patterns(bars,i),'month':datetime.fromtimestamp(bars[i].ts/1000,CHINA).strftime('%Y-%m'),
            'timeframes':timeframes}


@dataclass
class ReplayTrade:
    side: str
    entry_i: int
    entry: float
    stop: float
    target: float
    original_risk: float
    qty: float = 1.
    exit_i: int | None = None
    exit: float | None = None
    reason: str = ''
    fees: float = 0.
    note: str = ''
    tags: list = field(default_factory=list)
    params: dict = field(default_factory=dict)
    context: dict = field(default_factory=dict)
    rule_version: str = RULE_VERSION
    source: str = '8'
    id: int = 0
    status: str = 'open'
    entry_ts: int | None = None
    exit_ts: int | None = None
    exit_time_basis: str = ''

    def r_multiple(self):
        if self.exit is None:
            return None
        gross = (self.exit-self.entry)*(1 if self.side == 'long' else -1)*self.qty
        return (gross-self.fees)/(self.original_risk*self.qty)


class ReplaySession:
    """Dated actions reconstruct only the trades visible at the current cursor."""
    def __init__(self,bars,state=None):
        self.bars = bars
        state = state or {}
        if state.get('version') not in (None,RULE_VERSION):
            raise ValueError('训练规则版本不一致，不能静默套用新规则')
        self.cursor = min(max(int(state.get('cursor',0)),0),max(0,len(bars)-1))
        if state.get('data_first_ts') is not None and (not bars or state['data_first_ts'] != bars[0].ts):
            raise ValueError('存档行情起点已变更，请使用原行情范围恢复')
        if state.get('cursor_ts') is not None and (not bars or bars[self.cursor].ts != state['cursor_ts']):
            raise ValueError('存档行情时间轴已变更，不能安全恢复')
        self.fee_rate = float(state.get('fee_rate',.0005))
        self.slippage = float(state.get('slippage',0))
        self.events = copy.deepcopy(state.get('events',[]))
        if state.get('trades') and 'events' not in state:
            raise ValueError('训练存档缺少事件记录，不能安全恢复')
        self.series = {p:ema([b.close for b in bars],p) for p in (21,55,114,233)}
        self.trades = []
        self._rebuild()

    @property
    def open_trade(self):
        return next((t for t in reversed(self.trades) if t.status == 'open'),None)

    @property
    def pending_trade(self):
        return next((t for t in reversed(self.trades) if t.status == 'pending'),None)

    @property
    def has_future_actions(self):
        return any(e['i'] > self.cursor for e in self.events)

    def fork(self):
        """UI must obtain explicit confirmation before discarding future actions."""
        self.events = [e for e in self.events if e['i'] <= self.cursor]
        self._rebuild()

    def _event(self,kind,payload):
        if self.has_future_actions:
            raise ValueError('回退后存在未来操作，请先确认建立新分支')
        self.events.append({'i':self.cursor,'kind':kind,'payload':copy.deepcopy(payload)})
        try:
            self._rebuild()
        except Exception:
            self.events.pop()
            self._rebuild()
            raise

    def _fill(self,t,i,raw):
        slip = t.params['slippage']
        t.entry = raw*(1+slip if t.side == 'long' else 1-slip)
        t.original_risk = (t.entry-t.stop)*(1 if t.side == 'long' else -1)
        if t.original_risk <= 0:
            t.status,t.reason = 'cancelled','下一开盘越过止损，取消入场'
            return
        if t.params.get('risk_cash') is not None:
            t.qty = t.params['risk_cash']/t.original_risk
        fee_multiplier=float(t.params.get('fee_offset_multiplier',2.0))
        t.target = None if t.params.get('dynamic_stop_enabled',False) else fixed_rr_target(
            t.entry,t.original_risk,t.side,t.params['rr'],t.params['fee_rate'],fee_multiplier)
        if t.target is not None and t.target <= 0:
            t.status,t.reason = 'cancelled','目标价无效，取消入场'
            return
        filled_at_close=t.params.get('limit_fill_at_close',False)
        t.entry_i,t.entry_ts,t.status = i,self.bars[i].ts+(HOUR if t.params['entry_mode'] == 'close' or filled_at_close else 0),'open'
        t.fees = abs(t.entry*t.qty)*t.params['fee_rate']
        context_i=i-1 if t.params['entry_mode']=='next_open' or (t.params['entry_mode']=='limit' and not filled_at_close) else i
        t.context = context(self.bars,context_i,series=self.series,
                            flat_pct=t.params.get('flat_pct',.01),gentle_pct=t.params.get('gentle_pct',.05),
                            steep_pct=t.params.get('steep_pct',.15),lookback=t.params.get('slope_lookback',5))
        signal_i = context_i
        t.context['patterns'] = patterns(self.bars,signal_i,wick_body=t.params.get('wick_body',2),
                                         wick_range=t.params.get('wick_range',.55),retrace=t.params.get('retrace',.6))
        t.context['month'] = datetime.fromtimestamp(t.entry_ts/1000,CHINA).strftime('%Y-%m')
        t.context['calendar_month'] = datetime.fromtimestamp(t.entry_ts/1000,CHINA).strftime('%m')

    def _exit(self,t,i,raw,reason,at_open=False):
        t.exit = raw*(1-t.params['slippage'] if t.side == 'long' else 1+t.params['slippage'])
        t.exit_i,t.exit_ts = i,self.bars[i].ts+(0 if at_open else HOUR)
        t.exit_time_basis = '开盘' if at_open else '手动收盘' if reason == '手动平仓' else '小时内触发，按收盘估计时间'
        t.reason,t.status = reason,'closed'
        t.fees += abs(t.exit*t.qty)*t.params['fee_rate']

    def _advance_replay_trailing_stop(self,t,favorable_price):
        sign=1 if t.side=='long' else -1
        progress=sign*(favorable_price-t.entry)/t.original_risk if t.original_risk>0 else 0
        fee_offset=(abs(t.entry)*float(t.params.get('fee_rate',0))*2
                    if t.params.get('dynamic_fee_offset_enabled',True) else 0)
        candidate=None
        be_trigger=float(t.params.get('break_even_trigger_r',2))
        if be_trigger>0 and progress>=be_trigger:
            candidate=t.entry+sign*fee_offset
        trail_start=float(t.params.get('trailing_start_r',3))
        if trail_start>0 and progress>=trail_start:
            step=max(float(t.params.get('trailing_step_r',1)),1e-9)
            first_lock=max(float(t.params.get('trailing_first_lock_r',1)),0)
            lock=first_lock+math.floor((progress-trail_start)/step)*step
            trail_candidate=t.entry+sign*(t.original_risk*lock+fee_offset)
            if candidate is None or sign*(trail_candidate-candidate)>0:
                candidate=trail_candidate
        if candidate is not None and sign*(candidate-t.stop)>0:
            t.stop=candidate

    def _market_dynamic_bar(self,t,i):
        bar=self.bars[i]
        sign=1 if t.side=='long' else -1
        if sign*(bar.open-t.stop)<=0:
            self._exit(t,i,bar.open,'SL（跳空）',at_open=True)
            return t
        if t.target is not None and sign*(bar.open-t.target)>=0:
            self._exit(t,i,bar.open,'TP（跳空）',at_open=True)
            return t
        points=(bar.open,bar.low,bar.high,bar.close) if bar.close>=bar.open else (bar.open,bar.high,bar.low,bar.close)
        for start,end in zip(points,points[1:]):
            if sign*(end-start)<0:
                if sign*(start-t.stop)>=0 and sign*(end-t.stop)<=0:
                    self._exit(t,i,t.stop,'移动止损' if sign*(t.stop-t.entry)>0 else '保本止损')
                    return t
                if t.target is not None and sign*(start-t.target)<=0 and sign*(end-t.target)>=0:
                    self._exit(t,i,t.target,'TP')
                    return t
            elif sign*(end-start)>0:
                self._advance_replay_trailing_stop(t,end)
        return t if t.status=='closed' else None

    def _market(self,i):
        filled_limit = False
        filled_limit_at_open = False
        if self.pending_trade:
            pending=self.pending_trade
            mode=pending.params['entry_mode']
            bar=self.bars[i]
            if mode=='next_open':
                self._fill(pending,i,bar.open)
            elif mode=='limit':
                limit=float(pending.params['limit_entry'])
                if pending.side=='long':
                    filled_limit_at_open=bar.open<=limit
                    fill=bar.open if filled_limit_at_open else limit if bar.low<=limit else None
                else:
                    filled_limit_at_open=bar.open>=limit
                    fill=bar.open if filled_limit_at_open else limit if bar.high>=limit else None
                if fill is not None:
                    self._fill(pending,i,fill)
                    filled_limit=pending.status=='open'
        t = self.open_trade
        if filled_limit and t:
            sign=1 if t.side=='long' else -1
            bar=self.bars[i]
            if not filled_limit_at_open:
                sl=bar.low<=t.stop if sign==1 else bar.high>=t.stop
                if sl:
                    self._exit(t,i,t.stop,'SL（挂单成交同根，保守按止损优先）')
                return t if t.status=='closed' else None
            if sign*(bar.open-t.stop)<=0:
                self._exit(t,i,bar.open,'SL（跳空）',at_open=True)
            elif t.target is not None and sign*(bar.open-t.target)>=0:
                self._exit(t,i,bar.open,'TP（跳空）',at_open=True)
            else:
                sl=bar.low<=t.stop if sign==1 else bar.high>=t.stop
                tp=t.target is not None and (bar.high>=t.target if sign==1 else bar.low<=t.target)
                if sl or tp:
                    self._exit(t,i,t.stop if sl else t.target,
                               'SL（同根冲突，SL优先）' if sl and tp else 'SL' if sl else 'TP')
            return t if t.status=='closed' else None
        if not t or i < t.entry_i or (i == t.entry_i and t.params['entry_mode'] != 'next_open'):
            return None
        if t.params.get('dynamic_stop_enabled',False):
            return self._market_dynamic_bar(t,i)
        b = self.bars[i]
        sign = 1 if t.side == 'long' else -1
        if sign*(b.open-t.stop) <= 0:
            self._exit(t,i,b.open,'SL（跳空）',at_open=True)
        elif sign*(b.open-t.target) >= 0:
            self._exit(t,i,b.open,'TP（跳空）',at_open=True)
        else:
            sl = b.low <= t.stop if sign == 1 else b.high >= t.stop
            tp = b.high >= t.target if sign == 1 else b.low <= t.target
            if sl or tp:
                self._exit(t,i,t.stop if sl else t.target,'SL（同根冲突，SL优先）' if sl and tp else 'SL' if sl else 'TP')
        return t if t.status == 'closed' else None

    def _apply(self,e):
        p,i = e['payload'],e['i']
        if e['kind'] == 'open':
            if self.open_trade or self.pending_trade:
                raise ValueError('仅支持一个持仓或待成交委托')
            t = ReplayTrade(p['side'],-1,0,p['stop'],0,0,p['qty'],note=p['note'],tags=p['tags'],
                            params=p['params'],source=p['source'],id=p['id'],status='pending')
            self.trades.append(t)
            if p['params']['entry_mode'] == 'close':
                self._fill(t,i,p.get('entry') or self.bars[i].close)
            elif p['params'].get('limit_fill_at_close'):
                self._fill(t,i,self.bars[i].close)
        elif e['kind'] == 'close' and self.open_trade:
            self._exit(self.open_trade,i,p['price'],p['reason'])
        elif e['kind'] == 'modify' and self.open_trade:
            self.open_trade.stop,self.open_trade.target = p['stop'],p['target']
        elif e['kind'] == 'cancel' and self.pending_trade:
            pending = self.pending_trade
            pending.status = 'cancelled'
            pending.reason = '手动撤销待成交'

    @staticmethod
    def _copy_trade_state(trades):
        snapshot = list(trades)
        # Only the last trade can still be changed by replay.
        if snapshot and snapshot[-1].status in ('open', 'pending'):
            snapshot[-1] = copy.copy(snapshot[-1])
        return snapshot

    def _remember_trade_state(self, index):
        self._recent_trades.pop(index, None)
        self._recent_trades[index] = self._copy_trade_state(self.trades)
        if len(self._recent_trades) > REWIND_CACHE_BARS:
            del self._recent_trades[next(iter(self._recent_trades))]

    def _rebuild(self):
        self.trades = []
        self._recent_trades = {}
        by_index = {}
        for e in self.events:
            if e['i'] <= self.cursor:
                by_index.setdefault(e['i'],[]).append(e)
        if by_index:
            for i in range(min(by_index),self.cursor+1):
                self._market(i)
                for e in by_index.get(i,[]):
                    self._apply(e)
                if i >= self.cursor - REWIND_CACHE_BARS + 1:
                    self._remember_trade_state(i)

    def advance(self,step=1):
        dest = min(max(0,self.cursor+int(step)),max(0,len(self.bars)-1))
        if dest < self.cursor:
            self.cursor = dest
            if dest in self._recent_trades:
                self.trades = self._copy_trade_state(self._recent_trades[dest])
            else:
                self._rebuild()
            return None
        closed = None
        for i in range(self.cursor+1,dest+1):
            self.cursor = i
            closed = self._market(i) or closed
            for e in self.events:
                if e['i'] == i:
                    self._apply(e)
            if self.events and i >= dest - REWIND_CACHE_BARS + 1:
                self._remember_trade_state(i)
        return closed

    def open(self,side,stop,rr=2.,qty=1.,*,entry_mode='close',entry=None,tags=None,note='',params=None,source=None,risk_cash=None):
        if not self.bars or self.cursor < 2:
            raise ValueError('至少需要3根已收盘K线')
        if side not in ('long','short') or entry_mode not in ('close','next_open','limit'):
            raise ValueError('方向或入场模式无效')
        values = [stop,rr,qty,self.fee_rate,self.slippage]+([] if entry is None else [entry])+([] if risk_cash is None else [risk_cash])
        if (not all(math.isfinite(float(x)) for x in values) or min(stop,rr,qty) <= 0
                or not 0 <= self.fee_rate < 1 or not 0 <= self.slippage < 1 or (risk_cash is not None and risk_cash <= 0)):
            raise ValueError('价格、RR、仓位、费用或滑点参数无效')
        current = self.bars[self.cursor].close
        if entry_mode == 'close' and entry is not None and not math.isclose(entry,current,rel_tol=1e-10):
            raise ValueError('即时入场使用当前收盘价；鼠标入场价仅用于RR规划')
        if entry_mode=='limit' and (entry is None or not math.isfinite(float(entry)) or entry<=0):
            raise ValueError('限价入场需要有效的入场价格')
        reference=float(entry) if entry_mode=='limit' else current
        if (reference-stop)*(1 if side == 'long' else -1) <= 0:
            raise ValueError('止损位置无效')
        snap = dict(params or {})
        snap.update(rr=rr,entry_mode=entry_mode,fee_rate=self.fee_rate,slippage=self.slippage,risk_cash=risk_cash)
        if entry_mode=='limit':
            snap['limit_entry']=float(entry)
            snap['limit_fill_at_close'] = (
                side == 'long' and float(entry) >= current
                or side == 'short' and float(entry) <= current
            )
        self._event('open',{'side':side,'stop':stop,'qty':qty,'entry':entry,'tags':tags or [],'note':note,
                            'params':snap,'source':source or ('8' if side == 'long' else '9'),
                            'id':max((e['payload'].get('id',0) for e in self.events),default=0)+1})
        return self.trades[-1]

    def close(self,price=None,reason='手动平仓'):
        if not self.open_trade:
            return None
        current = self.bars[self.cursor].close
        if price is not None and not math.isclose(price,current,rel_tol=1e-10):
            raise ValueError('手动平仓使用当前收盘价')
        trade_id = self.open_trade.id
        self._event('close',{'price':current,'reason':reason})
        return next(t for t in self.trades if t.id == trade_id)

    def modify(self,stop,target):
        if not self.open_trade:
            raise ValueError('没有模拟持仓')
        sign = 1 if self.open_trade.side == 'long' else -1
        current = self.bars[self.cursor].close
        if (not all(math.isfinite(v) and v > 0 for v in (stop,target))
                or sign*(current-stop) <= 0 or sign*(target-current) <= 0):
            raise ValueError('保护价必须在当前价格的正确两侧')
        self._event('modify',{'stop':stop,'target':target})

    def cancel_pending(self):
        if self.pending_trade:
            self._event('cancel',{})

    def _trade_open_index(self, trade_id):
        return next((i for i, event in enumerate(self.events)
                     if event['kind'] == 'open' and event['payload']['id'] == trade_id), None)

    def set_trade_note(self, trade_id, note):
        index = self._trade_open_index(trade_id)
        if index is None or not any(trade.id == trade_id for trade in self.trades):
            return False
        event = self.events[index]
        updated = {**event, 'payload': {**event['payload'], 'note': note}}
        self.events = self.events[:index] + [updated] + self.events[index+1:]
        self._rebuild()
        return True

    def delete_trade(self, trade_id):
        trade = next((trade for trade in self.trades if trade.id == trade_id), None)
        start = self._trade_open_index(trade_id)
        if trade is None or start is None:
            return None
        # Only one order or position is active. Its actions end at the next opening.
        end = next((i for i in range(start+1,len(self.events))
                    if self.events[i]['kind']=='open'),len(self.events))
        self.events = self.events[:start] + self.events[end:]
        self._rebuild()
        return trade

    def undo_last_trade(self):
        if self.trades:
            return self.delete_trade(self.trades[-1].id)

    def stats(self):
        return trade_stats(self.trades)

    def state(self):
        return {'version':RULE_VERSION,'cursor':self.cursor,'cursor_ts':self.bars[self.cursor].ts if self.bars else None,
                'data_first_ts':self.bars[0].ts if self.bars else None,
                'events':copy.deepcopy(self.events),'fee_rate':self.fee_rate,'slippage':self.slippage}


def trade_stats(trades):
    done = sorted((t for t in trades if t.status == 'closed'),key=lambda t:(t.exit_i,t.id))
    rs = [t.r_multiple() for t in done]
    wins,losses = [r for r in rs if r > 0],[r for r in rs if r < 0]
    pnl = [(t.exit-t.entry)*(1 if t.side == 'long' else -1)*t.qty-t.fees for t in done]
    pos,neg = sum(max(x,0) for x in pnl),-sum(min(x,0) for x in pnl)
    equity = peak = dd = 0.
    streak_win = streak_loss = max_win = max_loss = 0
    for r in rs:
        equity += r
        peak = max(peak,equity)
        dd = max(dd,peak-equity)
        streak_win = streak_win+1 if r > 0 else 0
        streak_loss = streak_loss+1 if r < 0 else 0
        max_win,max_loss = max(max_win,streak_win),max(max_loss,streak_loss)
    avg_win,avg_loss = sum(wins)/len(wins) if wins else 0,sum(losses)/len(losses) if losses else 0
    def side_rate(side):
        group = [t for t in done if t.side == side]
        return sum(t.r_multiple() > 0 for t in group)/len(group) if group else None
    return {'count':len(done),'wins':len(wins),'losses':len(losses),'breakeven':len(rs)-len(wins)-len(losses),
            'win_rate':len(wins)/len(rs) if rs else 0,'avg_r':sum(rs)/len(rs) if rs else 0,
            'avg_win_r':avg_win,'avg_loss_r':avg_loss,'payoff_ratio':avg_win/abs(avg_loss) if avg_loss else None,
            'profit_factor':pos/neg if neg else math.inf if pos else 0,'total_r':sum(rs),'net_pnl':sum(pnl),
            'max_drawdown_r':dd,'max_win_streak':max_win,'max_loss_streak':max_loss,
            'avg_hold_hours':sum((t.exit_ts-t.entry_ts)/HOUR for t in done)/len(done) if done else 0,
            'long_win_rate':side_rate('long'),'short_win_rate':side_rate('short')}


def grouped_stats(trades,field_name):
    groups = {}
    for t in trades:
        if t.status != 'closed':
            continue
        names = [x.get('name',str(x)) if isinstance(x,dict) else str(x) for x in t.tags]
        if field_name in ('tags','reasons'):
            keys = names or ['未选理由']
        elif field_name == 'combination':
            keys = [' + '.join(sorted(names)) or '未选理由']
        elif field_name == 'patterns':
            keys = t.context.get('patterns') or ['无形态']
        else:
            keys = [str(getattr(t,field_name,t.context.get(field_name,'未记录')))]
        for key in keys:
            groups.setdefault(key,[]).append(t)
    return {k:trade_stats(v) for k,v in groups.items()}


def save_state(path,state):
    p = Path(path)
    p.parent.mkdir(parents=True,exist_ok=True)
    temp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w',encoding='utf-8',dir=p.parent,prefix=p.name+'.',suffix='.tmp',delete=False) as f:
            temp = Path(f.name)
            json.dump(state,f,ensure_ascii=False,allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        temp.replace(p)
    finally:
        if temp is not None and temp.exists():
            temp.unlink()
