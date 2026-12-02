"""Offline training window. No account client or market network dependency."""
from __future__ import annotations

import copy
import calendar as pycalendar
import json
import math
import os
import random
import re
import time
import tkinter as tk
from bisect import bisect_left, bisect_right
from datetime import datetime
from pathlib import Path
from tkinter import messagebox, simpledialog, ttk

from .replay_training import (CHINA, HOUR, ReplaySession, aggregate_bars, bucket_start, context,
                              ema, fixed_rr_target, load_bars, load_symbols, patterns, save_state)
from .replay_training_dialogs import DEFAULT_REASONS, DEFAULT_SETTINGS, edit_settings, manage_reasons

REPLAY_SYMBOLS = (
    'BTC-USDT-SWAP', 'ETH-USDT-SWAP', 'SOL-USDT-SWAP', 'DOGE-USDT-SWAP',
    'BNB-USDT-SWAP', 'OKB-USDT-SWAP', 'ETH-BTC', 'SOL-BTC', 'BTC-DVOL', 'ETH-DVOL',
)


def _available_replay_symbols(local_symbols):
    local_symbols = set(local_symbols)
    return tuple(symbol for symbol in REPLAY_SYMBOLS if symbol in local_symbols)


def stamp(ts):
    return datetime.fromtimestamp(ts/1000,CHINA).strftime('%Y-%m-%d %H:%M')


class ReplayTrainingWindow:
    def __init__(self,parent,data_root: Path):
        self.data_root = Path(data_root)
        self.db = self.data_root/'cache'/'candle_store.db'
        self.preferences_path = self.data_root/'state'/'replay_training_preferences.json'
        self.path = None
        self.session = None
        self.bars = []
        self.loaded_symbol = ''
        self.settings = copy.deepcopy(DEFAULT_SETTINGS)
        self.library = copy.deepcopy(DEFAULT_REASONS)
        self.selected = []
        self.lines = []
        self.selected_line = None
        self.view_count,self.pan = 60,0
        self.playing,self._job = False,None
        self._space_held=False
        self._enter_held=False
        self.drawing,self.draft,self.rr_draft = 'inspect',[],None
        self.geometry = {}
        self.chart_canvases = {}
        self.chart_positions = {'1W':(0,0),'1D':(0,1),'4H':(1,0),'1H':(1,1)}
        self._custom_ema_cache = {}
        self.maximized_chart = None
        self._render_job = None
        self._line_save_job = None
        self._line_cursor = None
        self.win = tk.Toplevel(parent)
        self.window = self.win
        self.win.title('1H 交易复盘训练 · 本地离线模拟')
        self.win.geometry('1440x1000')
        self.win.minsize(1050,760)
        self.win.protocol('WM_DELETE_WINDOW',self.close_window)
        self.symbol = tk.StringVar(self.win,value='BTC-USDT-SWAP')
        self.status = tk.StringVar(self.win,value='仅使用本地已确认1H数据；选择品种并加载。所有交易均为模拟。')
        self.context_text = tk.StringVar(self.win,value='周线按北京时间周一00:00合成。形成中/缺口不计为完整K线。')
        self.reason_text = tk.StringVar(self.win,value='选择理由')
        self.position_text = tk.StringVar(self.win,value='无模拟持仓')
        self._build()
        try:
            if self.preferences_path.exists():
                prefs = json.loads(self.preferences_path.read_text(encoding='utf-8'))
                self.settings.update(prefs.get('settings',{}))
                saved_settings=prefs.get('settings',{})
                self.show_time_var.set(bool(self.settings.get('show_chart_time',True)))
                if self.settings.get('risk_cash') is None:
                    self.settings['risk_cash']=100.0
                for period,old_color,new_color in ((21,'#f6c85f','#f0717d'),(55,'#6fbbd3','#36c49a')):
                    if saved_settings.get(f'ema{period}_color')==old_color:
                        self.settings[f'ema{period}_color']=new_color
                if all(saved_settings.get(f'ema{period}_width')==1.5 for period in (55,114,233)):
                    self.settings.update(ema55_width=1.0,ema114_width=2.0,ema233_width=3.0)
                self.library = prefs.get('library',self.library)
                self.selected = prefs.get('selected',[])
                self._reason_label()
                self._sync_speed_menu()
                self._sync_step_menu()
            self._refresh_scan_menu()
            self.combo['values'] = _available_replay_symbols(load_symbols(self.db))
            if self.combo['values'] and self.symbol.get() not in self.combo['values']:
                self.combo.current(0)
            if not self.combo['values']:
                self.status.set(f'没有本地1H行情库：{self.db}；不会联网补取。')
        except Exception as exc:
            messagebox.showerror('本地训练配置读取失败',str(exc),parent=self.win)
        self.canvas.bind('<Configure>',self._schedule_draw)
        self.canvas.bind('<MouseWheel>',self.zoom)
        self.canvas.bind('<Motion>',self.hover)
        self.canvas.bind('<Button-1>',self.click_chart)
        self.canvas.bind('<ButtonPress-3>',self.pan_start)
        self.canvas.bind('<B3-Motion>',self.pan_move)
        self.win.bind('<KeyPress>',self.on_key)
        # Run before widget and class bindings: a focused ttk button otherwise
        # consumes Space to invoke its own command before the window sees it.
        self._space_tag=f'ReplaySpace:{self.win}'
        self.win.bind_class(self._space_tag,'<KeyPress>',self.on_key)
        self.win.bind_class(self._space_tag,'<KeyPress-space>',self._space_press)
        self.win.bind_class(self._space_tag,'<KeyRelease-space>',self._space_release)
        self.win.bind_class(self._space_tag,'<KeyPress-Return>',self._enter_confirm)
        self.win.bind_class(self._space_tag,'<KeyRelease-Return>',self._enter_release)
        self.win.bind_class(self._space_tag,'<KeyPress-KP_Enter>',self._enter_confirm)
        self.win.bind_class(self._space_tag,'<KeyRelease-KP_Enter>',self._enter_release)
        self.win.bind_class(self._space_tag,'<FocusOut>',self._space_release)
        def install(widget):
            widget.bindtags((self._space_tag,)+widget.bindtags())
            for child in widget.winfo_children():
                install(child)
        install(self.win)
        if self.combo['values']:
            self.load()

    def _build(self):
        style=ttk.Style(self.win)
        style.configure('ReplayToolbar.TButton',font=('Microsoft YaHei UI',10),padding=(0,2))
        style.configure('ReplayToolbar.TMenubutton',font=('Microsoft YaHei UI',10),padding=(0,2))
        self.action_panel=ttk.Frame(self.win,padding=(6,2,6,2))
        self.action_panel.pack(side='bottom',fill='x')
        controls = ttk.Frame(self.action_panel)
        self.controls=controls
        controls.pack(fill='x')
        self.show_time_var=tk.BooleanVar(self.win,value=bool(self.settings.get('show_chart_time',True)))
        def toolbar_button(parent,text=None,command=None,**kwargs):
            if text is not None:
                kwargs['text']=text
            kwargs.setdefault('width',-1)
            return ttk.Button(parent,command=command,style='ReplayToolbar.TButton',**kwargs)
        def toolbar_menu(parent,text,items):
            button=ttk.Menubutton(parent,text=text,style='ReplayToolbar.TMenubutton')
            menu=tk.Menu(button,tearoff=False)
            for label,command in items:
                menu.add_command(label=label,command=command)
            button.configure(menu=menu)
            return button
        self.combo = ttk.Combobox(controls,textvariable=self.symbol,state='readonly',width=12)
        self.combo.pack(side='left')
        self.combo.bind('<<ComboboxSelected>>',self._on_symbol_selected)
        self.start_index = ttk.Entry(controls,width=10)
        self.start_index.insert(0,'2026-01-01')
        self.start_index.pack(side='left')
        self.start_index.bind('<Return>',self._seek_from_entry)
        toolbar_button(controls,'定位',self.seek,width=3).pack(side='left')
        toolbar_button(controls,'选日期',self.choose_start_date,width=5).pack(side='left')
        toolbar_button(controls,'随机',self.random_start_date,width=4).pack(side='left')
        toolbar_button(controls,'参数',self.configure).pack(side='left')
        back_button=toolbar_button(controls,'← 回退',lambda:self.move_by_step(-1))
        forward_button=toolbar_button(controls,'前进 →',lambda:self.move_by_step(1))
        back_button.bind('<Double-Button-1>',lambda event:self._double_step(-1))
        forward_button.bind('<Double-Button-1>',lambda event:self._double_step(1))
        toolbar_menu(controls,'交易',[
            ('8 快捷多',lambda:self.open('long')),('9 快捷空',lambda:self.open('short')),
            ('手动平仓',self.close),('修改 SL/TP',self.modify),('撤销待成交',self.cancel_pending),
            ('撤销上一笔',self.undo_last_trade),
            ('交易 / 统计',self.show_trades),
        ]).pack(side='left')
        self.reason_button=toolbar_button(controls,textvariable=self.reason_text,command=self.reasons)
        self.reason_button.pack(side='left')
        ttk.Label(controls,text='备注').pack(side='left',padx=(2,1))
        self.note = ttk.Entry(controls,width=5)
        self.note.pack(side='left',padx=(0,3))
        toolbar_button(controls,'画线',lambda:self.set_drawing('line')).pack(side='left')
        toolbar_menu(controls,'▾',[('清除全部划线',self.clear_all_lines)]).pack(side='left')
        for text,mode in [('RR多','rr_long'),('RR空','rr_short')]:
            toolbar_button(controls,text,lambda m=mode:self.set_drawing(m)).pack(side='left')
        toolbar_button(controls,text='确认RR开仓',command=self.confirm_rr).pack(side='left')
        toolbar_button(controls,'空格 播放/暂停',self.play).pack(side='left')
        speed_button=ttk.Menubutton(controls,style='ReplayToolbar.TMenubutton',width=1)
        self.speed_menu=tk.Menu(speed_button,tearoff=False)
        self.scan_menu=self.speed_menu
        self.speed_var=tk.IntVar(self.win,value=int(self.settings.get('speed_ms',500)))
        self._refresh_scan_menu()
        self.speed_menu.add_separator()
        for milliseconds in (10,50,100,250,500,1000,2000):
            self.speed_menu.add_radiobutton(label=f'{milliseconds} ms',variable=self.speed_var,
                                            value=milliseconds,
                                            columnbreak=milliseconds==10,
                                            command=lambda value=milliseconds:self.set_playback_speed(value))
        speed_button.configure(menu=self.speed_menu)
        speed_button.pack(side='left')
        self.speed_button=speed_button
        step_label=tk.StringVar(self.win,value=f'步长{self._step_size()}')
        self.step_size_var=tk.IntVar(self.win,value=self._step_size())
        self.step_button=ttk.Menubutton(controls,textvariable=step_label,
                                        style='ReplayToolbar.TMenubutton',width=4)
        self.step_text=step_label
        self.step_menu=tk.Menu(self.step_button,tearoff=False)
        for size in (1,4,24):
            self.step_menu.add_radiobutton(label=f'{size} 根K线',variable=self.step_size_var,
                value=size,command=lambda value=size:self.set_step_size(value))
        self.step_button.configure(menu=self.step_menu)
        self.step_button.pack(side='left')
        back_button.pack(side='left')
        forward_button.pack(side='left')
        ttk.Separator(self.action_panel).pack(fill='x',pady=(2,1))
        ttk.Label(self.action_panel,textvariable=self.position_text,font=('Microsoft YaHei UI',9)).pack(fill='x')
        ttk.Label(self.action_panel,textvariable=self.context_text,wraplength=1000,font=('Microsoft YaHei UI',9)).pack(fill='x')
        ttk.Label(self.action_panel,textvariable=self.status,wraplength=1300,font=('Microsoft YaHei UI',9)).pack(fill='x')
        self.chart_area = ttk.Frame(self.win)
        self.chart_area.pack(fill='both',expand=True,padx=6,pady=4)
        for row in range(2):
            self.chart_area.rowconfigure(row,weight=1)
        for col in range(2):
            self.chart_area.columnconfigure(col,weight=1)
        for timeframe,(row,col) in self.chart_positions.items():
            panel=ttk.Frame(self.chart_area,relief='groove',borderwidth=1)
            panel.grid(row=row,column=col,sticky='nsew',padx=2,pady=2)
            panel.rowconfigure(1,weight=1)
            panel.columnconfigure(0,weight=1)
            header=ttk.Frame(panel)
            header.grid(row=0,column=0,sticky='ew')
            ttk.Label(header,text=timeframe,font=('TkDefaultFont',10,'bold')).pack(side='left',padx=5)
            if timeframe=='1W':
                ttk.Checkbutton(header,text='显示时间刻度',variable=self.show_time_var,
                                command=self.toggle_chart_time).pack(side='right',padx=5)
            ttk.Button(header,text='最大化',command=lambda tf=timeframe:self.toggle_chart(tf)).pack(side='right',padx=3)
            chart=tk.Canvas(panel,bg='#111820',highlightthickness=0,takefocus=True)
            chart.grid(row=1,column=0,sticky='nsew')
            self.chart_canvases[timeframe]=chart
            chart.bind('<Configure>',self._schedule_draw)
            chart.bind('<MouseWheel>',self.zoom)
            chart.bind('<Motion>',self.hover)
            chart.bind('<Leave>',self._hide_trade_tooltip)
            chart.bind('<B1-Motion>',self.drag_rr)
            chart.bind('<ButtonRelease-1>',self.end_drag_rr)
            chart.bind('<Button-1>',self.click_chart)
            chart.bind('<ButtonPress-3>',self.pan_start)
            chart.bind('<B3-Motion>',self.pan_move)
        self.canvas = self.chart_canvases['1H']

    def _schedule_draw(self,event=None):
        if self._render_job:
            self.win.after_cancel(self._render_job)
        self._render_job = self.win.after(60,self.draw)

    def _schedule_draw_idle(self):
        if self._render_job:
            self.win.after_cancel(self._render_job)
        self._render_job=self.win.after_idle(self.draw)

    def _warn(self,title,exc):
        messagebox.showwarning(title,str(exc),parent=self.win)

    def load(self):
        self.pause()
        try:
            symbol = self.symbol.get()
            if symbol == self.loaded_symbol and self.session is not None:
                return
            bars = load_bars(self.db,symbol)
            if not bars:
                raise ValueError('该品种没有已确认的本地1H数据；不会联网补取')
            path = self.data_root/'state'/('replay_training_'+re.sub(r'[^A-Za-z0-9_.-]','_',symbol)+'.json')
            state = json.loads(path.read_text(encoding='utf-8')) if path.exists() else None
            new_session = ReplaySession(bars,state)
            if self.session:
                self.persist()
            self.bars,self.session,self.path,self.loaded_symbol = bars,new_session,path,symbol
            self._custom_ema_cache.clear()
            self.lines = state.get('lines',[]) if state else []
            self.pan = 0
            self.rr_draft,self.draft = None,[]
            self.update_view()
        except Exception as exc:
            self._warn('复盘加载失败（未覆盖存档）',exc)

    def _on_symbol_selected(self,event=None):
        self.load()

    def persist(self):
        if self.session and self.path:
            save_state(self.path,{**self.session.state(),'symbol':self.loaded_symbol,'lines':self.lines})
        if self._line_save_job is not None:
            self.win.after_cancel(self._line_save_job)
            self._line_save_job = None

    def _save_drawn_lines(self):
        self._line_save_job = None
        try:
            self.persist()
        except Exception as exc:
            self._warn('画线存档失败',exc)

    def save_preferences(self):
        save_state(self.preferences_path,{'settings':self.settings,'library':self.library,'selected':self.selected})

    def _sync_speed_menu(self):
        self.speed_var.set(int(self.settings.get('speed_ms',250)))

    def set_playback_speed(self,milliseconds):
        self.settings['speed_ms']=milliseconds
        self._sync_speed_menu()
        try:
            self.save_preferences()
        except OSError as exc:
            self._warn('播放速度保存失败',exc)

    def _step_size(self):
        try:
            value=int(self.settings.get('step_bars',1))
        except (TypeError,ValueError):
            value=1
        return value if value in (1,4,24) else 1

    def _sync_step_menu(self):
        value=self._step_size()
        self.settings['step_bars']=value
        self.step_size_var.set(value)
        self.step_text.set(f'步长{value}')

    def set_step_size(self,bars):
        self.settings['step_bars']=bars
        self._sync_step_menu()
        try:
            self.save_preferences()
        except OSError as exc:
            self._warn('步长保存失败',exc)

    def toggle_chart_time(self):
        self.settings['show_chart_time']=self.show_time_var.get()
        try:
            self.save_preferences()
        except OSError as exc:
            self._warn('图表时间显示设置保存失败',exc)
        self.draw()

    def configure(self):
        self.pause()
        result = edit_settings(self.win,self.settings)
        if result is not None:
            self.settings = result
            self._refresh_scan_menu()
            self._sync_speed_menu()
            self._sync_step_menu()
            try:
                self.save_preferences()
            except OSError as exc:
                self._warn('参数保存失败',exc)
            self.update_view()

    def _ema_period(self,slot):
        try:
            return max(1,int(self.settings.get(f'ema{slot}_period',slot)))
        except (TypeError,ValueError):
            return slot

    def _refresh_scan_menu(self):
        menu=getattr(self,'scan_menu',None)
        if menu is None:
            return
        end=menu.index('end')
        separator=next((i for i in range(end+1) if menu.type(i)=='separator'),None) if end is not None else None
        scan_end=separator if separator is not None else (end+1 if end is not None else 0)
        for _ in range(scan_end):
            menu.delete(0)
        insert_at=0
        for slot,key in zip((21,55,114,233),'2345'):
            period=self._ema_period(slot)
            menu.insert_command(insert_at,label=f'触及 EMA{period}（快捷键{key}）',
                                command=lambda slot=slot:self.scan('ema',self._ema_period(slot)))
            insert_at+=1
        menu.insert_command(insert_at,label='形态（快捷键6）',command=lambda:self.scan('pattern'))

    def reasons(self):
        popup=getattr(self,'_reason_popup',None)
        if popup is not None and popup.winfo_exists():
            popup.destroy()
            self._reason_popup=None
            return
        popup=tk.Toplevel(self.win)
        self._reason_popup=popup
        popup.overrideredirect(True)
        popup.configure(relief='solid',borderwidth=1)
        popup.bind('<Escape>',lambda _event:self._close_reason_popup())
        popup.bind('<FocusOut>',lambda _event:popup.after_idle(lambda:self._close_reason_popup_if_unfocused(popup)))
        shell=ttk.Frame(popup,padding=6)
        shell.pack(fill='both',expand=True)
        header=ttk.Frame(shell)
        header.pack(fill='x',pady=(0,4))
        ttk.Label(header,text='本次交易理由').pack(side='left')
        ttk.Button(header,text='详细…',command=lambda:self._manage_reasons_detail()).pack(side='right')
        list_frame=ttk.Frame(shell)
        list_frame.pack(fill='both',expand=True)
        canvas=tk.Canvas(list_frame,width=300,height=260,highlightthickness=0)
        scrollbar=ttk.Scrollbar(list_frame,orient='vertical',command=canvas.yview)
        body=ttk.Frame(canvas)
        body.bind('<Configure>',lambda _event:canvas.configure(scrollregion=canvas.bbox('all')))
        canvas.create_window((0,0),window=body,anchor='nw')
        canvas.configure(yscrollcommand=scrollbar.set)
        canvas.pack(side='left',fill='both',expand=True)
        scrollbar.pack(side='right',fill='y')
        active=[item for item in self.library if item.get('active',True)]
        if not active:
            ttk.Label(body,text='暂无启用的理由标签').pack(anchor='w',pady=8)
        for item in active:
            ident=item['id']
            selected=tk.BooleanVar(popup,value=ident in self.selected)
            ttk.Checkbutton(body,text=item.get('name',str(ident)),variable=selected,
                command=lambda key=ident,var=selected:self._toggle_reason(key,var.get())).pack(anchor='w',fill='x',pady=1)
        ttk.Separator(shell).pack(fill='x',pady=(4,3))
        ttk.Label(shell,text='勾选后用于下一笔模拟交易').pack(anchor='w')
        popup.update_idletasks()
        width=max(330,popup.winfo_reqwidth())
        height=min(330,popup.winfo_reqheight())
        x=self.reason_button.winfo_rootx()
        x=max(0,min(x,popup.winfo_screenwidth()-width))
        y=self.reason_button.winfo_rooty()-height-4
        if y<0:
            y=self.reason_button.winfo_rooty()+self.reason_button.winfo_height()+4
        popup.geometry(f'{width}x{height}+{x}+{y}')
        popup.focus_force()

    def _close_reason_popup_if_unfocused(self,popup):
        if getattr(self,'_reason_popup',None) is not popup:
            return
        try:
            focused=popup.focus_get()
            if focused is not None and focused.winfo_toplevel() == popup:
                return
        except tk.TclError:
            pass
        self._close_reason_popup()

    def _close_reason_popup(self):
        popup=getattr(self,'_reason_popup',None)
        if popup is not None:
            try:
                if popup.winfo_exists():popup.destroy()
            except tk.TclError:
                pass
        self._reason_popup=None

    def _toggle_reason(self,ident,selected):
        if selected and ident not in self.selected:
            self.selected.append(ident)
        elif not selected and ident in self.selected:
            self.selected.remove(ident)
        self._reason_label()
        try:
            self.save_preferences()
        except OSError as exc:
            self._warn('理由保存失败',exc)

    def _manage_reasons_detail(self):
        self._close_reason_popup()
        result=manage_reasons(self.win,self.library,self.selected)
        if result is not None:
            self.library,self.selected = result
            self._reason_label()
            self.save_preferences()

    def _reason_label(self):
        self.reason_text.set(f'理由（已选{len(self.selected)}）')

    def _fork(self):
        if not self.session.has_future_actions:
            return True
        if not messagebox.askyesno('建立新训练分支','当前时点之后存在训练操作。继续会另存旧分支并移除未来操作，是否继续？',parent=self.win):
            return False
        backup = self.path.with_name(self.path.stem+'_branch_'+datetime.now().strftime('%Y%m%d_%H%M%S_%f')+'.json')
        save_state(backup,{**self.session.state(),'symbol':self.loaded_symbol,'lines':self.lines})
        self.session.fork()
        self.lines = [line for line in self.lines if line['created_i'] <= self.session.cursor]
        return True

    def _offset(self,reference):
        value = float(self.settings.get('offset',0))
        mode = self.settings.get('offset_mode','fixed')
        if mode == 'fee2x':
            return reference*float(self.settings.get('fee_rate',.0005))*float(self.settings.get('fee_offset_multiplier',2.0))
        if mode == 'percent':
            return reference*value/100
        if mode == 'atr':
            i = self.session.cursor
            data = self.bars[max(1,i-13):i+1]
            if not data:
                raise ValueError('ATR历史不足')
            start = max(1,i-13)
            return value*sum(max(b.high-b.low,abs(b.high-self.bars[start+j-1].close),abs(b.low-self.bars[start+j-1].close)) for j,b in enumerate(data))/len(data)
        return value

    def _rr_target(self,entry,stop,side,rr):
        risk=entry-stop if side=='long' else stop-entry
        return fixed_rr_target(entry,risk,side,rr,self.settings.get('fee_rate',.0005),
                               self.settings.get('fee_offset_multiplier',2.0))

    def _rr_from_target(self,entry,stop,side,target):
        risk=entry-stop if side=='long' else stop-entry
        fee=float(self.settings.get('fee_rate',.0005))*float(self.settings.get('fee_offset_multiplier',2.0))/2
        reward=(target-entry if side=='long' else entry-target)-fee*(entry+target)
        return max(1e-9,reward/risk) if risk>0 else float(self.settings.get('rr',2))

    def _rr_summary(self, plan, trade):
        entry, stop, target = (plan[level] for level in ('entry', 'stop', 'target'))
        risk = abs(entry - stop)
        if trade and trade.status == 'open':
            qty = trade.qty
            fee_rate = float(trade.params.get('fee_rate', 0))
            entry_fee = trade.fees
        elif risk:
            qty = 100.0 / risk
            settings = trade.params if trade else self.settings
            fee_rate = float(settings.get('fee_rate', .0005))
            entry_fee = entry * qty * fee_rate
        else:
            return ''

        direction = 1 if plan['side'] == 'long' else -1
        stop_net = direction * (stop - entry) * qty - entry_fee - stop * qty * fee_rate
        summary = f'按价成交 · 止损 {stop_net:+.2f} U'
        if target is None:
            return f'{summary} · 动态止盈'
        target_net = direction * (target - entry) * qty - entry_fee - target * qty * fee_rate
        if trade is None and self.settings.get('dynamic_stop_enabled', False):
            return f'{summary} · 参考目标 {target_net:+.2f} U · 动态止盈'
        if stop_net < 0 < target_net:
            return f'{summary} · 止盈 {target_net:+.2f} U · 净盈亏比 {target_net / -stop_net:.2f}'
        return f'{summary} · 止盈 {target_net:+.2f} U'

    def open(self,side,stop=None,source=None):
        self.pause()
        if not self.session:
            return False
        try:
            if not self._fork():
                return False
            i = self.session.cursor
            count = int(self.settings.get('lookback',3))
            if i+1 < count:
                raise ValueError('止损参考K线不足')
            recent = self.bars[i-count+1:i+1]
            if stop is None:
                reference = min(b.low for b in recent) if side == 'long' else max(b.high for b in recent)
                stop = reference+self._offset(reference)*(-1 if side == 'long' else 1)
            tags = [copy.deepcopy(t) for t in self.library if t['id'] in self.selected and t.get('active',True)]
            self.session.fee_rate = float(self.settings.get('fee_rate',.0005))
            self.session.slippage = float(self.settings.get('slippage',0))
            risk_cash = 100.0
            rr_value=float(self.rr_draft.get('rr',self.settings.get('rr',2))) if source=='mouse' and self.rr_draft else float(self.settings.get('rr',2))
            entry_mode='limit' if source=='mouse' and self.rr_draft else self.settings.get('entry_mode','close')
            entry=float(self.rr_draft['entry']) if entry_mode=='limit' else None
            t = self.session.open(side,float(stop),rr_value,float(self.settings.get('qty',1)),
                entry_mode=entry_mode,entry=entry,tags=tags,note=self.note.get(),params=self.settings,
                source=source or ('8' if side == 'long' else '9'),risk_cash=risk_cash)
            if source=='mouse':
                self.rr_draft=None
                self.draft=[]
                self.drawing='inspect'
            self.persist()
            self.update_view()
            reason_note='；本笔未选理由' if not tags else ''
            self.status.set(f'模拟委托 #{t.id}：{t.status}；{t.reason or "已保存参数和规则快照"}{reason_note}；空格继续回放')
            return True
        except Exception as exc:
            self._warn('无法模拟开仓',exc)
            return False

    def close(self):
        self.pause()
        if self.session and self.session.open_trade:
            try:
                if self._fork():
                    self.session.close()
                    self.persist()
                    self.update_view()
            except Exception as exc:
                self._warn('模拟平仓失败',exc)

    def modify(self):
        self.pause()
        if not self.session or not self.session.open_trade:
            return
        t = self.session.open_trade
        stop = simpledialog.askfloat('修改模拟止损','新的止损价（训练人工管理）',initialvalue=t.stop,parent=self.win)
        if stop is None:
            return
        target = simpledialog.askfloat('修改模拟止盈','新的止盈价',initialvalue=t.target or t.entry,parent=self.win)
        if target is None:
            return
        try:
            if self._fork():
                self.session.modify(stop,target)
                self.persist()
                self.update_view()
        except Exception as exc:
            self._warn('保护价无效',exc)

    def cancel_pending(self):
        if self.session and self.session.pending_trade and self._fork():
            self.session.cancel_pending()
            self.persist()
            self.update_view()

    def undo_last_trade(self):
        self.pause()
        if not self.session or not self.session.trades:
            self.status.set('当前回放位置没有可撤销的模拟交易。')
            return False
        trade=self.session.trades[-1]
        if not messagebox.askyesno(
            '撤销上一笔模拟交易',
            f'撤销模拟交易 #{trade.id}（包括开仓、平仓和期间的保护价修改），保留当前回放位置？',
            parent=self.win,
        ):
            return False
        return self.save_trade_change(self.session.undo_last_trade, f'已撤销模拟交易 #{trade.id}')

    def save_trade_change(self, change, success_message, parent=None):
        self.pause()
        session = self.session
        previous_events = session.events
        try:
            if not change():
                self.status.set('当前回放位置没有找到这笔模拟交易。')
                return False
            self.persist()
        except Exception as exc:
            session.events = previous_events
            session._rebuild()
            messagebox.showwarning('交易记录保存失败', str(exc), parent=parent or self.win)
            return False
        self.update_view()
        self.status.set(success_message)
        return True

    def move(self,n):
        self.pause()
        self.rr_draft,self.draft = None,[]
        if self.session:
            try:
                self.session.advance(n)
                self.pan = 0
                self.persist()
                self.update_view(render=False)
                self._schedule_draw_idle()
            except Exception as exc:
                self._warn('回放失败',exc)

    def _double_step(self,direction):
        self.move(direction*9)
        return 'break'

    def move_by_step(self,direction):
        self.move(direction*self._step_size())

    def seek(self):
        if not self.session:
            return
        try:
            value = self.start_index.get().strip()
            if value.startswith('#') or value.isdigit():
                dest = int(value.lstrip('#'))-1
            else:
                ts = int(datetime.fromisoformat(value).replace(tzinfo=CHINA).timestamp()*1000)
                dest = next((i for i,b in enumerate(self.bars) if b.ts >= ts),len(self.bars)-1)
            self.move(dest-self.session.cursor)
        except Exception as exc:
            self._warn('定位格式无效',exc)

    def _seek_from_entry(self,event=None):
        self.seek()
        return 'break'

    def choose_start_date(self):
        """Open a small calendar and put the chosen Beijing date in the start field."""
        if not self.bars:
            self._warn('选择日期','请先加载一个本地品种。')
            return
        from datetime import date
        current=date.fromtimestamp(self.bars[self.session.cursor].ts/1000+8*3600) if self.session else date.fromtimestamp(self.bars[0].ts/1000+8*3600)
        try:
            typed=self.start_index.get().strip()
            if not typed.startswith('#'):
                current=date.fromisoformat(typed[:10])
        except ValueError:
            pass
        popup=tk.Toplevel(self.win)
        popup.title('选择复盘开始日期')
        popup.transient(self.win)
        popup.resizable(False,False)
        year,month=current.year,current.month
        title=tk.StringVar(popup)
        body=ttk.Frame(popup,padding=8)
        body.pack()
        header=ttk.Frame(body)
        header.pack(fill='x')
        ttk.Button(header,text='‹',width=3,command=lambda:shift(-1)).pack(side='left')
        ttk.Label(header,textvariable=title,anchor='center').pack(side='left',fill='x',expand=True)
        ttk.Button(header,text='›',width=3,command=lambda:shift(1)).pack(side='right')
        grid=ttk.Frame(body)
        grid.pack(pady=6)
        for col,label in enumerate(('一','二','三','四','五','六','日')):
            ttk.Label(grid,text=label,width=4,anchor='center').grid(row=0,column=col,padx=1,pady=2)
        def choose(day):
            self.start_index.delete(0,'end')
            self.start_index.insert(0,f'{year:04d}-{month:02d}-{day:02d}')
            popup.destroy()
            self.seek()
        def render():
            nonlocal year,month
            title.set(f'{year}年 {month}月')
            for child in grid.winfo_children()[7:]:
                child.destroy()
            for row,week in enumerate(pycalendar.monthcalendar(year,month),1):
                for col,day in enumerate(week):
                    if day:
                        ttk.Button(grid,text=str(day),width=4,command=lambda d=day:choose(d)).grid(row=row,column=col,padx=1,pady=1)
        def shift(delta):
            nonlocal year,month
            year,month=year+(month==12 and delta>0)-(month==1 and delta<0),(month-1+delta)%12+1
            render()
        render()

    def random_start_date(self):
        if not self.bars:
            self._warn('随机日期','请先加载一个本地品种。')
            return
        bar=random.choice(self.bars)
        selected_date=datetime.fromtimestamp(bar.ts/1000,CHINA).strftime('%Y-%m-%d')
        self.start_index.delete(0,'end')
        self.start_index.insert(0,selected_date)
        self.seek()

    def pause(self):
        self.playing = False
        if self._job is not None:
            self.win.after_cancel(self._job)
            self._job = None

    def play(self):
        if self.playing:
            self.pause()
            return
        if not self.session:
            return
        self.rr_draft,self.draft = None,[]
        self.playing = True
        def tick():
            self._job = None
            if not self.playing:
                return
            started=time.perf_counter()
            try:
                self.session.advance()
                self.pan = 0
                self.persist()
                self.update_view()
                if self.session.cursor >= len(self.bars)-1:
                    self.pause()
                else:
                    interval=max(10,int(self.settings.get('speed_ms',500)))
                    elapsed=int((time.perf_counter()-started)*1000)
                    self._job = self.win.after(max(10,interval-elapsed),tick)
            except Exception as exc:
                self.pause()
                self._warn('播放已暂停',exc)
        self._job = self.win.after(1,tick)

    def _patterns(self,i):
        found = patterns(self.bars,i,wick_body=float(self.settings.get('wick_body',2)),
                         wick_range=float(self.settings.get('wick_range',.55)),retrace=float(self.settings.get('retrace',.6)))
        enabled = self.settings.get('enabled_patterns',found)
        return [x for x in found if x in enabled]

    def scan(self,kind,period=None):
        self.pause()
        self.rr_draft,self.draft = None,[]
        if not self.session:
            return
        self.playing = True
        def chunk():
            self._job = None
            if not self.playing:
                return
            try:
                hit = None
                for _ in range(250):
                    if self.session.cursor >= len(self.bars)-1:
                        break
                    self.session.advance()
                    i = self.session.cursor
                    b = self.bars[i]
                    if kind == 'ema':
                        value = self._display_ema_1h(period)[i]
                        tolerance = (value or 0)*float(self.settings.get('touch_tolerance_pct',0))/100
                        if value is not None and b.low-tolerance <= value <= b.high+tolerance:
                            hit = f'首次触碰EMA{period}={value:.8g}；{stamp(b.ts)}；High/Low容差检测'
                    else:
                        found = self._patterns(i)
                        if found:
                            hit = f'形态暂停：{"、".join(found)}；{stamp(b.ts)}'
                    if hit:
                        break
                self.pan = 0
                self.persist()
                self.update_view()
                if hit or self.session.cursor >= len(self.bars)-1:
                    self.pause()
                    self.status.set(hit or '已回放至本地数据末尾，无后续匹配')
                else:
                    self._job = self.win.after(1,chunk)
            except Exception as exc:
                self.pause()
                self._warn('扫描暂停',exc)
        self._job = self.win.after(1,chunk)

    def _space_press(self,event):
        if not self._space_held:
            self._space_held=True
            self.play()
        return 'break'

    def _space_release(self,event):
        self._space_held=False
        return 'break' if getattr(event,'keysym',None)=='space' else None

    def _enter_confirm(self,event):
        if isinstance(event.widget,(tk.Entry,ttk.Entry,ttk.Combobox,tk.Text,tk.Listbox)):
            return None
        if self._enter_held:
            return 'break'
        if self.rr_draft:
            self._enter_held=True
            self.confirm_rr()
            return 'break'
        return None

    def _enter_release(self,event):
        self._enter_held=False
        return None

    def on_key(self,event):
        if event.keysym=='Escape' and self.drawing=='line':
            self.draft=[]
            self.drawing='inspect'
            self._clear_line_preview()
            self.status.set('已取消画线。')
            return 'break'
        if event.keysym=='space':
            return self._space_press(event)
        if isinstance(event.widget,(tk.Entry,ttk.Entry,ttk.Combobox,tk.Text,tk.Listbox)):
            return
        if event.keysym == 'Delete' and self.selected_line is not None:
            return self._delete_selected_line()
        key = event.keysym
        actions = {'1':lambda:self.move(1),'Right':lambda:self.move_by_step(1),'Left':lambda:self.move_by_step(-1),
                   'space':self.play,'8':lambda:self.open('long'),'9':lambda:self.open('short'),
                   '6':lambda:self.scan('pattern'),'Escape':lambda:self.set_drawing('inspect')}
        if key in actions:
            actions[key]()
            return 'break'
        if key in ('2','3','4','5'):
            slot={'2':21,'3':55,'4':114,'5':233}[key]
            self.scan('ema',self._ema_period(slot))
            return 'break'

    def update_view(self,*,render=True):
        if not self.session:
            return
        i = self.session.cursor
        cfg = self.settings
        ctx = context(self.bars,i,series=self.session.series,flat_pct=float(cfg.get('flat_pct',.01)),
                      gentle_pct=float(cfg.get('gentle_pct',.05)),steep_pct=float(cfg.get('steep_pct',.15)),
                      lookback=int(cfg.get('slope_lookback',5)),include_timeframes=False)
        self.context_text.set(f'EMA233：{ctx["side233"]} · {ctx["slope233"]}（研究分类） · 同侧{ctx["confirmation"]}根 · '
                              f'{ctx["cross"]}维持{ctx["cross_hours"]}根 · 形态：{"、".join(self._patterns(i)) or "无"}')
        t = self.session.open_trade or self.session.pending_trade
        entry_price=t.params.get('limit_entry',t.entry) if t and t.status=='pending' else t.entry if t else None
        target_label=f'TP {t.target:.8g}' if t and t.target is not None else '动态止盈'
        self.position_text.set(f'模拟#{t.id} {t.side} · {t.status} · {"挂单价" if t.status=="pending" else "入场"}{entry_price:.8g} SL {t.stop:.8g} {target_label} 数量{t.qty:.6g}' if t else '无模拟持仓 / 待成交')
        self._prepare_chart_history()
        gaps = bisect_right(self._gap_indices, i)
        closed_count = sum(trade.status == 'closed' for trade in self.session.trades)
        self.status.set(f'{self.loaded_symbol} · 北京时间{stamp(self.bars[i].ts)}开盘小时已收盘 · {i+1}/{len(self.bars)}根 · '
                        f'缺口{gaps}处 · EMA233{"已预热" if i >= 232 else "预热不足"} · 已平仓{closed_count}笔 · 仅本地模拟')
        if render:
            self.draw()

    def toggle_chart(self,timeframe):
        self.maximized_chart = None if self.maximized_chart == timeframe else timeframe
        for tf,canvas in self.chart_canvases.items():
            panel=canvas.master
            header=panel.winfo_children()[0]
            button=header.winfo_children()[1]
            if self.maximized_chart is None or tf == self.maximized_chart:
                panel.grid()
            else:
                panel.grid_remove()
            button.configure(text='还原' if self.maximized_chart == tf else '最大化')
        self.draw()

    def zoom(self,event):
        self.view_count = max(20,min(500,self.view_count+(-10 if event.delta > 0 else 10)))
        self.draw()

    def pan_start(self,event):
        tf=next((key for key,value in self.chart_canvases.items() if value == event.widget),'1H')
        self._pan_anchor = (event.x,self.pan,tf)

    def pan_move(self,event):
        if self.session and hasattr(self,'_pan_anchor'):
            anchor,initial,tf = self._pan_anchor
            if tf not in self.geometry:
                return
            slot = self.geometry[tf]['slot']
            self.pan = min(self.session.cursor,max(0,initial+int((event.x-anchor)/slot)))
            self.draw()

    def set_drawing(self,mode):
        had_rr = self.rr_draft is not None
        self.drawing,self.draft,self.rr_draft = mode,[],None
        self._clear_line_preview()
        if mode in ('rr_long','rr_short'):
            self.create_default_rr('long' if mode=='rr_long' else 'short')
            return
        else:
            prompt='点选两处画线；Esc取消当前操作。' if mode=='line' else '读价模式'
        self.status.set(prompt)
        if had_rr or mode != 'line':
            self.draw()

    def create_default_rr(self,side):
        if not self.session or self.session.cursor<2:
            self._warn('RR无法生成','至少需要当前K线和之前两根已收盘K线。')
            return
        i=self.session.cursor
        entry=self.bars[i].close
        count=max(1,int(self.settings.get('rr_stop_lookback',3)))
        recent=self.bars[max(0,i-count+1):i+1]
        trs=[]
        for j in range(max(0,i-13),i+1):
            b=self.bars[j]
            prev=self.bars[j-1].close if j else b.open
            trs.append(max(b.high-b.low,abs(b.high-prev),abs(b.low-prev)))
        atr=sum(trs)/len(trs)
        multiplier=float(self.settings.get('rr_atr_multiplier',.5))
        buffer=multiplier*atr
        if side=='long':
            stop=min(b.low for b in recent)-buffer
            risk=entry-stop
        else:
            stop=max(b.high for b in recent)+buffer
            risk=stop-entry
        if risk<=0:
            self._warn('RR方向无效','自动止损没有位于入场价的正确一侧。')
            return
        rr=float(self.settings.get('rr',2))
        target=self._rr_target(entry,stop,side,rr)
        if target<=0:
            self._warn('RR目标价无效','当前空头止损距离与RR倍数会使目标价小于等于0，请调整RR参数或止损参考范围。')
            return
        self.drawing='rr_'+side
        self.rr_draft={'entry':entry,'stop':stop,'target':target,'side':side,'i':i,'rr':rr,'atr':atr,'buffer':buffer}
        self.draft=[]
        self.status.set(f'{"多" if side=="long" else "空"}头RR已生成：入场=当前收盘 {entry:.8g}；止损参考{len(recent)}根，ATR缓冲{multiplier:g}倍，止损 {stop:.8g}；ATR14={atr:.8g}；止损风险100U；RR={rr:g}。可拖动入场、止损或目标线；确认后按限价模拟待成交。')
        self.draw()

    def _rr_handle(self,event):
        rr=self.rr_draft
        g=self.geometry.get('1H')
        if not rr or not g or event.x<g['candle_right']-30:
            return None
        scale=(g['bottom']-g['top'])/(g['hi']-g['lo'])
        for key in ('entry','stop','target'):
            line_y=g['bottom']-(rr[key]-g['lo'])*scale
            if abs(event.y-line_y)<=18:
                return key
        return None

    def drag_rr(self,event):
        key=getattr(self,'_drag_rr_key',None)
        rr=self.rr_draft
        g=self.geometry.get('1H')
        if not key or not rr or not g or event.widget!=self.canvas:
            return
        mapping=getattr(self,'_rr_drag_mapping',None)
        if mapping and mapping['key']==key:
            price=mapping['start_price']-(event.y-mapping['start_y'])*(mapping['hi']-mapping['lo'])/(mapping['bottom']-mapping['top'])
        else:
            price=g['hi']-(event.y-g['top'])/(g['bottom']-g['top'])*(g['hi']-g['lo'])
        sign=1 if rr['side']=='long' else -1
        if key=='entry':
            if sign*(price-rr['stop'])<=0:
                price=rr['stop']+sign*max(abs(rr['stop'])*1e-8,1e-8)
            if sign<0:
                min_entry=rr['stop']*rr['rr']/(rr['rr']+1)+1e-8
                price=max(price,min_entry)
            rr['entry']=price
            risk=sign*(price-rr['stop'])
            rr['target']=self._rr_target(price,rr['stop'],rr['side'],rr['rr'])
        elif key=='stop':
            if sign*(rr['entry']-price)<=0:
                price=rr['entry']-sign*max(abs(rr['entry'])*1e-8,1e-8)
            if sign<0:
                max_stop=rr['entry']*(1+1/rr['rr'])-1e-8
                price=min(price,max_stop)
            rr['stop']=price
            risk=sign*(rr['entry']-price)
            rr['target']=self._rr_target(rr['entry'],price,rr['side'],rr['rr'])
        else:
            reward=sign*(price-rr['entry'])
            if reward<=0:
                price=rr['entry']+sign*max(abs(rr['entry'])*1e-8,1e-8)
                reward=sign*(price-rr['entry'])
            price=max(price,1e-8)
            rr['target']=price
            rr['rr']=self._rr_from_target(rr['entry'],rr['stop'],rr['side'],price)
        self.draw()

    def end_drag_rr(self,event):
        self._drag_rr_key=None
        self._rr_drag_mapping=None

    def _point(self,event):
        tf=next((key for key,value in self.chart_canvases.items() if value == event.widget),'1H')
        g = self.geometry.get(tf)
        if not g or not g['top'] <= event.y <= g['bottom'] or not g['left'] <= event.x <= g['right']:
            return None
        i = max(0,min(len(g['data'])-1,int((event.x-g['left'])/g['slot'])))
        price = g['hi']-(event.y-g['top'])/(g['bottom']-g['top'])*(g['hi']-g['lo'])
        return g['data'][i].ts,price,tf

    def hover(self,event):
        canvas=event.widget
        if self.drawing=='line' and self.draft and canvas==self.canvas:
            self._line_cursor=self._line_point(event)
            self._update_line_preview()
            return
        detail=self._trade_detail_at(canvas,event.x,event.y)
        if detail:
            if getattr(self,'_hovered_trade',None)!=(canvas,detail) or not canvas.find_withtag('trade_hover_tip'):
                self._show_trade_tooltip(canvas,event.x,event.y,detail)
                self._hovered_trade=(canvas,detail)
            return
        canvas.delete('trade_hover_tip')
        self._hovered_trade=None
        point = self._point(event)
        if point:
            self.status.set(f'{stamp(point[0])} · 光标价 {point[1]:.8g} · {self.drawing} · 当前回放{stamp(self.bars[self.session.cursor].ts)}')

    def _trade_detail_at(self,canvas,x,y):
        candidates=canvas.find_overlapping(x-4,y-4,x+4,y+4)
        for item in reversed(candidates):
            for tag in canvas.gettags(item):
                detail=getattr(self,'_trade_marker_details',{}).get(tag)
                if detail:
                    return detail
        return None

    def _show_trade_tooltip(self,canvas,x,y,text):
        canvas.delete('trade_hover_tip')
        width=max(1,canvas.winfo_width())
        height=max(1,canvas.winfo_height())
        text_id=canvas.create_text(x+14,y+14,anchor='nw',text=text,fill='#f3f6fa',
            font=('Microsoft YaHei UI',9),width=min(360,max(180,width-24)),tags=('trade_hover_tip',))
        box=canvas.bbox(text_id)
        if not box:
            return
        dx=min(0,width-box[2]-8)
        dy=min(0,height-box[3]-8)
        if box[0]+dx<8:
            dx=8-box[0]
        if box[1]+dy<8:
            dy=8-box[1]
        canvas.move(text_id,dx,dy)
        box=canvas.bbox(text_id)
        if box:
            background=canvas.create_rectangle(box[0]-7,box[1]-5,box[2]+7,box[3]+5,
                fill='#202b36',outline='#8497aa',width=1,tags=('trade_hover_tip',))
            canvas.tag_lower(background,text_id)

    def _hide_trade_tooltip(self,event=None):
        canvas=getattr(event,'widget',None)
        if canvas is not None:
            canvas.delete('trade_hover_tip')
            if canvas is self.canvas and self.drawing=='line':
                self._line_cursor=None
                canvas.delete('line_preview')
        self._hovered_trade=None

    def click_chart(self,event):
        event.widget.focus_set()
        handle=self._rr_handle(event) if event.widget==self.canvas else None
        if handle:
            self._drag_rr_key=handle
            g=self.geometry['1H']
            self._rr_drag_mapping={'key':handle,'start_y':event.y,'start_price':self.rr_draft[handle],
                                   'lo':g['lo'],'hi':g['hi'],'top':g['top'],'bottom':g['bottom']}
            return
        self._drag_rr_key=None
        self._rr_drag_mapping=None
        # RR now starts from an automatic current-close plan. Ignore stray chart
        # clicks so the old two-click price picker cannot replace that plan.
        if self.drawing.startswith('rr_'):
            return
        point = self._point(event)
        if not point:
            return
        ts,price,timeframe=point
        if self.drawing == 'inspect':
            selected = self._line_hit_test(event.x,event.y) if timeframe == '1H' else None
            if selected is not None:
                self.selected_line = selected
                self.draw()
                self.status.set(f'已选中第 {selected+1} 条线，按 Delete 删除。')
                return 'break'
            if self.selected_line is not None:
                self.selected_line = None
                self.draw()
            self.status.set(f'{timeframe} · {stamp(ts)} · 价格 {price:.8g}')
            return
        if self.drawing == 'line':
            if timeframe != '1H':
                self.status.set('画线仅支持1H图。')
                return
            self._click_draw_line(event)

    def confirm_rr(self):
        if self.rr_draft:
            self.open(self.rr_draft['side'],self.rr_draft['stop'],'mouse')

    def _display_ema_1h(self,period):
        if period in self.session.series:
            return self.session.series[period]
        if period not in self._custom_ema_cache:
            self._custom_ema_cache[period]=ema([bar.close for bar in self.bars],period)
        return self._custom_ema_cache[period]

    def _prepare_chart_history(self):
        if getattr(self, '_chart_history_bars', None) is self.bars:
            return
        self._chart_history_bars = self.bars
        self._gap_indices = [i for i in range(1, len(self.bars))
                             if self.bars[i].ts - self.bars[i-1].ts != HOUR]
        self._aggregated_chart_bars = {}
        self._aggregated_chart_ema = {}

    def _visible_timeframe(self, timeframe, end, count, periods):
        if timeframe not in self._aggregated_chart_bars:
            self._aggregated_chart_bars[timeframe] = aggregate_bars(self.bars, timeframe)
        source = self._aggregated_chart_bars[timeframe]
        cached_periods, all_ema = self._aggregated_chart_ema.get(timeframe, ((), {}))
        if cached_periods != periods:
            closes = [bar.close for bar in source]
            all_ema = {period: ema(closes, period) for period in set(periods)}
            self._aggregated_chart_ema[timeframe] = (periods, all_ema)

        bucket = bucket_start(self.bars[end-1].ts, timeframe)
        last = bisect_left(source, bucket, key=lambda bar: bar.ts)
        start = max(0, last + 1 - count)
        data = source[start:last+1]
        series = {period: values[start:last+1] for period, values in all_ema.items()}
        if end < len(self.bars) and bucket_start(self.bars[end].ts, timeframe) == bucket:
            # Replace the final bucket with the hours visible at the replay cursor.
            hour_start = bisect_left(self.bars, bucket, hi=end, key=lambda bar: bar.ts)
            data[-1] = aggregate_bars(self.bars[hour_start:end], timeframe)[0]
            for period, values in series.items():
                if last + 1 < period:
                    continue
                if last + 1 == period:
                    closes = [bar.close for bar in source[:last]] + [data[-1].close]
                    values[-1] = ema(closes, period)[-1]
                else:
                    alpha = 2 / (period + 1)
                    values[-1] = alpha * data[-1].close + (1-alpha) * all_ema[period][last-1]
        return data, series

    def _draw_ema_legend(self,canvas):
        for index,slot in enumerate((21,55,114,233)):
            x=12+index*106
            period=int(self.settings.get(f'ema{slot}_period',slot))
            enabled=self.settings.get(f'ema{slot}_visible',True)
            color=self.settings[f'ema{slot}_color'] if enabled else '#778393'
            width=float(self.settings.get(f'ema{slot}_width',1.5))
            canvas.create_line(x,35,x+24,35,fill=color,width=width,
                               dash=(4,3) if slot in (114,233) else (),tags=('ema_legend',))
            canvas.create_text(x+29,35,anchor='w',text=f'EMA{period}'+(' 隐藏' if not enabled else ''),
                               fill=color,font=('TkDefaultFont',8),tags=('ema_legend',))

    def draw(self):
        self._render_job = None
        self._trade_marker_details={}
        if not self.session or not self.bars:
            for tf,canvas in self.chart_canvases.items():
                canvas.delete('ema_legend')
                if tf==(self.maximized_chart or '1W'):
                    self._draw_ema_legend(canvas)
            return
        self._prepare_chart_history()
        main_end = max(1,self.session.cursor+1-self.pan)
        self.geometry = {}
        for tf,canvas in self.chart_canvases.items():
            canvas.delete('all')
            if self.maximized_chart and tf!=self.maximized_chart:
                continue
            w,h=max(480,canvas.winfo_width()),max(220,canvas.winfo_height())
            count=self.view_count if tf == '1H' else min(250,max(30,self.view_count))
            ema_slots=(21,55,114,233)
            periods=tuple(int(self.settings.get(f'ema{slot}_period',slot)) for slot in ema_slots)
            if tf == '1H':
                offset = max(0, main_end-count)
                data = self.bars[offset:main_end]
                series = {period: self._display_ema_1h(period)[offset:main_end] for period in set(periods)}
            else:
                data, series = self._visible_timeframe(tf, main_end, count, periods)
            values=[bar.low for bar in data]+[bar.high for bar in data]
            active_trade=self.session.open_trade
            pending_trade=self.session.pending_trade
            rr_visible=self.rr_draft if self.rr_draft and self.rr_draft['i']<=self.session.cursor else None
            if rr_visible is None and pending_trade and pending_trade.params.get('entry_mode')=='limit':
                pending_entry=float(pending_trade.params['limit_entry'])
                pending_risk=abs(pending_entry-pending_trade.stop)
                rr_visible={'entry':pending_entry,'stop':pending_trade.stop,
                            'target':None if pending_trade.params.get('dynamic_stop_enabled',False) else fixed_rr_target(
                                pending_entry,pending_risk,pending_trade.side,pending_trade.params['rr'],
                                pending_trade.params.get('fee_rate',0),pending_trade.params.get('fee_offset_multiplier',2.0)),
                            'side':pending_trade.side}
            if tf=='1H' and rr_visible:
                values.extend(rr_visible[level] for level in ('entry','stop','target') if rr_visible[level] is not None)
            if tf=='4H' and active_trade:
                values.append(active_trade.entry)
            for slot_id,period in zip(ema_slots,periods):
                if self.settings.get(f'ema{slot_id}_visible',True):
                    values.extend(v for v in series[period] if v is not None)
            lo,hi=min(values),max(values)
            pad=max((hi-lo)*.05,hi*.0001)
            lo,hi=lo-pad,hi+pad
            show_legend=tf==(self.maximized_chart or '1W')
            left,right,top,bottom=62,w-74,52 if show_legend else 26,h-34
            candle_right=right-(right-left)*.22
            slot=(candle_right-left)/len(data)
            def y(price):
                return bottom-(price-lo)/(hi-lo)*(bottom-top)
            canvas.create_text(8,5,anchor='nw',text=f'{tf} · {"已收盘" if data[-1].confirmed else "形成中 / 缺口"}',fill='#e1e7ef',font=('Microsoft YaHei UI',10,'bold'))
            if show_legend:
                self._draw_ema_legend(canvas)
            for q in range(3):
                price=lo+(hi-lo)*q/2
                canvas.create_line(left,y(price),right,y(price),fill='#24313e')
                canvas.create_text(right+4,y(price),anchor='w',text=f'{price:.6g}',fill='#9baabd')
            label_step=max(1,len(data)//5)
            for j,bar in enumerate(data):
                x=left+(j+.5)*slot
                color='#36c49a' if bar.close>=bar.open else '#f0717d'
                canvas.create_line(x,y(bar.high),x,y(bar.low),fill=color)
                canvas.create_rectangle(x-max(1,slot*.30),y(max(bar.open,bar.close)),x+max(1,slot*.30),max(y(min(bar.open,bar.close)),y(max(bar.open,bar.close))+1),fill=color,outline=color)
                if self.settings.get('show_chart_time',True) and j%label_step==0:
                    label=stamp(bar.ts)[0:16] if tf in ('1H','4H') else stamp(bar.ts)[:10]
                    canvas.create_text(x,bottom+13,text=label,fill='#9baabd',font=('TkDefaultFont',8))
            for slot_id,period in zip(ema_slots,periods):
                if not self.settings.get(f'ema{slot_id}_visible',True):
                    continue
                coords=[]
                for j in range(len(data)):
                    value=series[period][j]
                    if value is not None:
                        coords.extend((left+(j+.5)*slot,y(value)))
                if len(coords)>=4:
                    default={21:'#f0717d',55:'#36c49a',114:'#b08ae0',233:'#f08a55'}[slot_id]
                    style=(4,3) if slot_id in (114,233) else ()
                    canvas.create_line(*coords,fill=self.settings.get(f'ema{slot_id}_color',default),width=float(self.settings.get(f'ema{slot_id}_width',1.5)),dash=style,tags=(f'ema_line_{slot_id}',))
            if tf=='4H' and active_trade:
                entry_y=y(active_trade.entry)
                canvas.create_line(left,entry_y,right,entry_y,fill='#70a8ff',width=2,dash=(7,4),tags=('position_cost',))
                canvas.create_text(left+5,entry_y-3,anchor='sw',text=f'持仓成本 {active_trade.entry:.7g}',fill='#8fc0ff',tags=('position_cost',))
            self.geometry[tf]={'left':left,'right':right,'candle_right':candle_right,'top':top,'bottom':bottom,'lo':lo,'hi':hi,'slot':slot,'data':data}
            if tf!='1H':
                continue
            self.geometry[tf]['offset'] = offset
            for index,line in enumerate(self.lines):
                if line['created_i']<=self.session.cursor:
                    self._draw_saved_line(line,index)
            active=active_trade
            rr=rr_visible
            if active:
                rr={'entry':active.entry,'stop':active.stop,'target':active.target,'side':active.side}
            if rr:
                x0=candle_right+4
                for level,color in [('stop','#6e333f'),('target','#235849')]:
                    if rr[level] is None:
                        continue
                    y0,y1=sorted((y(rr['entry']),y(rr[level])))
                    if y0<bottom and y1>top:
                        canvas.create_rectangle(x0,max(top,y0),right,min(bottom,y1),fill=color,stipple='gray50',outline='')
                for level,color,guide in [('entry','#70a8ff','#3a4c66'),
                                          ('stop','#ff7b7b','#654548'),
                                          ('target','#62d69b','#365649')]:
                    if rr[level] is None:
                        continue
                    yy=y(rr[level])
                    if top<=yy<=bottom:
                        canvas.create_line(left,yy,x0,yy,fill=guide,dash=(3,5),tags=('rr_guide',level))
                        canvas.create_line(x0,yy,right,yy,fill=color,dash=(4,3))
                        canvas.create_text(x0,yy,anchor='sw',text=f'{level} {rr[level]:.6g}',fill=color)
                        if active is None and self.rr_draft is not None and level in ('entry','stop','target'):
                            handle_color={'entry':'#a9c8ff','stop':'#ff9a9a','target':'#7ee0b4'}[level]
                            handle_x=(candle_right+right)/2
                            canvas.create_oval(handle_x-12,yy-12,handle_x+12,yy+12,fill=handle_color,outline='#f3f6fa',width=2,tags=(f'rr_handle_{level}',))
                            canvas.create_text(handle_x,yy,text='↕',fill='#17212b',font=('TkDefaultFont',11,'bold'),tags=(f'rr_handle_{level}',))
                trade = active if active else pending_trade if rr_visible is not self.rr_draft else None
                canvas.create_text(left,top+3,anchor='nw',text=self._rr_summary(rr,trade),
                                   fill='#dce7f8',width=right-left,tags=('rr_summary',))
            note_boxes = []
            for t in self.session.trades:
                if not (offset <= t.entry_i < main_end or
                        t.exit_i is not None and offset <= t.exit_i < main_end):
                    continue
                entry_label='开多' if t.side=='long' else '开空'
                entry_color='#64b5f6' if t.side=='long' else '#ba68c8'
                direction='做多' if t.side=='long' else '做空'
                entry_ts=t.entry_ts or (self.bars[t.entry_i].ts if 0<=t.entry_i<main_end else None)
                entry_lines=[f'模拟交易 #{t.id} · {entry_label}',f'方向：{direction}']
                if entry_ts is not None:
                    entry_lines.append(f'开仓时间：{stamp(entry_ts)}')
                entry_lines.extend((f'入场价：{t.entry:.8g} · 数量：{t.qty:.6g}',
                    f'止损：{t.stop:.8g} · 目标：{t.target:.8g}' if t.target is not None else f'止损：{t.stop:.8g} · 目标：动态止盈',
                    f'初始风险：{t.original_risk*t.qty:.2f} U'))
                if t.tags:
                    reasons='、'.join(item.get('name',str(item)) if isinstance(item,dict) else str(item) for item in t.tags)
                    entry_lines.append(f'理由：{reasons}')
                if t.note:
                    entry_lines.append(f'备注：{t.note}')
                entry_detail_tag=f'trade_detail_{t.id}_entry'
                self._trade_marker_details[entry_detail_tag]='\n'.join(entry_lines)
                markers=[(t.entry_i,t.entry,entry_label,entry_color,entry_detail_tag)]
                if t.note and offset <= t.entry_i < main_end:
                    x = left+(t.entry_i-offset+.5)*slot
                    note_boxes.append((x, y(t.entry), t.note, entry_detail_tag))
                if t.exit_i is not None and t.exit is not None:
                    gross=(t.exit-t.entry)*(1 if t.side=='long' else -1)*t.qty
                    net_pnl=gross-t.fees
                    exit_color='#4dd0e1' if net_pnl>0 else '#ffb74d' if net_pnl<0 else '#b0bec5'
                    outcome='盈利' if net_pnl>0 else '亏损' if net_pnl<0 else '保本'
                    r_multiple=t.r_multiple()
                    exit_ts=t.exit_ts or (self.bars[t.exit_i].ts+HOUR if 0<=t.exit_i<main_end else None)
                    exit_condition=t.reason or '未记录'
                    if 'TP' in exit_condition and not t.params.get('dynamic_stop_enabled',False):
                        rr_value=float(t.params.get('rr',2))
                        fee_multiplier=float(t.params.get('fee_offset_multiplier',2.0))
                        exit_condition=f'固定盈亏比止盈：净目标 {rr_value:g}R（{fee_multiplier:g}倍手续费补偿）'
                    elif t.params.get('dynamic_stop_enabled',False) and exit_condition in ('移动止损','保本止损'):
                        exit_condition=f'移动止损：{exit_condition}触发'
                    exit_lines=[f'模拟交易 #{t.id} · 平仓 · {outcome}',f'方向：{direction}',
                        f'入场：{t.entry:.8g} → 平仓：{t.exit:.8g}',
                        f'净盈亏：{net_pnl:+.2f} U · {r_multiple:+.2f} R' if r_multiple is not None else f'净盈亏：{net_pnl:+.2f} U',
                        f'手续费：{t.fees:.4f} U',f'退出条件：{exit_condition}']
                    if exit_ts is not None:
                        exit_lines.append(f'平仓时间：{stamp(exit_ts)}')
                    if t.note:
                        exit_lines.append(f'备注：{t.note}')
                    exit_detail_tag=f'trade_detail_{t.id}_exit'
                    self._trade_marker_details[exit_detail_tag]='\n'.join(exit_lines)
                    markers.append((t.exit_i,t.exit,'平',exit_color,exit_detail_tag))
                for index,price,label,color,detail_tag in markers:
                    if index is not None and offset<=index<main_end and price is not None:
                        x=left+(index-offset+.5)*slot
                        point_y=y(price)
                        label_y=max(top+16,min(bottom-16,point_y-24))
                        marker_tags=('trade_marker',detail_tag)
                        canvas.create_line(x,point_y,x,label_y+12,fill=color,width=2,tags=marker_tags)
                        canvas.create_oval(x-3,point_y-3,x+3,point_y+3,fill=color,outline='',tags=marker_tags)
                        canvas.create_rectangle(x-13,label_y-13,x+13,label_y+13,fill='#152434',outline=color,width=2,tags=marker_tags)
                        canvas.create_text(x,label_y,text=label,fill=color,font=('Microsoft YaHei UI',13,'bold'),tags=marker_tags)
            for x, point_y, note, detail_tag in note_boxes:
                self._draw_trade_note(canvas, x, point_y, note, detail_tag, left, candle_right, top, bottom)
            canvas.tag_raise('trade_marker')
            if self.drawing == 'line' and self.draft:
                self._update_line_preview()

    def _draw_trade_note(self, canvas, x, point_y, note, detail_tag, left, right, top, bottom):
        preview = ' '.join(note.split())
        if not preview:
            return
        if len(preview) > 32:
            preview = preview[:32] + '…'
        tags = ('trade_note', detail_tag)
        label = canvas.create_text(x+8, point_y+8, anchor='nw', text=f'备注：{preview}',
                                   fill='#f2dba5', width=176, font=('Microsoft YaHei UI',9), tags=tags)
        x0, y0, x1, y1 = canvas.bbox(label)
        dx = max(left+4-x0, min(0, right-4-x1))
        dy = max(top+3-y0, min(0, bottom-3-y1))
        canvas.move(label, dx, dy)
        x0, y0, x1, y1 = canvas.bbox(label)
        background = canvas.create_rectangle(x0-4, y0-2, x1+4, y1+2, fill='#25242b', outline='#826f4f', tags=tags)
        canvas.tag_lower(background, label)

    def toggle_chart(self,timeframe):
        self.maximized_chart=None if self.maximized_chart==timeframe else timeframe
        for tf,canvas in self.chart_canvases.items():
            panel=canvas.master
            header=panel.winfo_children()[0]
            button=header.winfo_children()[1]
            if self.maximized_chart is not None and tf==self.maximized_chart:
                panel.grid(row=0,column=0,rowspan=2,columnspan=2,sticky='nsew',padx=2,pady=2)
            elif self.maximized_chart is None:
                row,col=self.chart_positions[tf]
                panel.grid(row=row,column=col,rowspan=1,columnspan=1,sticky='nsew',padx=2,pady=2)
            else:
                panel.grid_remove()
            button.configure(text='还原' if self.maximized_chart==tf else '最大化')
        self.win.after_idle(self.draw)

    def show_trades(self):
        if not self.session:
            return
        from .replay_training_stats_ui import ReplayStatisticsWindow
        return ReplayStatisticsWindow(self)

    def clear_history(self,parent=None):
        if not self.session or not self.session.events:
            messagebox.showinfo('没有历史记录','当前品种没有可清除的模拟交易记录。',parent=parent or self.win)
            return False
        if not messagebox.askyesno('清除模拟交易历史',
            f'将清除当前品种的 {len(self.session.events)} 条交易操作记录，包括已平仓、持仓和待成交记录。\n'
            '清除前会另存备份；回放位置、参数和理由库会保留。继续吗？',parent=parent or self.win):
            return False
        try:
            backup=self.path.with_name(self.path.stem+'_history_backup_'+datetime.now().strftime('%Y%m%d_%H%M%S_%f')+'.json')
            save_state(backup,{**self.session.state(),'symbol':self.loaded_symbol,'lines':self.lines})
            self.session.events=[]
            self.session._rebuild()
            self.persist()
            self.update_view()
            if parent is not None and parent.winfo_exists():
                parent.destroy()
            self.status.set(f'当前品种模拟历史已清除；备份文件：{backup.name}')
            return True
        except Exception as exc:
            self._warn('清除历史失败',exc)
            return False

    def _line_point(self,event):
        g = self.geometry.get('1H')
        if not g or not (g['left'] <= event.x <= g['candle_right'] and g['top'] <= event.y <= g['bottom']):
            return None
        position = (event.x-g['left'])/g['slot']
        index = min(int(position),len(g['data'])-1)
        price = g['hi']-(event.y-g['top'])*(g['hi']-g['lo'])/(g['bottom']-g['top'])
        return g['data'][index].ts,price,position-index-.5

    def _click_draw_line(self,event):
        point = self._line_point(event)
        if point is None:
            return
        if not self.draft:
            self.pause()
            self.draft = [point]
            self._hide_trade_tooltip(event)
            self._update_line_preview()
            self.status.set('移动鼠标预览线段，点击第二点完成，Esc 取消。')
            return
        if point == self.draft[0]:
            return
        line = {'points':[self.draft[0],point],'created_i':self.session.cursor}
        self.lines.append(line)
        self.draft = []
        self._clear_line_preview()
        self._draw_saved_line(line,len(self.lines)-1)
        self.canvas.tag_raise('trade_marker')
        self.status.set('画线完成，可继续画线，Esc 退出。')
        if self._line_save_job is None:
            self._line_save_job = self.win.after_idle(self._save_drawn_lines)

    def _clear_line_preview(self):
        self._line_cursor = None
        self.canvas.delete('line_preview','line_anchor')

    def _update_line_preview(self):
        g = self.geometry['1H']
        start = self._line_xy(self.draft[0],g)
        x,y = start
        if g['left'] <= x <= g['candle_right'] and g['top'] <= y <= g['bottom']:
            if self.canvas.find_withtag('line_anchor'):
                self.canvas.coords('line_anchor',x-3,y-3,x+3,y+3)
            else:
                self.canvas.create_oval(x-3,y-3,x+3,y+3,fill='#f5d06f',outline='',tags=('line_anchor',))
        else:
            self.canvas.delete('line_anchor')
        if self._line_cursor is not None:
            coords = self._clip_line(start,self._line_xy(self._line_cursor,g),g)
            if coords:
                if self.canvas.find_withtag('line_preview'):
                    self.canvas.coords('line_preview',*coords)
                else:
                    self.canvas.create_line(*coords,fill='#f5d06f',width=2,dash=(4,3),tags=('line_preview',))
                return
        self.canvas.delete('line_preview')

    def _draw_saved_line(self,line,index):
        g = self.geometry['1H']
        a,b = line['points']
        coords = self._clip_line(self._line_xy(a,g),self._line_xy(b,g),g)
        if coords:
            selected = index == self.selected_line
            self.canvas.create_line(*coords,fill='#ffd166' if selected else '#a1c5ff',
                                    width=3 if selected else 2,tags=('saved_line',f'saved_line_{index}'))

    def _line_hit_test(self,x,y):
        closest = None
        min_distance = 7.0
        g = self.geometry.get('1H')
        if not g:
            return None
        for index,line in enumerate(self.lines):
            if line['created_i'] > self.session.cursor:
                continue
            a,b = line['points']
            coords = self._clip_line(self._line_xy(a,g),self._line_xy(b,g),g)
            if coords is None:
                continue
            x1,y1,x2,y2 = coords
            dx,dy = x2-x1,y2-y1
            length_squared = dx*dx+dy*dy
            fraction = 0 if not length_squared else max(0,min(1,((x-x1)*dx+(y-y1)*dy)/length_squared))
            distance = ((x-(x1+fraction*dx))**2+(y-(y1+fraction*dy))**2)**.5
            if distance < min_distance:
                closest,min_distance = index,distance
        return closest

    def _delete_selected_line(self):
        index = self.selected_line
        if index is None or index >= len(self.lines):
            return
        line = self.lines.pop(index)
        self.selected_line = None
        try:
            self.persist()
        except Exception as exc:
            self.lines.insert(index,line)
            self._warn('删除线条失败',exc)
            self.draw()
            return 'break'
        self.draw()
        self.status.set('线条已删除。')
        return 'break'

    def clear_all_lines(self):
        if not self.lines:
            self.status.set('当前品种没有已保存的划线。')
            return False
        if not messagebox.askyesno('清除全部划线',
                                   f'删除当前品种的 {len(self.lines)} 条划线？', parent=self.win):
            return False
        previous_lines = self.lines
        self.lines = []
        self.selected_line = None
        try:
            self.persist()
        except Exception as exc:
            self.lines = previous_lines
            self._warn('清除划线失败',exc)
            self.draw()
            return False
        self.draw()
        self.status.set('当前品种的全部划线已清除。')
        return True

    def _line_xy(self,point,g):
        timestamp,price,*offsets = point
        # Old saves have only timestamp and price, anchored at the candle center.
        index = bisect_left(self.bars,timestamp,key=lambda bar:bar.ts)
        position = index-g['offset']+.5+(offsets[0] if offsets else 0)
        x = g['left']+position*g['slot']
        y = g['bottom']-(price-g['lo'])*(g['bottom']-g['top'])/(g['hi']-g['lo'])
        return x,y

    @staticmethod
    def _clip_line(a,b,g):
        x,y = a
        dx,dy = b[0]-x,b[1]-y
        start,end = 0.0,1.0
        # Find the visible portion along the original segment without moving its anchors.
        for origin,delta,low,high in ((x,dx,g['left'],g['candle_right']),(y,dy,g['top'],g['bottom'])):
            if delta == 0:
                if not low <= origin <= high:
                    return None
                continue
            enter,leave = sorted(((low-origin)/delta,(high-origin)/delta))
            start,end = max(start,enter),min(end,leave)
            if start > end:
                return None
        return x+start*dx,y+start*dy,x+end*dx,y+end*dy

    def close_window(self):
        self.pause()
        if self._render_job:
            self.win.after_cancel(self._render_job)
        try:
            self.persist()
        except Exception as exc:
            self._warn('训练进度保存失败，窗口保持打开',exc)
            return
        for sequence in ('<KeyPress>','<KeyPress-space>','<KeyRelease-space>','<KeyPress-Return>',
                         '<KeyRelease-Return>','<KeyPress-KP_Enter>','<KeyRelease-KP_Enter>','<FocusOut>'):
            self.win.unbind_class(self._space_tag,sequence)
        self.win.destroy()


def main():
    root_path = Path(os.environ.get('QQOKX_DATA_DIR',Path(__file__).resolve().parent.parent.parent/'qqokx_data'))
    root = tk.Tk()
    root.withdraw()
    window = ReplayTrainingWindow(root,root_path)
    window.win.bind('<Destroy>',lambda event:root.destroy() if event.widget == window.win else None)
    root.mainloop()


if __name__ == '__main__':
    main()
