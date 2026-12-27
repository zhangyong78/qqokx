"""Tk interaction checks use isolated training state and synthetic candles."""
import tempfile
import tkinter as tk
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from okx_quant.replay_training import Bar, CHINA, HOUR, ReplaySession
from okx_quant.replay_training_ui import REPLAY_SYMBOLS, ReplayTrainingWindow, _available_replay_symbols
from okx_quant.replay_training_dialogs import DEFAULT_SETTINGS


class ReplayWindowTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        try:
            self.root = tk.Tk()
        except tk.TclError as exc:
            self.temp.cleanup()
            self.skipTest(f"Tk runtime unavailable in this Python installation: {exc}")
        self.root.geometry('1440x1000+40+40')
        self.w = ReplayTrainingWindow(self.root,Path(self.temp.name))
        self.w.bars = [Bar(1_700_002_800_000+i*HOUR,100,102,98,100,10) for i in range(400)]
        self.w.session = ReplaySession(self.w.bars)
        self.w.session.advance(300)
        self.w.loaded_symbol = 'TEST'
        self.w.path = Path(self.temp.name)/'session.json'
        self.w.selected = [self.w.library[0]['id']]
        self.root.update_idletasks()
        self.w.update_view()

    def tearDown(self):
        self.w.close_window()
        self.root.destroy()
        self.temp.cleanup()

    def test_reason_popup_focus_moves_to_controls_and_detail(self):
        self.w.selected=[]
        self.w.reasons()
        self.root.update()
        popup=self.w._reason_popup
        def walk(widget):
            for child in widget.winfo_children():
                yield child
                yield from walk(child)
        widgets=list(walk(popup))
        check=next(w for w in widgets if w.winfo_class()=='TCheckbutton')
        detail=next(w for w in widgets if w.winfo_class()=='TButton' and w.cget('text')=='详细…')
        check.focus_force()
        self.root.update()
        self.assertTrue(popup.winfo_exists())
        check.invoke()
        self.assertEqual(len(self.w.selected),1)
        self.assertIn('已选1',self.w.reason_text.get())
        with patch('okx_quant.replay_training_ui.manage_reasons',return_value=None) as manage:
            detail.focus_force()
            self.root.update()
            self.assertTrue(popup.winfo_exists())
            detail.invoke()
            manage.assert_called_once()
        self.assertIsNone(self.w._reason_popup)
        self.assertTrue(self.w.preferences_path.exists())

    def test_startup_loads_btc_and_resumes_its_saved_training(self):
        from okx_quant.replay_training import save_state
        with tempfile.TemporaryDirectory() as td:
            data_root=Path(td)
            session=ReplaySession(self.w.bars)
            session.advance(250)
            session.open('long',95,risk_cash=100)
            lines=[{'points':[[self.w.bars[249].ts,99],[self.w.bars[250].ts,101]],'created_i':250}]
            save_state(data_root/'state'/'replay_training_BTC-USDT-SWAP.json',
                       {**session.state(),'symbol':'BTC-USDT-SWAP','lines':lines})
            with patch('okx_quant.replay_training_ui.load_symbols',return_value=['ETH-USDT-SWAP','BTC-USDT-SWAP']), \
                 patch('okx_quant.replay_training_ui.load_bars',return_value=self.w.bars) as load:
                window=ReplayTrainingWindow(self.root,data_root)
                try:
                    self.root.update_idletasks()
                    load.assert_called_once_with(window.db,'BTC-USDT-SWAP')
                    self.assertEqual(window.loaded_symbol,'BTC-USDT-SWAP')
                    self.assertEqual(window.session.cursor,250)
                    self.assertIsNotNone(window.session.open_trade)
                    self.assertEqual(window.lines,lines)
                finally:
                    window.close_window()

    def test_four_distinct_panels_and_visible_controls(self):
        self.assertEqual(set(self.w.geometry),{'1H','4H','1D','1W'})
        canvases = self.w.chart_canvases
        def position(canvas):
            return canvas.master.grid_info()['row'],canvas.master.grid_info()['column']
        self.assertEqual(position(canvases['1W']),(0,0))
        self.assertEqual(position(canvases['1D']),(0,1))
        self.assertEqual(position(canvases['4H']),(1,0))
        self.assertEqual(position(canvases['1H']),(1,1))
        self.assertGreater(sum(len(c.find_all()) for c in canvases.values()),100)
        self.assertEqual(len(self.w.geometry['4H']['data']),60)
        def walk(widget):
            for child in widget.winfo_children():
                yield child
                yield from walk(child)
        for widget in walk(self.w.win):
            if widget.winfo_class() == 'TButton':
                self.assertLessEqual(widget.winfo_rootx()+widget.winfo_width(),self.w.win.winfo_rootx()+self.w.win.winfo_width())
        labels=[widget.cget('text') for widget in walk(self.w.controls)
                if widget.winfo_class()=='TButton']
        self.assertNotIn('读价',labels)
        self.assertIn('画线',labels)

    def test_line_preview_updates_canvas_object_and_maps_history_gaps(self):
        for bar in self.w.bars[270:]:
            bar.ts += 3*HOUR
        self.w.draw()
        self.w.set_drawing('line')
        canvas = self.w.canvas
        g = self.w.geometry['1H']
        left,slot = g['left'],g['slot']
        def pointer(position,y):
            return SimpleNamespace(widget=canvas,x=left+position*slot,y=y)

        a, b = pointer(28.75,100), pointer(29.25,150)
        with patch.object(self.w,'draw') as redraw, patch.object(self.w,'persist', wraps=self.w.persist) as persist:
            self.w.click_chart(a)
            self.assertTrue(canvas.find_withtag('line_anchor'))
            self.w.hover(pointer(29.1,125))
            preview, = canvas.find_withtag('line_preview')
            self.w.hover(b)
            self.assertEqual(canvas.find_withtag('line_preview'),(preview,))
            for actual,expected in zip(canvas.coords(preview),(a.x,a.y,b.x,b.y)):
                self.assertAlmostEqual(actual,expected)
            self.w.click_chart(b)
            saved, = canvas.find_withtag('saved_line')
            self.assertEqual(self.w.lines[0]['points'][0][0], self.w.bars[269].ts)
            self.assertEqual(self.w.lines[0]['points'][1][0], self.w.bars[270].ts)
            self.assertFalse(canvas.find_withtag('line_anchor'))
            for actual,expected in zip(canvas.coords(saved),(a.x,a.y,b.x,b.y)):
                self.assertAlmostEqual(actual,expected)
            redraw.assert_not_called()
            persist.assert_not_called()
            self.root.update_idletasks()
            persist.assert_called_once()

    def test_legacy_line_clips_at_view_edge_and_stays_hidden_before_creation(self):
        self.w.lines = [{'points':[[self.w.bars[230].ts,99],[self.w.bars[265].ts,101]],'created_i':280}]
        self.w.draw()
        g = self.w.geometry['1H']
        coords = self.w.canvas.coords('saved_line')
        self.assertAlmostEqual(coords[0],g['left'])
        self.assertAlmostEqual(coords[2],g['left']+(265-g['offset']+.5)*g['slot'])
        self.assertNotAlmostEqual(coords[1],self.w._line_xy(self.w.lines[0]['points'][0],g)[1])
        self.w.move(-21)
        self.w.draw()
        self.assertFalse(self.w.canvas.find_withtag('saved_line'))

    def test_clicking_saved_line_selects_it_and_delete_key_removes_it(self):
        self.w.lines = [{'points':[[self.w.bars[280].ts,100],[self.w.bars[290].ts,102]],
                         'created_i':self.w.session.cursor}]
        self.w.draw()
        x1,y1,x2,y2 = self.w.canvas.coords('saved_line')
        event = SimpleNamespace(widget=self.w.canvas,x=(x1+x2)/2,y=(y1+y2)/2,keysym='Delete')
        self.w.click_chart(event)
        self.assertEqual(self.w.selected_line,0)
        self.assertIn('按 Delete 删除',self.w.status.get())
        self.w.on_key(event)
        self.assertFalse(self.w.lines)
        self.assertFalse(self.w.canvas.find_withtag('saved_line'))
        self.assertIsNone(self.w.selected_line)

    def test_clear_all_lines_menu_removes_and_persists_only_line_data(self):
        import json

        self.w.lines = [
            {'points':[[self.w.bars[280].ts,100],[self.w.bars[290].ts,102]],'created_i':290},
            {'points':[[self.w.bars[281].ts,99],[self.w.bars[291].ts,103]],'created_i':291},
        ]
        self.w.selected_line = 1
        self.w.draw()
        menu_button = next(child for child in self.w.controls.winfo_children()
                           if child.winfo_class() == 'TMenubutton' and child.cget('text') == '▾')
        menu = menu_button.nametowidget(menu_button.cget('menu'))
        self.assertEqual(menu.entrycget(0,'label'),'清除全部划线')
        with patch('okx_quant.replay_training_ui.messagebox.askyesno',return_value=False):
            self.assertFalse(self.w.clear_all_lines())
        self.assertEqual(len(self.w.lines),2)
        with patch('okx_quant.replay_training_ui.messagebox.askyesno',return_value=True):
            self.assertTrue(self.w.clear_all_lines())
        saved = json.loads(self.w.path.read_text(encoding='utf-8'))
        self.assertEqual(saved['lines'],[])
        self.assertEqual(saved['events'],self.w.session.events)
        self.assertIsNone(self.w.selected_line)
        self.assertFalse(self.w.canvas.find_withtag('saved_line'))

    def test_switching_symbol_flushes_finished_line_and_discards_unfinished_draft(self):
        import json

        previous_path = self.w.path
        self.w.set_drawing('line')
        g = self.w.geometry['1H']
        a = SimpleNamespace(widget=self.w.canvas,x=g['left']+g['slot']*.25,y=100)
        b = SimpleNamespace(widget=self.w.canvas,x=g['left']+g['slot']*.75,y=150)
        self.w.click_chart(a)
        self.w.click_chart(b)
        self.w.click_chart(a)
        self.assertIsNotNone(self.w._line_save_job)
        self.w.symbol.set('ETH-USDT-SWAP')
        with patch('okx_quant.replay_training_ui.load_bars', return_value=self.w.bars):
            self.w.load()
        lines = json.loads(previous_path.read_text(encoding='utf-8'))['lines']
        self.assertEqual(len(lines),1)
        p1,p2 = lines[0]['points']
        self.assertEqual(p1[0],p2[0])
        self.assertAlmostEqual(p1[2],-.25)
        self.assertAlmostEqual(p2[2],.25)
        self.assertFalse(self.w.lines)
        self.assertFalse(self.w.draft)
        self.assertFalse(self.w.canvas.find_withtag('line_anchor'))
        self.assertIsNone(self.w._line_save_job)

    def test_keyboard_progress_and_input_focus_guard(self):
        cursor = self.w.session.cursor
        self.w.on_key(SimpleNamespace(widget=self.w.canvas,keysym='1'))
        self.assertEqual(self.w.session.cursor,cursor+1)
        self.w.on_key(SimpleNamespace(widget=self.w.canvas,keysym='Left'))
        self.assertEqual(self.w.session.cursor,cursor)
        self.w.on_key(SimpleNamespace(widget=self.w.start_index,keysym='1'))
        self.assertEqual(self.w.session.cursor,cursor)

    def test_arrow_shortcuts_work_with_button_focus_but_not_in_date_entry(self):
        back=next(widget for widget in self.w.controls.winfo_children()
                  if widget.winfo_class()=='TButton' and widget.cget('text')=='← 回退')
        back.focus_force()
        self.root.update()
        cursor=self.w.session.cursor
        back.event_generate('<KeyPress-Right>')
        self.root.update()
        self.assertEqual(self.w.session.cursor,cursor+1)
        self.w.start_index.focus_force()
        self.root.update()
        cursor=self.w.session.cursor
        self.w.start_index.event_generate('<KeyPress-Left>')
        self.root.update()
        self.assertEqual(self.w.session.cursor,cursor)

    def test_space_preempts_focused_rr_button_and_entry_class_bindings(self):
        def descendants(widget):
            for child in widget.winfo_children():
                yield child
                yield from descendants(child)
        buttons=[w for w in descendants(self.w.action_panel) if w.winfo_class()=='TButton']
        rr_button=next(w for w in buttons if w.cget('text')=='RR多')
        confirm=next(w for w in buttons if '确认RR' in w.cget('text'))
        self.root.update()
        for widget in (rr_button,confirm,self.w.note,self.w.start_index,self.w.canvas):
            self.assertEqual(widget.bindtags()[0],self.w._space_tag)
            widget.focus_force()
            self.root.update()
            with patch.object(self.w,'play') as play:
                widget.event_generate('<KeyPress-space>')
                widget.event_generate('<KeyPress-space>')
                widget.event_generate('<KeyRelease-space>')
                self.root.update()
                self.assertEqual(play.call_count,1)
            self.assertIsNone(self.w.rr_draft)
            self.assertEqual(self.w.session.events,[])

    def test_enter_confirms_rr_once_when_selector_button_has_focus(self):
        self.w.set_drawing('rr_long')
        rr_button=next(w for w in self.w.controls.winfo_children()
                       if w.winfo_class()=='TButton' and w.cget('text')=='RR多')
        rr_button.focus_force()
        self.root.update()
        rr_button.event_generate('<KeyPress-Return>')
        rr_button.event_generate('<KeyPress-Return>')
        self.root.update()
        self.assertIsNone(self.w.rr_draft)
        self.assertEqual(len(self.w.session.trades),1)
        self.assertIsNotNone(self.w.session.open_trade)
        rr_button.event_generate('<KeyRelease-Return>')
        self.root.update()

    def test_enter_in_note_field_does_not_confirm_rr(self):
        self.w.set_drawing('rr_long')
        self.w.note.focus_force()
        self.root.update()
        self.w.note.event_generate('<KeyPress-Return>')
        self.w.note.event_generate('<KeyRelease-Return>')
        self.root.update()
        self.assertIsNotNone(self.w.rr_draft)
        self.assertEqual(self.w.session.trades,[])

    def test_rr_confirm_space_play_pause_keeps_single_trade_and_single_redraw(self):
        self.w.set_drawing('rr_long')
        with patch.object(self.w,'draw',wraps=self.w.draw) as draw:
            self.w.confirm_rr()
            self.assertEqual(draw.call_count,1)
        self.assertEqual(len(self.w.session.trades),1)
        self.assertIsNotNone(self.w.session.open_trade)
        press=SimpleNamespace(widget=self.w.note,keysym='space')
        self.w.on_key(press)
        self.assertTrue(self.w.playing)
        self.w._space_release(press)
        self.w.on_key(press)
        self.assertFalse(self.w.playing)
        self.assertIsNone(self.w._job)
        self.w._space_release(press)
        self.assertEqual(len(self.w.session.trades),1)
        self.assertIsNotNone(self.w.session.open_trade)
        self.w.move(1)
        self.root.update()
        self.assertIsNotNone(self.w.session.open_trade)
        labels=[item for item in self.w.canvas.find_withtag('trade_marker') if self.w.canvas.type(item)=='text']
        self.assertTrue(labels)
        self.assertIn('bold',self.w.canvas.itemcget(labels[0],'font'))

    def test_trade_marker_colors_show_direction_and_realized_profit(self):
        from okx_quant.replay_training import ReplayTrade
        self.w.session.trades=[
            ReplayTrade('long',290,100,95,110,5,qty=1,exit_i=291,exit=110,
                        status='closed',fees=1,id=1,reason='TP',
                        params={'rr':2,'fee_offset_multiplier':2,'dynamic_stop_enabled':False}),
            ReplayTrade('short',292,100,105,90,5,qty=1,exit_i=293,exit=110,
                        status='closed',fees=1,id=2,reason='止损触发'),
            ReplayTrade('long',294,100,95,110,5,qty=1,status='open',id=3),
            ReplayTrade('short',295,100,105,90,5,qty=1,status='open',id=4),
        ]
        self.w.draw()
        labels={self.w.canvas.itemcget(item,'text'):self.w.canvas.itemcget(item,'fill')
                for item in self.w.canvas.find_withtag('trade_marker') if self.w.canvas.type(item)=='text'}
        self.assertEqual(labels['开多'],'#64b5f6')
        self.assertEqual(labels['开空'],'#ba68c8')
        close_items=[item for item in self.w.canvas.find_withtag('trade_marker')
                     if self.w.canvas.type(item)=='text' and self.w.canvas.itemcget(item,'text')=='平']
        self.assertEqual(len(close_items),2)
        self.assertEqual({self.w.canvas.itemcget(item,'fill') for item in close_items},
                         {'#4dd0e1','#ffb74d'})
        self.assertIn('净盈亏：+9.00 U',self.w._trade_marker_details['trade_detail_1_exit'])
        self.assertIn('退出条件：固定盈亏比止盈：净目标 2R（2倍手续费补偿）',
                      self.w._trade_marker_details['trade_detail_1_exit'])
        self.assertIn('退出条件：止损触发',self.w._trade_marker_details['trade_detail_2_exit'])
        text_id=close_items[1]
        x,y=self.w.canvas.coords(text_id)
        status_before=self.w.status.get()
        self.w.hover(SimpleNamespace(widget=self.w.canvas,x=int(x),y=int(y)))
        tooltip=self.w.canvas.find_withtag('trade_hover_tip')
        self.assertTrue(tooltip)
        self.assertEqual(self.w.status.get(),status_before)
        self.w.hover(SimpleNamespace(widget=self.w.canvas,x=int(x),y=int(y)))
        self.assertEqual(self.w.canvas.find_withtag('trade_hover_tip'),tooltip)
        self.w._hide_trade_tooltip(SimpleNamespace(widget=self.w.canvas))
        self.assertFalse(self.w.canvas.find_withtag('trade_hover_tip'))

    def test_actions_are_below_charts_and_legend_follows_visible_chart(self):
        self.assertEqual(self.w.action_panel.pack_info()['side'],'bottom')
        self.assertEqual(self.w.chart_area.pack_info()['expand'],1)
        week=self.w.chart_canvases['1W']
        self.assertEqual(len(week.find_withtag('ema_legend')),8)
        labels={week.itemcget(item,'text'):week.itemcget(item,'fill')
                for item in week.find_withtag('ema_legend') if week.type(item)=='text'}
        self.assertEqual(labels['EMA21'],'#f0717d')
        self.assertEqual(labels['EMA55'],'#36c49a')
        for timeframe in ('1D','4H','1H'):
            self.assertFalse(self.w.chart_canvases[timeframe].find_withtag('ema_legend'))
        self.w.settings['ema55_color']='#abcdef'
        self.w.draw()
        legend=week.find_withtag('ema_legend')
        labels={week.itemcget(item,'text'):week.itemcget(item,'fill')
                for item in legend if week.type(item)=='text'}
        self.assertEqual(labels['EMA55'],'#abcdef')
        self.w.toggle_chart('1H')
        self.root.update_idletasks()
        self.w.draw()
        self.assertTrue(self.w.canvas.find_withtag('ema_legend'))
        self.assertFalse(week.find_withtag('ema_legend'))
        self.w.toggle_chart('1H')
        self.root.update_idletasks()

    def test_pending_ui_trade_and_restore(self):
        self.w.settings['entry_mode'] = 'next_open'
        self.w.settings['offset'] = 1
        self.w.open('long')
        self.assertIsNotNone(self.w.session.pending_trade)
        self.w.move(1)
        self.assertIsNotNone(self.w.session.open_trade)
        self.w.close()
        self.assertEqual(self.w.session.stats()['count'],1)
        self.w.move(-1)
        self.assertEqual(self.w.session.stats()['count'],0)
        self.w.move(1)
        self.assertEqual(self.w.session.stats()['count'],1)

    def test_mouse_rr_plan_and_confirm(self):
        self.w.set_drawing('rr_long')
        plan=self.w.rr_draft
        original_stop=plan['stop']
        original_entry=plan['entry']
        self.assertIsNotNone(self.w.rr_draft)
        self.assertEqual(plan['entry'],self.w.bars[self.w.session.cursor].close)
        self.assertAlmostEqual(plan['stop'],min(b.low for b in self.w.bars[self.w.session.cursor-2:self.w.session.cursor+1])-.5*plan['atr'])
        g=self.w.geometry['1H']
        x=(g['candle_right']+g['right'])/2
        entry_y=g['bottom']-(plan['entry']-g['lo'])/(g['hi']-g['lo'])*(g['bottom']-g['top'])
        self.w.click_chart(SimpleNamespace(widget=self.w.canvas,x=x,y=entry_y))
        self.assertEqual(self.w._drag_rr_key,'entry')
        self.w.drag_rr(SimpleNamespace(widget=self.w.canvas,x=x,y=entry_y-10))
        moved_entry=self.w.rr_draft['entry']
        self.w.drag_rr(SimpleNamespace(widget=self.w.canvas,x=x,y=entry_y-10))
        self.assertEqual(self.w.rr_draft['entry'],moved_entry)
        self.w.end_drag_rr(SimpleNamespace(widget=self.w.canvas))
        self.assertNotEqual(self.w.rr_draft['entry'],original_entry)
        stop_y=g['bottom']-(plan['stop']-g['lo'])/(g['hi']-g['lo'])*(g['bottom']-g['top'])
        self.w.click_chart(SimpleNamespace(widget=self.w.canvas,x=x,y=stop_y))
        self.assertEqual(self.w._drag_rr_key,'stop')
        new_stop_y=stop_y+10
        self.w.drag_rr(SimpleNamespace(widget=self.w.canvas,x=x,y=new_stop_y))
        self.w.end_drag_rr(SimpleNamespace(widget=self.w.canvas))
        self.assertNotEqual(self.w.rr_draft['stop'],original_stop)
        selected_entry=self.w.rr_draft['entry']
        self.w.confirm_rr()
        trade=self.w.session.open_trade or self.w.session.pending_trade
        self.assertEqual(trade.source,'mouse')
        self.assertEqual(trade.params['entry_mode'],'limit')
        self.assertAlmostEqual(trade.params['limit_entry'],selected_entry)
        self.assertEqual(trade.status,'open')
        self.assertIn('入场',self.w.position_text.get())
        self.assertGreater(self.w.geometry['1H']['lo'],0)

    def test_manual_ema_periods_update_legend_and_chart_lines(self):
        self.w.settings['ema21_period']=9
        self.w.settings['ema55_period']=20
        self.w.draw()
        week=self.w.chart_canvases['1W']
        labels=[week.itemcget(item,'text') for item in week.find_withtag('ema_legend') if week.type(item)=='text']
        self.assertIn('EMA9',labels)
        self.assertIn('EMA20',labels)
        self.assertTrue(self.w.canvas.find_withtag('ema_line_21'))
        self.assertTrue(self.w.canvas.find_withtag('ema_line_55'))

    def test_ema_scan_menu_and_hotkeys_follow_configured_periods(self):
        self.w.settings.update(ema21_period=9,ema55_period=20,ema114_period=34,ema233_period=89)
        self.w._refresh_scan_menu()
        labels=[self.w.scan_menu.entrycget(i,'label') for i in range(4)]
        self.assertEqual(labels,[
            '触及 EMA9（快捷键2）','触及 EMA20（快捷键3）',
            '触及 EMA34（快捷键4）','触及 EMA89（快捷键5）',
        ])
        self.assertIn('10 ms',[self.w.scan_menu.entrycget(i,'label')
                               for i in range(self.w.scan_menu.index('end')+1)
                               if self.w.scan_menu.type(i)!='separator'])
        for key,period in (('2',9),('3',20),('4',34),('5',89)):
            with self.subTest(key=key),patch.object(self.w,'scan') as scan:
                self.w.on_key(SimpleNamespace(widget=self.w.canvas,keysym=key))
                scan.assert_called_once_with('ema',period)

    def test_ema_scan_calculates_custom_period_series(self):
        self.w.settings['ema21_period']=7
        with patch.object(self.w,'_display_ema_1h',wraps=self.w._display_ema_1h) as display_ema:
            self.w.scan('ema',7)
            self.root.update()
        display_ema.assert_called_with(7)
        self.assertEqual(len(self.w._custom_ema_cache[7]),len(self.w.bars))

    def test_rewind_clears_future_rr_plan(self):
        self.w.rr_draft = {'i':self.w.session.cursor,'side':'long','stop':90}
        self.w.move(-1)
        self.assertIsNone(self.w.rr_draft)

    def test_each_timeframe_can_maximize_and_restore(self):
        for timeframe in ('1W','1D','4H','1H'):
            self.w.toggle_chart(timeframe)
            self.root.update_idletasks()
            self.assertEqual(self.w.maximized_chart,timeframe)
            self.assertEqual(self.w.chart_canvases[timeframe].master.winfo_manager(),'grid')
            selected_grid=self.w.chart_canvases[timeframe].master.grid_info()
            self.assertEqual((selected_grid['row'],selected_grid['column'],selected_grid['rowspan'],selected_grid['columnspan']),
                             (0,0,2,2))
            for other,canvas in self.w.chart_canvases.items():
                if other!=timeframe:
                    self.assertEqual(canvas.master.winfo_manager(),'')
            self.w.toggle_chart(timeframe)
            self.root.update_idletasks()
            self.assertIsNone(self.w.maximized_chart)
            self.assertTrue(all(c.master.winfo_manager()=='grid' for c in self.w.chart_canvases.values()))
            for other,canvas in self.w.chart_canvases.items():
                row,col=self.w.chart_positions[other]
                grid=canvas.master.grid_info()
                self.assertEqual((grid['row'],grid['column'],grid['rowspan'],grid['columnspan']),
                                 (row,col,1,1))

    def test_date_only_start_field_seeks_to_first_bar_of_date_and_axis_shows_year(self):
        expected = next(i for i,b in enumerate(self.w.bars) if datetime.fromtimestamp(b.ts/1000).strftime('%Y-%m-%d') == '2023-11-15')
        self.w.start_index.delete(0,'end')
        self.w.start_index.insert(0,'2023-11-15')
        self.w.seek()
        self.assertEqual(self.w.session.cursor,expected)
        labels=[self.w.canvas.itemcget(item,'text') for item in self.w.canvas.find_withtag('all') if self.w.canvas.type(item)=='text']
        self.assertTrue(any('2023-' in label for label in labels))

    def test_random_date_selects_a_date_from_loaded_local_bars(self):
        selected=self.w.bars[123]
        selected_date=datetime.fromtimestamp(selected.ts/1000,CHINA).strftime('%Y-%m-%d')
        first_on_date=next(i for i,b in enumerate(self.w.bars)
                           if datetime.fromtimestamp(b.ts/1000,CHINA).strftime('%Y-%m-%d')==selected_date)
        with patch('okx_quant.replay_training_ui.random.choice',return_value=selected):
            self.w.random_start_date()
        self.assertEqual(self.w.start_index.get(),selected_date)
        self.assertEqual(self.w.session.cursor,first_on_date)

    def test_action_controls_fit_a_single_row(self):
        self.w.win.geometry('1050x760+50+50')
        self.w.reason_text.set('理由（已选20）')
        self.root.update_idletasks()
        controls = self.w.controls.pack_slaves()
        self.assertTrue(all(child.winfo_ismapped() for child in controls))
        self.assertGreaterEqual(self.w.controls.winfo_width(), self.w.controls.winfo_reqwidth())
        self.assertIs(controls[0], self.w.combo)
        confirm, play, speed, step, back, forward = controls[-6:]
        self.assertEqual(confirm.cget('text'), '确认RR开仓')
        self.assertIn('播放/暂停', play.cget('text'))
        self.assertIs(speed, self.w.speed_button)
        self.assertIs(step, self.w.step_button)
        self.assertEqual(self.w.step_text.get(), '步长1')
        self.assertIn('回退', back.cget('text'))
        self.assertIn('前进', forward.cget('text'))

    def test_navigation_step_menu_changes_arrow_distance_and_persists(self):
        self.w.set_step_size(4)
        self.assertEqual(self.w.step_text.get(), '步长4')
        with patch.object(self.w, 'move') as move:
            self.w.move_by_step(-1)
            move.assert_called_once_with(-4)
        self.w.set_step_size(24)
        with patch.object(self.w, 'move') as move:
            self.w.move_by_step(1)
            move.assert_called_once_with(24)
        reopened = ReplayTrainingWindow(self.root, Path(self.temp.name))
        try:
            self.assertEqual(reopened.settings['step_bars'], 24)
            self.assertEqual(reopened.step_size_var.get(), 24)
        finally:
            reopened.close_window()

    def test_chart_time_toggle_hides_only_axis_timestamps(self):
        canvas = self.w.canvas
        date_labels = lambda: [canvas.itemcget(item, 'text') for item in canvas.find_all()
                               if canvas.type(item) == 'text'
                               and canvas.itemcget(item, 'text')[:4].isdigit()
                               and '-' in canvas.itemcget(item, 'text')]
        self.assertTrue(date_labels())
        self.w.show_time_var.set(False)
        self.w.toggle_chart_time()
        self.assertEqual(date_labels(), [])
        self.assertFalse(self.w.settings['show_chart_time'])
        self.w.show_time_var.set(True)
        self.w.toggle_chart_time()
        self.assertTrue(date_labels())
        self.assertTrue(self.w.settings['show_chart_time'])

    def test_playback_speed_menu_saves_and_restores_selection(self):
        menu = self.w.speed_menu
        labels=[menu.entrycget(i,'label') for i in range(menu.index('end')+1)
                if menu.type(i)=='radiobutton']
        self.assertIn('10 ms',labels)
        self.assertIn('50 ms',labels)
        choice = next(i for i in range(menu.index('end') + 1)
                      if menu.type(i)=='radiobutton' and int(menu.entrycget(i, 'value')) == 500)
        menu.invoke(choice)
        self.assertEqual(self.w.settings['speed_ms'], 500)
        reopened = ReplayTrainingWindow(self.root, Path(self.temp.name))
        try:
            self.assertEqual(reopened.settings['speed_ms'], 500)
            self.assertEqual(reopened.speed_var.get(), 500)
        finally:
            reopened.close_window()

    def test_symbol_selection_reloads_and_scan_is_grouped_with_playback_speed(self):
        from unittest.mock import patch
        with patch.object(self.w,'load') as load:
            self.w._on_symbol_selected()
            load.assert_called_once_with()
        children=self.w.controls.pack_slaves()
        self.assertNotIn('扫描', [child.cget('text') for child in children if 'text' in child.keys()])
        self.assertIs(children[-4], self.w.speed_button)
        self.assertIs(self.w.scan_menu,self.w.speed_menu)
        self.assertEqual(self.w.scan_menu.entrycget('0','label'),'触及 EMA21（快捷键2）')
        self.assertEqual(self.w.speed_menu.entrycget('4','label'),'形态（快捷键6）')
        self.assertEqual(self.w.speed_menu.entrycget('6','label'),'10 ms')
        self.assertEqual(self.w.speed_menu.entrycget('6','columnbreak'),1)

    def test_symbol_list_is_limited_to_requested_local_instruments(self):
        local_symbols=['OTHER-SWAP', 'SOL-BTC', 'BTC-USDT-SWAP', 'ETH-DVOL']
        self.assertEqual(
            _available_replay_symbols(local_symbols),
            ('BTC-USDT-SWAP', 'SOL-BTC', 'ETH-DVOL'),
        )
        self.assertEqual(len(REPLAY_SYMBOLS), 10)

    def test_right_margin_allows_price_selection_after_last_candle(self):
        g=self.w.geometry['1H']
        self.assertLess(g['candle_right'],g['right'])
        x=(g['candle_right']+g['right'])/2
        point=self.w._point(SimpleNamespace(widget=self.w.canvas,x=x,y=(g['top']+g['bottom'])/2))
        self.assertIsNotNone(point)
        self.assertEqual(point[0],g['data'][-1].ts)

    def test_ema_default_line_weights_and_dash_styles(self):
        self.assertEqual([DEFAULT_SETTINGS[f'ema{p}_width'] for p in (55,114,233)],[1,2,3])
        dashed=[self.w.canvas.itemcget(item,'width') for item in self.w.canvas.find_all()
                if self.w.canvas.type(item)=='line' and self.w.canvas.itemcget(item,'dash')=='4 3']
        self.assertIn('2.0',dashed)
        self.assertIn('3.0',dashed)

    def test_clear_history_backs_up_then_clears_events_and_keeps_cursor(self):
        self.w.session.open('long',95)
        self.w.move(1)
        cursor=self.w.session.cursor
        self.assertTrue(self.w.session.events)
        with patch('okx_quant.replay_training_ui.messagebox.askyesno',return_value=True):
            self.assertTrue(self.w.clear_history())
        self.assertEqual(self.w.session.cursor,cursor)
        self.assertEqual(self.w.session.events,[])
        self.assertEqual(self.w.session.trades,[])
        backups=list(Path(self.temp.name).glob('session_history_backup_*.json'))
        self.assertEqual(len(backups),1)
        self.assertTrue(self.w.path.exists())
        self.assertEqual(self.w.session.state()['cursor'],cursor)

    def test_rr_stop_lookback_and_atr_multiplier_are_configurable(self):
        self.w.settings['rr_stop_lookback']=2
        self.w.settings['rr_atr_multiplier']=.25
        self.w.set_drawing('rr_long')
        rr=self.w.rr_draft
        recent=self.w.bars[self.w.session.cursor-1:self.w.session.cursor+1]
        self.assertAlmostEqual(rr['stop'],min(b.low for b in recent)-rr['atr']*.25)
        self.assertEqual(self.w.settings['risk_cash'],100)

    def test_double_fee_offset_is_available_for_quick_open_stop(self):
        self.assertEqual(DEFAULT_SETTINGS['fee_offset_multiplier'],2.0)
        self.w.settings.update(offset_mode='fee2x',fee_rate=.0005,fee_offset_multiplier=2)
        self.assertAlmostEqual(self.w._offset(100_000),100)
        self.w.settings['fee_offset_multiplier']=3
        self.assertAlmostEqual(self.w._offset(100_000),150)

    def test_double_click_step_advances_nine_extra_bars(self):
        with patch.object(self.w,'move') as move:
            self.assertEqual(self.w._double_step(1),'break')
        move.assert_called_once_with(9)

    def test_rr_guides_cross_the_candles_and_show_net_exit_amounts(self):
        self.w.settings.update(dynamic_stop_enabled=False, fee_offset_multiplier=2, rr=2)
        for side in ('rr_long', 'rr_short'):
            with self.subTest(side=side):
                self.w.set_drawing(side)
                chart = self.w.canvas
                guides = chart.find_withtag('rr_guide')
                self.assertEqual(len(guides), 3)
                geometry = self.w.geometry['1H']
                for guide in guides:
                    x1, y1, x2, y2 = chart.coords(guide)
                    self.assertEqual((x1, y1), (geometry['left'], y2))
                    self.assertGreaterEqual(x2, geometry['candle_right'])
                    self.assertTrue(chart.itemcget(guide, 'dash'))
                summary = chart.itemcget('rr_summary', 'text')
                self.assertIn('止损 -10', summary)
                self.assertIn('止盈 +200.00 U', summary)
                self.assertIn('净盈亏比', summary)

    def test_stray_chart_clicks_do_not_replace_automatic_rr_plan(self):
        self.w.set_drawing('rr_long')
        original=dict(self.w.rr_draft)
        g=self.w.geometry['1H']
        x=(g['left']+g['candle_right'])/2
        y=(g['top']+g['bottom'])/2
        self.w.click_chart(SimpleNamespace(widget=self.w.canvas,x=x,y=y))
        self.w.click_chart(SimpleNamespace(widget=self.w.canvas,x=x+8,y=y+12))
        self.assertEqual(self.w.rr_draft,original)
        self.assertEqual(self.w.draft,[])
        self.assertIsNone(self.w._drag_rr_key)

    def test_open_position_cost_line_appears_on_four_hour_chart(self):
        self.w.settings['offset']=1
        self.w.open('long')
        cost_items=self.w.chart_canvases['4H'].find_withtag('position_cost')
        self.assertTrue(cost_items)
        lines=[item for item in cost_items if self.w.chart_canvases['4H'].type(item)=='line']
        self.assertTrue(lines)
        self.assertTrue(self.w.chart_canvases['4H'].itemcget(lines[0],'dash'))
        self.assertAlmostEqual(self.w.session.open_trade.qty*self.w.session.open_trade.original_risk,100)

    def test_open_without_reason_does_not_show_modal_dialog(self):
        self.w.selected=[]
        self.w.settings['offset']=1
        with patch('okx_quant.replay_training_ui.messagebox.showinfo') as info:
            self.w.open('long')
        info.assert_not_called()
        self.assertIsNotNone(self.w.session.open_trade)
        self.assertIn('本笔未选理由',self.w.status.get())

    def test_statistics_edits_notes_and_deletes_only_the_selected_closed_trade(self):
        import json

        session = self.w.session
        first = session.open('long', 95)
        session.close()
        session.advance(1)
        second = session.open('short', 105)
        session.advance(1)
        session.close()
        view = self.w.show_trades()
        try:
            note = '等待确认\n记录这笔交易的复盘心得'
            with patch('okx_quant.replay_training_stats_ui.TradeNoteDialog', return_value=SimpleNamespace(result=note)):
                view.note_button.invoke()
            self.assertIn(note, view.detail.get('1.0', 'end'))

            view.trades_tree.selection_set('1')
            view.select_trade()
            with patch('okx_quant.replay_training_ui.messagebox.askyesno', return_value=True):
                view.delete_button.invoke()
            self.assertEqual([trade.id for trade in session.trades], [second.id])
            self.assertFalse(any(event['payload'].get('id') == first.id for event in session.events))
            self.assertEqual(view.cards['count'].cget('text'), '1')

            view.review_button.invoke()
            self.assertEqual(session.cursor, second.entry_i-1)
            self.w.draw()
            self.assertFalse(self.w.canvas.find_withtag('trade_note'))
            self.w.move(1)
            self.w.draw()
            self.assertTrue(self.w.canvas.find_withtag('trade_note'))
            self.assertIn(note, self.w._trade_marker_details[f'trade_detail_{second.id}_entry'])
            self.w.move(1)
            self.assertEqual(session.trades[0].status, 'closed')
            saved = json.loads(self.w.path.read_text(encoding='utf-8'))
            reopened = ReplaySession(self.w.bars, saved)
            self.assertEqual([(trade.id, trade.note) for trade in reopened.trades], [(second.id, note)])
        finally:
            if view.win.winfo_exists():
                view.win.destroy()

    def test_statistics_show_net_results_and_pending_without_fake_fill(self):
        from okx_quant.replay_training import ReplayTrade
        base=self.w.bars[290].ts
        closed=ReplayTrade('long',290,100,95,110,5,qty=20,exit_i=291,exit=110,
                           fees=3,id=1,status='closed',entry_ts=base,exit_ts=base+HOUR)
        pending=ReplayTrade('short',-1,0,105,0,0,id=2,status='pending',
                            params={'limit_entry':102,'rr':2})
        self.w.session.trades=[closed,pending]
        view=self.w.show_trades()
        try:
            self.assertEqual(view.cards['count'].cget('text'),'1')
            self.assertEqual(view.cards['win_rate'].cget('text'),'100.0%')
            self.assertEqual(view.cards['net_pnl'].cget('text'),'+197.00')
            self.assertEqual(view.cards['total_r'].cget('text'),'+1.97')
            self.assertEqual(view.cards['profit_factor'].cget('text'),'∞')
            row=view.trades_tree.item('0','values')
            self.assertEqual(row[2],'待成交')
            self.assertEqual(row[3],'—')
            self.assertEqual(row[5],'102.00')
            self.assertEqual(row[7],'—')
            view.trades_tree.selection_set('1')
            view.select_trade()
            self.assertIn('197.00',view.detail.get('1.0','end'))
            self.assertIn('手续费 3.00',view.detail.get('1.0','end'))
            self.assertEqual(len(view.groups_tree.get_children()),1)
            self.w.session.trades=[]
            self.assertEqual(len(view.trades_tree.get_children()),2)
            view.refresh()
            self.assertEqual(view.cards['count'].cget('text'),'0')
            self.assertEqual(view.cards['win_rate'].cget('text'),'—')
            self.assertFalse(view.trades_tree.get_children())
            self.assertFalse(view.groups_tree.get_children())
        finally:
            view.win.destroy()


if __name__ == '__main__':
    unittest.main()
