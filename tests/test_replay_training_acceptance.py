"""Independent regression cases for the offline trainer's causal execution."""
import copy
import json
import sqlite3
import tempfile
import unittest
from dataclasses import asdict
from datetime import datetime
from pathlib import Path

from okx_quant.replay_training import (
    Bar, CHINA, HOUR, ReplaySession, aggregate_bars, bucket_start, context,
    ema, grouped_stats, load_bars, load_symbols, patterns, save_state,
)


BASE = int(datetime(2026, 11, 23, tzinfo=CHINA).timestamp()*1000)  # Monday


def bar(i, o=100, h=102, l=98, c=100, confirmed=True):
    return Bar(BASE+i*HOUR,o,h,l,c,10,confirmed)


def session(bars=None):
    s = ReplaySession(bars or [bar(i) for i in range(12)])
    s.fee_rate = 0
    s.advance(2)
    return s


class TimeframeAcceptance(unittest.TestCase):
    def test_week_begins_monday_in_china(self):
        self.assertEqual(bucket_start(BASE,'1W'),BASE)
        self.assertEqual(bucket_start(BASE-1,'1W'),BASE-168*HOUR)

    def test_cached_chart_matches_visible_prefix_across_buckets(self):
        from okx_quant.replay_training_ui import ReplayTrainingWindow

        window = ReplayTrainingWindow.__new__(ReplayTrainingWindow)
        window.bars = [bar(i, o=100+i, h=102+i, l=98+i, c=101+i) for i in range(350) if i != 170]
        window._prepare_chart_history()
        periods = (1, 2, 3, 5)
        for tf in ('4H', '1D', '1W'):
            for end in (1, 6, 19, 23, 24, 25, 167, 168, 169, 170, 334, 345, len(window.bars), 18):
                with self.subTest(timeframe=tf, end=end):
                    expected = aggregate_bars(window.bars[:end], tf)
                    visible, averages = window._visible_timeframe(tf, end, 5, periods)
                    self.assertEqual(visible, expected[-5:])
                    for period in periods:
                        self.assertEqual(averages[period], ema([b.close for b in expected], period)[-5:])

    def test_weekly_is_partial_until_last_hour(self):
        bars = [bar(i,c=100+i) for i in range(168)]
        self.assertFalse(aggregate_bars(bars[:167],'1W')[0].confirmed)
        self.assertTrue(aggregate_bars(bars,'1W')[0].confirmed)
        self.assertEqual(aggregate_bars(bars[:3],'1W')[0].close,102)

    def test_missing_hour_and_partial_start_never_complete(self):
        bars = [bar(i) for i in range(168)]
        for sample in (bars[1:],bars[:80]+bars[81:]):
            self.assertFalse(aggregate_bars(sample,'1W')[0].confirmed)

    def test_daily_and_four_hour_boundaries(self):
        self.assertEqual(bucket_start(BASE+23*HOUR,'1D'),BASE)
        self.assertEqual(bucket_start(BASE+24*HOUR,'1D'),BASE+24*HOUR)
        self.assertTrue(aggregate_bars([bar(i) for i in range(4)],'4H')[0].confirmed)
        self.assertFalse(aggregate_bars([bar(i) for i in range(3)],'4H')[0].confirmed)

    def test_future_extremes_cannot_affect_visible_indicators(self):
        bars = [bar(i,c=100+i/100) for i in range(400)]
        changed = copy.deepcopy(bars)
        for b in changed[301:]:
            b.high,b.low,b.close = 100000,.1,10000
        self.assertEqual(context(bars,300),context(changed,300))
        for p in (21,55,114,233):
            self.assertEqual(ema([x.close for x in bars],p)[:301],ema([x.close for x in changed],p)[:301])


class PatternAcceptance(unittest.TestCase):
    def test_double_reversal_60_percent_body_not_overshoot_open(self):
        self.assertIn('双线向上反转',patterns([bar(0,110,111,99,100),bar(1,100,107,99,106)],1))
        self.assertIn('双线向下反转',patterns([bar(0,100,111,99,110),bar(1,110,111,103,104)],1))

    def test_shadow_touch_without_close_not_confirmation(self):
        self.assertNotIn('双线向上反转',patterns([bar(0,110,111,99,100),bar(1,100,108,99,105.9)],1))

    def test_triple_only_when_second_did_not_confirm(self):
        bars = [bar(0,110,111,99,100),bar(1,100,104,99,103),bar(2,103,108,102,106)]
        self.assertIn('三线向上反转',patterns(bars,2))
        bars[1].close = 106
        self.assertNotIn('三线向上反转',patterns(bars,2))

    def test_gap_and_unconfirmed_not_reversal(self):
        bars = [bar(0,110,111,99,100),bar(2,100,108,99,106)]
        self.assertNotIn('双线向上反转',patterns(bars,1))
        bars[1].ts = BASE+HOUR
        bars[1].confirmed = False
        self.assertEqual(patterns(bars,1),[])


class ExecutionAcceptance(unittest.TestCase):
    def test_current_entry_does_not_use_entry_candle_extremes(self):
        bars = [bar(i) for i in range(6)]
        bars[2] = bar(2,h=150,l=50)
        s = session(bars)
        s.open('long',95)
        self.assertIsNotNone(s.open_trade)
        s.advance()
        self.assertIsNotNone(s.open_trade)

    def test_same_bar_conflict_stop_first_long_and_short(self):
        for side,stop in [('long',95),('short',105)]:
            with self.subTest(side=side):
                bars = [bar(i) for i in range(6)]
                bars[3] = bar(3,h=120,l=80)
                s = session(bars)
                s.open(side,stop)
                s.advance()
                self.assertEqual(s.trades[0].exit,stop)
                self.assertIn('冲突',s.trades[0].reason)

    def test_stop_gap_uses_open_and_target_gap_uses_open(self):
        for side,stop,gap,expected in [('long',95,90,90),('short',105,110,110),('long',95,115,115),('short',105,85,85)]:
            with self.subTest(side=side,gap=gap):
                bars = [bar(i) for i in range(6)]
                bars[3] = bar(3,gap,gap+1,gap-1,gap)
                s = session(bars)
                s.open(side,stop)
                s.advance()
                self.assertEqual(s.trades[0].exit,expected)

    def test_next_open_pending_has_no_future_price(self):
        bars = [bar(i) for i in range(6)]
        bars[3] = bar(3,103,104,102,103)
        s = session(bars)
        t = s.open('long',95,entry_mode='next_open')
        self.assertEqual(t.entry,0)
        self.assertEqual(t.entry_i,-1)
        self.assertIsNone(s.open_trade)
        s.advance()
        self.assertEqual(s.open_trade.entry,103)
        self.assertEqual(s.open_trade.entry_i,3)

    def test_next_open_gaps_past_stop_cancel_instead_of_fake_fill(self):
        bars = [bar(i) for i in range(6)]
        bars[3] = bar(3,90,92,89,91)
        s = session(bars)
        s.open('long',95,entry_mode='next_open')
        s.advance()
        self.assertEqual(s.trades[0].status,'cancelled')
        self.assertEqual(s.stats()['count'],0)

    def test_limit_order_waits_for_a_future_touch_and_restores_pending_state(self):
        bars=[bar(i) for i in range(8)]
        bars[3]=bar(3,o=100,h=101,l=99.5,c=100)
        bars[4]=bar(4,o=100,h=111,l=98,c=101)
        s=session(bars)
        order=s.open('long',95,rr=2,entry_mode='limit',entry=99,risk_cash=100)
        self.assertEqual(order.status,'pending')
        self.assertEqual(order.entry_i,-1)
        s.advance()
        self.assertEqual(order.status,'pending')
        restored=ReplaySession(bars,s.state())
        self.assertIsNotNone(restored.pending_trade)
        restored.advance()
        filled=restored.open_trade
        self.assertIsNotNone(filled)
        self.assertEqual(filled.entry,99)
        self.assertEqual(filled.entry_i,4)
        self.assertAlmostEqual(filled.qty*filled.original_risk,100)

    def test_limit_order_gets_open_price_improvement_for_long_and_short(self):
        for side,limit,stop,bar3,expected in (
            ('long',99,95,bar(3,o=98,h=103,l=97,c=100),98),
            ('short',101,105,bar(3,o=102,h=103,l=97,c=100),102),
        ):
            with self.subTest(side=side):
                bars=[bar(i) for i in range(8)]
                bars[3]=bar3
                s=session(bars)
                s.open(side,stop,rr=2,entry_mode='limit',entry=limit,risk_cash=100)
                s.advance()
                self.assertEqual(s.open_trade.entry,expected)

    def test_marketable_limit_fills_at_order_close_for_both_directions(self):
        for side,limit,stop,expected in (
            ('short',100,105,100),
            ('short',99,105,100),
            ('long',100,95,100),
            ('long',101,95,100),
        ):
            with self.subTest(side=side,limit=limit):
                s=session()
                order=s.open(side,stop,entry_mode='limit',entry=limit,risk_cash=100)
                self.assertEqual(order.status,'open')
                self.assertEqual(order.entry,expected)
                self.assertEqual(order.entry_i,s.cursor)
                self.assertEqual(order.entry_ts,s.bars[s.cursor].ts+HOUR)

    def test_limit_cannot_fill_from_the_candle_high_or_low_before_order_creation(self):
        bars=[bar(i) for i in range(8)]
        bars[2]=bar(2,o=100,h=105,l=99,c=100)
        s=session(bars)
        order=s.open('short',110,entry_mode='limit',entry=101,risk_cash=100)
        self.assertEqual(order.status,'pending')
        self.assertEqual(order.entry_i,-1)
        self.assertIsNone(s.open_trade)

    def test_replay_break_even_and_step_trailing_for_both_directions_and_rewind(self):
        params={'dynamic_stop_enabled':True,'break_even_trigger_r':2,'trailing_start_r':3,
                'trailing_first_lock_r':1,'trailing_step_r':1,'dynamic_fee_offset_enabled':False}
        samples=(
            ('long',95,(bar(3,o=100,h=110,l=99,c=108),bar(4,o=108,h=115,l=107,c=112),bar(5,o=112,h=120,l=109,c=111)),100,105,110),
            ('short',105,(bar(3,o=100,h=101,l=90,c=92),bar(4,o=92,h=93,l=85,c=88),bar(5,o=88,h=96,l=80,c=95)),100,95,90),
        )
        for side,initial_stop,trailing_bars,be_stop,first_lock,final_exit in samples:
            with self.subTest(side=side):
                bars=[bar(i) for i in range(8)]
                bars[3:6]=trailing_bars
                s=session(bars)
                s.open(side,initial_stop,entry_mode='close',params=params,risk_cash=100)
                s.advance()
                self.assertAlmostEqual(s.open_trade.stop,be_stop)
                s.advance()
                self.assertAlmostEqual(s.open_trade.stop,first_lock)
                s.advance()
                self.assertEqual(s.trades[0].status,'closed')
                self.assertAlmostEqual(s.trades[0].exit,final_exit)
                s.advance(-1)
                self.assertIsNotNone(s.open_trade)
                self.assertAlmostEqual(s.open_trade.stop,first_lock)
                s.advance()
                self.assertAlmostEqual(s.trades[0].exit,final_exit)

    def test_rewind_restores_position_and_hides_future_results(self):
        bars = [bar(i) for i in range(8)]
        bars[5] = bar(5,h=111)
        s = session(bars)
        s.open('long',95)
        s.advance(3)
        final = asdict(s.trades[0])
        self.assertEqual(s.stats()['count'],1)
        s.advance(-2)
        self.assertEqual(s.stats()['count'],0)
        self.assertIsNotNone(s.open_trade)
        s.advance(2)
        self.assertEqual(asdict(s.trades[0]),final)
        self.assertEqual(len(s.trades),1)

    def test_recent_rewind_matches_full_replay_with_limit_fill_and_exit(self):
        bars = [bar(i, h=101, l=99) for i in range(200)]
        bars[95] = bar(95, h=101, l=97)
        bars[97] = bar(97, h=120, l=99)
        s = session(bars)
        s.advance(88)
        s.open('long', 95, entry_mode='limit', entry=98, risk_cash=100)
        s.advance(11)
        for step in [-1] * 12 + [1] * 12 + [-70, 70]:
            s.advance(step)
            fresh = ReplaySession(bars, s.state())
            self.assertEqual([asdict(t) for t in s.trades], [asdict(t) for t in fresh.trades])

    def test_rewind_before_entry_hides_trade_replay_once(self):
        s = session()
        s.open('long',95)
        s.advance(-1)
        self.assertEqual(s.trades,[])
        self.assertTrue(s.has_future_actions)
        with self.assertRaises(ValueError):
            s.open('short',105)
        s.advance()
        self.assertEqual(len(s.trades),1)

    def test_manual_close_and_modify_replay_original_risk(self):
        s = session()
        s.open('long',95)
        s.advance()
        s.modify(96,112)
        self.assertEqual(s.open_trade.original_risk,5)
        s.close()
        final = asdict(s.trades[0])
        s.advance(-1)
        self.assertEqual(s.open_trade.stop,95)
        self.assertEqual(s.stats()['count'],0)
        s.advance()
        self.assertEqual(asdict(s.trades[0]),final)

    def test_slippage_fees_snapshot_and_fixed_risk_cash(self):
        s = session()
        s.fee_rate,s.slippage = .001,.01
        s.open('long',95,risk_cash=60)
        self.assertEqual(s.open_trade.entry,101)
        self.assertEqual(s.open_trade.qty,10)
        s.fee_rate = 0
        s.slippage = 0
        s.close()
        self.assertEqual(s.trades[0].exit,99)
        self.assertAlmostEqual(s.trades[0].fees,2)
        self.assertAlmostEqual(s.trades[0].r_multiple(),-22/60)

    def test_tags_snapshot_is_independent_of_library_edit(self):
        s = session()
        tags = [{'name':'回踩55','category':'均线','active':True}]
        s.open('long',95,tags=tags)
        tags[0]['name'] = '改名'
        self.assertEqual(s.open_trade.tags[0]['name'],'回踩55')
        s.close()
        self.assertIn('回踩55',grouped_stats(s.trades,'tags'))

    def test_fork_requires_explicit_call(self):
        s = session()
        s.open('long',95)
        s.advance()
        s.close()
        s.advance(-1)
        with self.assertRaises(ValueError):
            s.modify(96,112)
        s.fork()
        s.modify(96,112)
        self.assertIsNotNone(s.open_trade)

    def test_invalid_price_and_direction_rejected(self):
        s = session()
        for side,stop,rr in [('wrong',95,2),('long',105,2),('short',95,2),('long',float('nan'),2),('long',95,0)]:
            with self.subTest(side=side,stop=stop,rr=rr), self.assertRaises(ValueError):
                s.open(side,stop,rr)
        self.assertEqual(s.events,[])

    def test_restoration_rejects_different_timeline_or_rule_version(self):
        s = session()
        state = s.state()
        for key,value in [('version','unknown-rule'),('data_first_ts',BASE-HOUR),('cursor_ts',BASE)]:
            bad = {**state,key:value}
            with self.subTest(key=key), self.assertRaises(ValueError):
                ReplaySession(s.bars,bad)

    def test_statistics_exclude_open_cancelled_and_future_trades(self):
        bars = [bar(i) for i in range(10)]
        bars[3] = bar(3,h=111)
        bars[5] = bar(5,l=94)
        s = session(bars)
        s.open('long',95)
        s.advance()
        s.open('long',95)
        s.advance(2)
        stats = s.stats()
        self.assertEqual(stats['count'],2)
        self.assertEqual(stats['win_rate'],.5)
        self.assertEqual(stats['total_r'],1)
        self.assertEqual(stats['profit_factor'],2)
        self.assertEqual(stats['max_drawdown_r'],1)
        self.assertEqual(stats['avg_hold_hours'],1.5)
        s.advance(-1)
        self.assertEqual(s.stats()['count'],1)

    def test_pending_cancel_is_replayed_without_filling(self):
        s = session()
        s.open('long',95,entry_mode='next_open')
        s.cancel_pending()
        s.advance(2)
        self.assertIsNone(s.pending_trade)
        self.assertIsNone(s.open_trade)
        self.assertEqual(s.trades[0].status,'cancelled')

    def test_manual_exit_requires_visible_execution_price(self):
        s = session()
        with self.assertRaises(ValueError):
            s.open('long',95,entry=110)
        s.open('long',95)
        with self.assertRaises(ValueError):
            s.close(110)

    def test_save_restore_roundtrip(self):
        s = session()
        s.open('long',95)
        s.advance(2)
        s.close()
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/'state.json'
            save_state(path,s.state())
            restored = ReplaySession(s.bars,json.loads(path.read_text(encoding='utf-8')))
            self.assertEqual([asdict(t) for t in restored.trades],[asdict(t) for t in s.trades])
            self.assertEqual(restored.stats(),s.stats())
            with self.assertRaises(ValueError):
                save_state(path,{'bad':float('nan')})
            self.assertEqual(json.loads(path.read_text(encoding='utf-8')),s.state())


class LocalDataAcceptance(unittest.TestCase):
    def test_readonly_filter_and_range(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp)/'candles.db'
            con = sqlite3.connect(path)
            con.execute('CREATE TABLE candles(inst_id,bar,ts,open,high,low,close,volume,confirmed)')
            con.executemany('INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?)',
                            [('TEST','1H',BASE+i*HOUR,100,102,98,100,10,int(i != 3)) for i in range(4)])
            con.commit()
            con.close()
            before = path.read_bytes()
            self.assertEqual(load_symbols(path),['TEST'])
            self.assertEqual(len(load_bars(path,'TEST')),3)
            self.assertEqual(len(load_bars(path,'TEST',BASE+HOUR,BASE+2*HOUR)),2)
            self.assertEqual(before,path.read_bytes())


if __name__ == '__main__':
    unittest.main()
