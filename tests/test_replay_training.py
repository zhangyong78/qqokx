import sqlite3
import tempfile
import unittest
from pathlib import Path

from okx_quant.replay_training import Bar, ReplaySession, ema, load_bars, load_symbols, patterns


class ReplayTrainingTests(unittest.TestCase):
    def test_ema_warms_up_without_future_values(self):
        self.assertEqual(ema([1, 2, 3, 4], 3)[:2], [None, None])
        self.assertAlmostEqual(ema([1, 2, 3, 4], 3)[2], 2.25)

    def test_open_and_close_are_simulated(self):
        bars = [Bar(i*3600000, 100, 102, 98, 100) for i in range(5)]
        s = ReplaySession(bars); s.cursor = 3
        t = s.open("long", 95, rr=2)
        self.assertEqual(t.target, 110)
        s.close(100)
        self.assertEqual(s.stats()["count"], 1)

    def test_patterns_detect_long_lower_wick(self):
        self.assertIn("长下影", patterns([Bar(0, 100, 102, 90, 101)], 0))

    def test_local_database_access_is_read_only_and_filters_unconfirmed(self):
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "candles.db"
            with sqlite3.connect(db) as con:
                con.execute("CREATE TABLE candles(inst_id TEXT,bar TEXT,ts INTEGER,open TEXT,high TEXT,low TEXT,close TEXT,volume TEXT,confirmed INTEGER)")
                con.executemany("INSERT INTO candles VALUES(?,?,?,?,?,?,?,?,?)", [("BTC-USDT-SWAP","1H",0,"1","2","1","1","1",1),("BTC-USDT-SWAP","1H",3600000,"1","2","1","1","1",0)])
            con.close()
            self.assertEqual(load_symbols(db), ["BTC-USDT-SWAP"])
            self.assertEqual(len(load_bars(db,"BTC-USDT-SWAP")), 1)
            with sqlite3.connect(db) as con: self.assertEqual(con.execute("SELECT COUNT(*) FROM candles").fetchone()[0], 2)
            con.close()


if __name__ == "__main__": unittest.main()
