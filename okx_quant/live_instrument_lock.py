"""Serialize brief position changes across live strategies and app processes."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager

from okx_quant.app_paths import state_dir_path


class SharedInstrumentBusy(RuntimeError):
    """Another strategy is placing or reconciling an order for this instrument."""


@contextmanager
def exclusive_live_instrument_session(account_uid: str, environment: str, instrument: str):
    if not account_uid:
        raise RuntimeError("无法确认 OKX 账户 UID，禁止自动下单")
    identity = [account_uid, environment.strip().lower(), instrument.strip().upper()]
    key = hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode("utf-8")).hexdigest()
    lock_path = state_dir_path() / "live_instrument_locks" / f"{key}.lock.db"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(lock_path), timeout=5)
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS session_lock (id INTEGER PRIMARY KEY)")
        connection.execute("BEGIN EXCLUSIVE")
    except sqlite3.OperationalError as exc:
        connection.close()
        if "locked" in str(exc).lower() or "busy" in str(exc).lower():
            raise SharedInstrumentBusy(f"另一策略正在处理 {identity[2]} 委托") from exc
        raise
    try:
        yield
    finally:
        connection.close()
