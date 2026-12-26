"""SAR 实盘订单身份日志。订单提交前写入，状态不明确时禁止重复提交。"""
import hashlib
import json
import os
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path

from okx_quant.app_paths import state_dir_path


def state_path(credentials, config):
    identity = (credentials.api_key, config.environment, config.inst_id)
    key = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    return state_dir_path() / ("sar_live_" + key + ".json")


def read_state(path: Path):
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def write_state(path: Path, state):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent),
    )
    temporary = Path(temporary_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(state, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        for attempt in range(5):
            try:
                os.replace(temporary, path)
                return
            except PermissionError:
                if attempt == 4:
                    raise
                # Windows scanners/readers may briefly deny replacement of an
                # existing state file. Retry the already-flushed snapshot.
                time.sleep(0.1 * (attempt + 1))
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


@contextmanager
def exclusive_session(path: Path):
    """同一账户及标的仅允许一个 SAR 实盘进程持有锁（Windows/Linux）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(path.with_suffix(".lock.db")), timeout=0)
    try:
        connection.execute("CREATE TABLE IF NOT EXISTS session_lock (id INTEGER PRIMARY KEY)")
        connection.execute("BEGIN EXCLUSIVE")
        yield
    except sqlite3.OperationalError as exc:
        if "locked" in str(exc).lower() or "busy" in str(exc).lower():
            raise RuntimeError("该账户标的已有 SAR 策略运行") from exc
        raise
    finally:
        connection.close()
