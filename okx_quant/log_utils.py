from __future__ import annotations

import os
import re
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

from okx_quant.app_paths import logs_dir_path as _logs_dir_path


_TIMESTAMP_PREFIX_RE = re.compile(r"^\[(?:\d{4}-)?\d{2}-\d{2} \d{2}:\d{2}:\d{2}\](?:\s|$)")
_LOG_FILE_LOCK = threading.Lock()
_next_daily_log_warning_at = 0.0
_STRATEGY_LOGS_DIR_NAME = "strategy_sessions"
_SAFE_LOG_TOKEN_RE = re.compile(r"[^A-Za-z0-9._-]+")


def current_log_timestamp() -> str:
    return datetime.now().strftime("%m-%d %H:%M:%S")


def ensure_log_timestamp(message: str, *, timestamp: str | None = None) -> str:
    text = (message or "").strip()
    if not text:
        return text
    if _TIMESTAMP_PREFIX_RE.match(text):
        return text
    prefix = timestamp or current_log_timestamp()
    return f"[{prefix}] {text}"


def logs_dir(*, base_dir: str | Path | None = None) -> Path:
    if base_dir is not None:
        return Path(base_dir) / "logs"
    return _logs_dir_path()


def strategy_session_logs_dir(*, base_dir: str | Path | None = None) -> Path:
    return logs_dir(base_dir=base_dir) / _STRATEGY_LOGS_DIR_NAME


def _safe_log_token(value: str) -> str:
    cleaned = _SAFE_LOG_TOKEN_RE.sub("_", value.strip())
    cleaned = cleaned.strip("._-")
    return cleaned or "session"


def strategy_session_log_file_path(
    *,
    started_at: datetime,
    session_id: str,
    strategy_name: str,
    symbol: str,
    api_name: str = "",
    base_dir: str | Path | None = None,
) -> Path:
    date_dir = strategy_session_logs_dir(base_dir=base_dir) / started_at.strftime("%Y-%m-%d")
    tokens = [
        started_at.strftime("%Y%m%d_%H%M%S_%f"),
        _safe_log_token(api_name) if api_name else "",
        _safe_log_token(session_id),
        _safe_log_token(strategy_name),
        _safe_log_token(symbol),
    ]
    file_name = "__".join(token for token in tokens if token) + ".log"
    return date_dir / file_name


def daily_log_file_path(
    *, for_time: datetime | None = None, base_dir: str | Path | None = None
) -> Path:
    target_time = for_time or datetime.now()
    return logs_dir(base_dir=base_dir) / f"{target_time.strftime('%Y-%m-%d')}.log"


_LINE_DESK_LOG_SUBDIR = "line_desk"


def line_desk_daily_log_path(
    *, for_time: datetime | None = None, base_dir: str | Path | None = None
) -> Path:
    target_time = for_time or datetime.now()
    return logs_dir(base_dir=base_dir) / _LINE_DESK_LOG_SUBDIR / f"{target_time.strftime('%Y-%m-%d')}.log"


def append_line_desk_log_line(
    line: str,
    *,
    now: datetime | None = None,
    base_dir: str | Path | None = None,
) -> str:
    """Append one preformatted line (usually already timestamped) to the line-trading desk daily log."""
    text = (line or "").strip()
    if not text:
        return text
    path = line_desk_daily_log_path(for_time=now or datetime.now(), base_dir=base_dir)
    with _LOG_FILE_LOCK:
        path.parent.mkdir(parents=True, exist_ok=True)
        _append_line_to_file(path, text)
    return text


def _append_line_to_file(path: Path, line: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(line)
        handle.write("\n")


def append_preformatted_log_line(
    line: str,
    *,
    path: str | Path,
) -> str:
    text = (line or "").strip()
    if not text:
        return text
    target = Path(path)
    with _LOG_FILE_LOCK:
        _append_line_to_file(target, text)
    return text


def append_log_line(
    message: str,
    *,
    timestamp: str | None = None,
    now: datetime | None = None,
    base_dir: str | Path | None = None,
) -> str:
    global _next_daily_log_warning_at
    target_time = now or datetime.now()
    line = ensure_log_timestamp(
        message,
        timestamp=timestamp or target_time.strftime("%m-%d %H:%M:%S"),
    )
    if not line:
        return line
    warning = None
    with _LOG_FILE_LOCK:
        try:
            path = daily_log_file_path(for_time=target_time, base_dir=base_dir)
            _append_line_to_file(path, line)
        except OSError as exc:
            # A sharing or permission failure must not interrupt a strategy or its notifier.
            try:
                fallback = logs_dir(base_dir=base_dir) / (
                    f"{target_time:%Y-%m-%d}.fallback-{os.getpid()}.log"
                )
                _append_line_to_file(fallback, line)
                detail = f"本条已写入备用日志 {fallback}"
            except OSError as fallback_exc:
                detail = f"备用日志也无法写入 | {fallback_exc}"
            now_monotonic = time.monotonic()
            if now_monotonic >= _next_daily_log_warning_at:
                _next_daily_log_warning_at = now_monotonic + 60
                warning = ensure_log_timestamp(f"[总日志写入失败] {exc} | {detail}")
    if warning is not None:
        try:
            print(warning, file=sys.stderr, flush=True)
        except (OSError, ValueError):
            pass
    return line


_RUN_LOG_TAIL_MAX_READ_BYTES = 1_500_000


def read_daily_log_tail(
    max_lines: int = 500,
    *,
    for_time: datetime | None = None,
    base_dir: str | Path | None = None,
) -> list[str]:
    """Return the last ``max_lines`` non-empty lines from today's daily log file (for UI bootstrap)."""
    if max_lines <= 0:
        return []
    path = daily_log_file_path(for_time=for_time, base_dir=base_dir)
    try:
        with path.open("rb") as handle:
            size = handle.seek(0, 2)
            start = max(0, size - _RUN_LOG_TAIL_MAX_READ_BYTES)
            handle.seek(start)
            raw = handle.read(_RUN_LOG_TAIL_MAX_READ_BYTES)
    except OSError:
        return []
    if start:
        # Drop the partial first line before decoding, including any split UTF-8 character.
        newline = raw.find(b"\n")
        raw = raw[newline + 1 :] if newline >= 0 else b""
    lines = [line for line in raw.decode("utf-8", errors="replace").splitlines() if line.strip()]
    if len(lines) > max_lines:
        return lines[-max_lines:]
    return lines
