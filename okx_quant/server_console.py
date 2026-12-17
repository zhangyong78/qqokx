"""Log the Windows server launcher and start the workbench outside its console."""

from __future__ import annotations

import os
import subprocess
import sys
import threading
import traceback
from contextlib import contextmanager, redirect_stderr, redirect_stdout
from datetime import datetime
from pathlib import Path
from tempfile import gettempdir
from typing import TextIO

from okx_quant.app_paths import APP_DATA_DIR_ENV_VAR, default_data_root

RUNTIME_LOG_ENV = "QQOKX_SERVER_RUNTIME_LOG"


class _Tee:
    def __init__(self, original: TextIO, log: TextIO) -> None:
        self._original = original
        self._log = log
        self._warned = False

    def write(self, text: str) -> int:
        try:
            self._log.write(text)
            self._log.flush()
        except (OSError, ValueError) as exc:
            if not self._warned:
                self._warned = True
                self._original.write(f"\n[QQOKX] 启动日志写入失败 | {exc}\n")
        return self._original.write(text)

    def __getattr__(self, name: str):
        return getattr(self._original, name)


def _console_log_directory(args: list[str]) -> Path:
    # Read the same data-dir option as main.py without initializing the data layout.
    from argparse import ArgumentParser

    parser = ArgumentParser(add_help=False)
    parser.add_argument("--data-dir")
    options, _ = parser.parse_known_args(args)
    data_dir = options.data_dir or os.environ.get(APP_DATA_DIR_ENV_VAR, "").strip()
    root = Path(data_dir).expanduser().resolve() if data_dir else default_data_root()
    return root / "logs" / "server_console"


def _open_console_log(directory: Path, kind: str) -> tuple[Path, TextIO]:
    name = f"{kind}_{datetime.now():%Y-%m-%d_%H%M%S_%f}_{os.getpid()}.log"
    path = directory / name
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        return path, path.open("x", encoding="utf-8", errors="backslashreplace", buffering=1)
    except OSError as exc:
        fallback = Path(gettempdir()) / "qqokx-server-console" / name
        print(f"[QQOKX] 控制台日志无法打开 {path} | {exc} | 尝试备用路径 {fallback}", file=sys.stderr)
        fallback.parent.mkdir(parents=True, exist_ok=True)
        return fallback, fallback.open("x", encoding="utf-8", errors="backslashreplace", buffering=1)


@contextmanager
def startup_console_log(args: list[str]):
    try:
        path, log = _open_console_log(_console_log_directory(args), "startup")
    except OSError as exc:
        print(f"[QQOKX] 启动日志无法保存，请查看此窗口 | {exc}", file=sys.stderr)
        yield
        return
    try:
        with redirect_stdout(_Tee(sys.stdout, log)), redirect_stderr(_Tee(sys.stderr, log)):
            print(f"[QQOKX] 启动日志 {path}", flush=True)
            try:
                yield
            except Exception:
                traceback.print_exc()
                raise SystemExit(1) from None
    finally:
        try:
            log.close()
        except OSError as exc:
            print(f"[QQOKX] 启动日志关闭失败 | {exc}", file=sys.stderr)


def install_with_console_log(command: list[str], *, cwd: Path) -> int:
    # Stream pip output, keeping dependency installation attached and interruptible.
    with subprocess.Popen(
        command, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        encoding="utf-8", errors="replace", env={**os.environ, "PYTHONIOENCODING": "utf-8"},
    ) as process:
        try:
            assert process.stdout is not None
            for line in process.stdout:
                print(line, end="", flush=True)
            return process.wait()
        except KeyboardInterrupt:
            if process.poll() is None:
                process.terminate()
            raise


def launch_server_runtime(entrypoint: Path, args: list[str]) -> int:
    try:
        path, log = _open_console_log(_console_log_directory(args), "runtime")
        with log:
            process = subprocess.Popen(
                [sys.executable, "-X", "faulthandler", str(entrypoint), *args],
                cwd=entrypoint.parent,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
                creationflags=subprocess.CREATE_NO_WINDOW,
                env={
                    **os.environ,
                    RUNTIME_LOG_ENV: str(path),
                    "PYTHONIOENCODING": "utf-8:backslashreplace",
                    "PYTHONUNBUFFERED": "1",
                },
            )
    except OSError as exc:
        print(f"[QQOKX] 无法建立运行日志或启动工作台 | {exc}", file=sys.stderr, flush=True)
        return 1
    print(f"[QQOKX] 已发起工作台启动 (PID {process.pid})。运行日志 {path}", flush=True)
    print("[QQOKX] 可以关闭此启动窗口。退出工作台请使用软件内的退出功能。", flush=True)
    return 0


def prepare_runtime_console(path: Path) -> None:
    # The redirected descriptors also capture output before main() and native
    # fault dumps. Ordinary runtime logging still has its own fallback path.
    def report_failure(label: str, exc_type, exc_value, exc_traceback) -> None:
        detail = "".join(traceback.format_exception(exc_type, exc_value, exc_traceback))
        try:
            print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {label}\n{detail}", file=sys.stderr, end="", flush=True)
        except (OSError, ValueError) as exc:
            from okx_quant.log_utils import append_log_line

            append_log_line(f"运行日志写入失败 | {path} | {exc} | {label}\n{detail}")

    def report_thread_failure(args: threading.ExceptHookArgs) -> None:
        if args.exc_type is SystemExit:
            return
        thread_name = args.thread.name if args.thread else "unknown"
        report_failure(f"线程异常 {thread_name}", args.exc_type, args.exc_value, args.exc_traceback)

    def report_main_failure(exc_type, exc_value, exc_traceback) -> None:
        report_failure("主线程异常", exc_type, exc_value, exc_traceback)

    sys.excepthook = report_main_failure
    threading.excepthook = report_thread_failure
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] 工作台进程 PID={os.getpid()} | 运行日志 {path}", flush=True)
