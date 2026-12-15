from __future__ import annotations

import importlib
import importlib.util
import os
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent
REQUIREMENTS = ROOT / "requirements.txt"
ENTRYPOINT = ROOT / "main.py"


def _dependencies_ready() -> bool:
    return all(importlib.util.find_spec(name) is not None for name in ("numpy", "pandas", "websockets", "requests", "bs4"))


def main() -> int:
    if sys.version_info < (3, 11):
        print("[ERROR] Python 3.11 or newer is required.", file=sys.stderr)
        return 1
    if not ENTRYPOINT.is_file():
        print(f"[ERROR] Workbench entrypoint was not found: {ENTRYPOINT}", file=sys.stderr)
        return 1
    from okx_quant.app_meta import APP_DISTRIBUTION

    if sys.platform == "win32" and APP_DISTRIBUTION == "server":
        from okx_quant.server_console import install_with_console_log, launch_server_runtime, startup_console_log

        with startup_console_log(sys.argv[1:]):
            try:
                result = _ensure_dependencies(install_with_console_log)
            except KeyboardInterrupt:
                print("[QQOKX] 已取消依赖安装，工作台尚未启动。", file=sys.stderr)
                return 130
            if result:
                return result
            return launch_server_runtime(ENTRYPOINT, sys.argv[1:])

    result = _ensure_dependencies(
        lambda command, *, cwd: subprocess.run(command, cwd=str(cwd), check=False).returncode
    )
    if result:
        return result
    os.execv(sys.executable, [sys.executable, str(ENTRYPOINT), *sys.argv[1:]])
    return 0


def _ensure_dependencies(install) -> int:
    if not _dependencies_ready():
        print(f"[QQOKX] Python: {sys.executable}", flush=True)
        print("[QQOKX] Runtime dependencies are missing; installing requirements...", flush=True)
        if not REQUIREMENTS.is_file():
            print(f"[ERROR] Requirements file was not found: {REQUIREMENTS}", file=sys.stderr)
            return 1
        status = install(
            [sys.executable, "-m", "pip", "install", "-r", str(REQUIREMENTS)],
            cwd=ROOT,
        )
        if status != 0:
            print(
                "[ERROR] Dependency installation failed. Check the network connection and pip output above.",
                file=sys.stderr,
            )
            return status
        importlib.invalidate_caches()
        if not _dependencies_ready():
            print("[ERROR] Dependencies are still unavailable after installation.", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
