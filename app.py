"""QuotaSync desktop launcher (supports both GUI app-window mode and --headless mode)."""
from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import threading
import time
import webbrowser
from pathlib import Path

from attribution import QuotaStore, default_data_dir
from server import SyncEngine, make_server

DEFAULT_APP_PORT = 17321


def find_browser_exe() -> str | None:
    candidates = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    ]
    for p in candidates:
        if Path(p).is_file():
            return p
    return shutil.which("msedge") or shutil.which("chrome")


def _close_app_browser_window(port: int) -> None:
    """Close only the QuotaSync --app browser window tied to localhost:<port>."""
    if not port:
        return
    needle = f"--app=http://127.0.0.1:{port}/"
    ps = (
        f"Get-CimInstance Win32_Process | "
        f"Where-Object {{ ($_.Name -eq 'msedge.exe' -or $_.Name -eq 'chrome.exe') -and $_.CommandLine -like '*{needle}*' }} | "
        f"ForEach-Object {{ Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }}"
    )
    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        subprocess.run(
            ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-Command", ps],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
            creationflags=flags,
        )
    except Exception:
        pass


def main() -> int:
    parser = argparse.ArgumentParser(description="QuotaSync Shared Antigravity Monitor")
    parser.add_argument("--headless", action="store_true", help="Run API server without launching a window.")
    parser.add_argument("--port", type=int, default=0, help="Local HTTP port (0 = auto).")
    parser.add_argument("--db", type=str, default="", help="Optional custom SQLite DB path.")
    args = parser.parse_args()

    db_path = Path(args.db) if args.db else (default_data_dir() / "quotasync.db")
    store = QuotaStore(db_path)
    engine = SyncEngine(store)
    stop_flag = threading.Event()

    server_ref: list = []
    port_ref: list[int] = [0]

    def do_shutdown() -> None:
        stop_flag.set()
        if server_ref:
            try:
                server_ref[0].shutdown()
            except Exception:
                pass
        if not args.headless and port_ref[0]:
            _close_app_browser_window(port_ref[0])

    try:
        target_port = args.port if args.port else DEFAULT_APP_PORT
        httpd = make_server(engine, port=target_port, on_shutdown=do_shutdown)
    except OSError:
        httpd = make_server(engine, port=0, on_shutdown=do_shutdown)
    server_ref.append(httpd)
    actual_port = httpd.server_address[1]
    port_ref[0] = actual_port
    url = f"http://127.0.0.1:{actual_port}/"

    if not args.headless:
        engine.enable_window_lifecycle(do_shutdown)

    engine.start()
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()

    if args.headless:
        try:
            while not stop_flag.is_set():
                time.sleep(0.25)
        except KeyboardInterrupt:
            pass
    else:
        browser = find_browser_exe()
        if browser:
            profile_dir = default_data_dir() / "browser_profile"
            profile_dir.mkdir(parents=True, exist_ok=True)
            cmd = [
                browser,
                f"--app={url}",
                "--window-size=1180,860",
                f"--user-data-dir={profile_dir}",
                "--no-first-run",
                "--no-default-browser-check",
            ]
            if "msedge" in Path(browser).name.lower():
                cmd.append("--edge-skip-compat-layer-relaunch")
            subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            # Do NOT exit when Edge's launcher process exits due to relaunch;
            # engine's heartbeat / pagehide lifecycle manages clean shutdown.
            try:
                while not stop_flag.is_set():
                    time.sleep(0.25)
            except KeyboardInterrupt:
                pass
        else:
            webbrowser.open(url)
            try:
                while not stop_flag.is_set():
                    time.sleep(0.25)
            except KeyboardInterrupt:
                pass

    engine.stop()
    try:
        httpd.shutdown()
        httpd.server_close()
    except Exception:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
