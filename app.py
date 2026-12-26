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
    browser_proc: list = []

    def do_shutdown() -> None:
        stop_flag.set()
        if server_ref:
            server_ref[0].shutdown()
        if browser_proc and browser_proc[0].poll() is None:
            try:
                browser_proc[0].terminate()
            except Exception:
                pass

    httpd = make_server(engine, port=args.port, on_shutdown=do_shutdown)
    server_ref.append(httpd)
    actual_port = httpd.server_address[1]
    url = f"http://127.0.0.1:{actual_port}/"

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
            proc = subprocess.Popen(
                [
                    browser,
                    f"--app={url}",
                    "--window-size=1180,860",
                    f"--user-data-dir={profile_dir}",
                    "--no-first-run",
                    "--no-default-browser-check",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            browser_proc.append(proc)
            try:
                while proc.poll() is None and not stop_flag.is_set():
                    time.sleep(0.5)
            except KeyboardInterrupt:
                pass
        else:
            webbrowser.open(url)
            try:
                while not stop_flag.is_set():
                    time.sleep(0.5)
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
