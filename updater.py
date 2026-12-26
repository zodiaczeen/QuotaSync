"""GitHub Releases auto-updater for QuotaSync (checks, verifies, swaps exe & restarts)."""
from __future__ import annotations

import json
import os
import re
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any, Callable

from attribution import default_data_dir
from version import APP_VERSION, GITHUB_REPO


def _ssl_context() -> ssl.SSLContext:
    try:
        import certifi
        return ssl.create_default_context(cafile=certifi.where())
    except Exception:
        return ssl.create_default_context()


def parse_version(v: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", str(v or ""))
    return tuple(int(n) for n in nums[:4]) if nums else (0,)


def is_newer(latest: str, current: str) -> bool:
    lv = parse_version(latest)
    cv = parse_version(current)
    max_len = max(len(lv), len(cv))
    lv_p = lv + (0,) * (max_len - len(lv))
    cv_p = cv + (0,) * (max_len - len(cv))
    return lv_p > cv_p


def check_github_update(
    repo: str = GITHUB_REPO,
    current_version: str = APP_VERSION,
    timeout: int = 10,
) -> dict[str, Any]:
    url = f"https://api.github.com/repos/{repo}/releases/latest"
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "User-Agent": f"QuotaSync/{current_version}",
        },
    )
    now = time.time()
    try:
        with urllib.request.urlopen(req, context=_ssl_context(), timeout=timeout) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        return {
            "ok": False,
            "update_available": False,
            "current_version": current_version,
            "latest_version": "",
            "release_notes": "",
            "download_url": "",
            "asset_name": "",
            "asset_size": 0,
            "html_url": f"https://github.com/{repo}/releases",
            "checked_at": now,
            "error": str(exc)[:180],
        }

    tag = str(data.get("tag_name") or "").strip()
    assets = data.get("assets") or []
    chosen = None
    for a in assets:
        nm = str(a.get("name") or "")
        if nm.lower() == "quotasync.exe":
            chosen = a
            break
    if chosen is None:
        for a in assets:
            if str(a.get("name") or "").lower().endswith(".exe"):
                chosen = a
                break

    dl_url = str(chosen.get("browser_download_url") or "") if chosen else ""
    return {
        "ok": True,
        "update_available": bool(tag and is_newer(tag, current_version) and dl_url),
        "current_version": current_version,
        "latest_version": tag,
        "release_notes": str(data.get("body") or "")[:500],
        "download_url": dl_url,
        "asset_name": str(chosen.get("name") or "") if chosen else "",
        "asset_size": int(chosen.get("size") or 0) if chosen else 0,
        "html_url": str(data.get("html_url") or f"https://github.com/{repo}/releases"),
        "checked_at": now,
        "error": "",
    }


def download_and_apply_update(
    download_url: str,
    on_shutdown: Callable[[], None],
    progress_cb: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    if not download_url or not download_url.startswith("https://"):
        return {"ok": False, "error": "Invalid update download URL."}
    if not getattr(sys, "frozen", False):
        return {
            "ok": False,
            "error": "Running from source. Download the latest QuotaSync.exe from GitHub Releases or run build_exe.ps1.",
        }

    target_exe = Path(sys.executable).resolve()
    staged_exe = default_data_dir() / "QuotaSync_update.exe"
    staged_exe.parent.mkdir(parents=True, exist_ok=True)

    if progress_cb:
        progress_cb("Downloading update...")
    req = urllib.request.Request(download_url, headers={"User-Agent": f"QuotaSync/{APP_VERSION}"})
    try:
        with urllib.request.urlopen(req, context=_ssl_context(), timeout=90) as resp:
            data = resp.read()
    except Exception as exc:
        return {"ok": False, "error": f"Download failed: {exc}"}

    if len(data) < 1_000_000 or data[:2] != b"MZ":
        return {"ok": False, "error": "Downloaded file is invalid or incomplete."}

    staged_exe.write_bytes(data)

    if progress_cb:
        progress_cb("Applying update and restarting...")

    pid = os.getpid()
    helper_ps1 = Path(tempfile.gettempdir()) / "quotasync_apply_update.ps1"
    script = f"""$ErrorActionPreference = "SilentlyContinue"
$targetPid = {pid}
$src = '{str(staged_exe).replace("'", "''")}'
$dst = '{str(target_exe).replace("'", "''")}'
for ($i = 0; $i -lt 30; $i++) {{
  if (-not (Get-Process -Id $targetPid -ErrorAction SilentlyContinue)) {{ break }}
  Start-Sleep -Milliseconds 500
}}
Start-Sleep -Milliseconds 400
for ($j = 0; $j -lt 20; $j++) {{
  try {{
    Copy-Item -LiteralPath $src -Destination $dst -Force -ErrorAction Stop
    break
  }} catch {{
    Start-Sleep -Milliseconds 500
  }}
}}
Remove-Item -LiteralPath $src -Force -ErrorAction SilentlyContinue
Start-Process -FilePath $dst -WorkingDirectory (Split-Path -Parent $dst)
Remove-Item -LiteralPath $MyInvocation.MyCommand.Path -Force -ErrorAction SilentlyContinue
"""
    helper_ps1.write_text(script, encoding="ascii")

    flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | getattr(subprocess, "DETACHED_PROCESS", 0)
    subprocess.Popen(
        ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(helper_ps1)],
        creationflags=flags,
        close_fds=True,
    )
    time.sleep(0.3)
    on_shutdown()
    return {"ok": True}
