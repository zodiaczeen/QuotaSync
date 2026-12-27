"""Background sync engine and local HTTP API server for QuotaSync."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from attribution import QuotaStore
from collector import (
    advance_transcript_offsets,
    backfill_conv_stats,
    discover_brain_dirs,
    fetch_agy_quota,
    find_agy_binary,
    scan_local_transcripts_with_diagnostics,
)
from crypto_sync import INLINE_SAFE_BYTES, RoomSyncClient, generate_room_code
from notifier import bring_quotasync_to_front, send_windows_toast
from pdf_report import REPORT_NAME_RE, generate_daily_pdf, list_saved_reports, reports_dir
from updater import check_github_update, download_and_apply_update, is_newer
from version import APP_VERSION, GITHUB_REPO

WINDOW_LABELS = {
    "gemini-5h": "Gemini 5-Hour",
    "gemini-weekly": "Gemini Weekly",
    "3p-5h": "Partner 5-Hour",
    "3p-weekly": "Partner Weekly",
}


def resolve_ui_path() -> Path:
    base = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
    return base / "ui" / "index.html"


class SyncEngine:
    """Thread-safe coordinator polling local transcripts, official agy usage, E2E relay, daily PDFs & updates."""

    def __init__(self, store: QuotaStore):
        self.store = store
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.sync_status: dict[str, Any] = {
            "state": "starting",
            "last_sync": 0.0,
            "last_push": 0.0,
            "last_error": "",
            "messages_seen": 0,
            "installing_agy": False,
            "install_msg": "",
        }
        self.agy_status: dict[str, Any] = {
            "ok": False,
            "agy_path": find_agy_binary(store.get_cfg("agy_path", "")) or "",
            "last_check": 0.0,
            "error": "",
        }
        self.update_status: dict[str, Any] = {
            "ok": False,
            "update_available": False,
            "current_version": APP_VERSION,
            "latest_version": "",
            "release_notes": "",
            "download_url": "",
            "html_url": f"https://github.com/{GITHUB_REPO}/releases",
            "checked_at": 0.0,
            "auto_update_at": 0.0,
            "applying": False,
            "status_msg": "",
            "error": "",
        }
        self._last_scan = 0.0
        self._last_agy = 0.0
        self._last_sync = 0.0
        self._last_update_check = 0.0
        self._last_pdf_gen = 0.0
        self._last_report_date = ""
        self._last_full_push = 0.0
        self._seen_relay_ids: set[str] = set()
        self._dirty_push = True
        self._on_shutdown = None
        self._cancelled_version = ""
        self._window_lifecycle = False
        self._started_at = time.time()
        self._client_seen = False
        self._last_client_ping = 0.0
        self._close_deadline = 0.0
        self._missed_heartbeats = 0
        self._thread: threading.Thread | None = None

    def set_shutdown_callback(self, cb) -> None:
        self._on_shutdown = cb

    def enable_window_lifecycle(self, on_shutdown) -> None:
        self._on_shutdown = on_shutdown
        self._window_lifecycle = True
        self._started_at = time.time()

    def note_client_activity(self) -> None:
        with self.lock:
            self._client_seen = True
            self._last_client_ping = time.time()
            self._close_deadline = 0.0
            self._missed_heartbeats = 0

    def note_window_closing(self, grace_secs: float = 4.0) -> None:
        with self.lock:
            self._close_deadline = time.time() + grace_secs

    def _check_window_lifecycle(self, now: float) -> bool:
        if not self._window_lifecycle:
            return False
        with self.lock:
            if self.update_status.get("applying"):
                return False
            if self._close_deadline > 0.0 and now >= self._close_deadline:
                return True
            if self._client_seen:
                if now - self._last_client_ping > 6.0:
                    self._missed_heartbeats += 1
                else:
                    self._missed_heartbeats = 0
                if self._missed_heartbeats >= 10:
                    return True
            else:
                if now - self._started_at > 45.0:
                    return True
        return False

    def cancel_auto_update(self) -> dict[str, Any]:
        with self.lock:
            self._cancelled_version = str(self.update_status.get("latest_version") or "")
            self.update_status["auto_update_at"] = 0.0
            self.update_status["status_msg"] = "Auto-update paused for this release. Click Update & Restart anytime."
            return dict(self.update_status)

    def _maybe_schedule_auto_update(self) -> None:
        with self.lock:
            if not self.update_status.get("update_available"):
                return
            if self.update_status.get("applying"):
                return
            if self.store.get_cfg("auto_update", "1") != "1":
                return
            if not getattr(sys, "frozen", False):
                return
            if self._on_shutdown is None:
                return
            latest = str(self.update_status.get("latest_version") or "")
            if not latest or latest == self._cancelled_version:
                return
            if float(self.update_status.get("auto_update_at") or 0.0) <= 0.0:
                self.update_status["auto_update_at"] = time.time() + 3.0
                self.update_status["status_msg"] = f"Auto-updating to {latest} in 3s..."

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(target=self._loop, name="QuotaSyncEngine", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self.stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def _maybe_auto_pdf(self, force: bool = False) -> None:
        now_dt = datetime.now().astimezone()
        today = now_dt.strftime("%Y-%m-%d")
        now = time.time()

        # Finalize yesterday's PDF cleanly on midnight rollover
        if self._last_report_date and self._last_report_date != today:
            prev_day = (now_dt - timedelta(days=1)).strftime("%Y-%m-%d")
            try:
                with self.lock:
                    generate_daily_pdf(self.store, prev_day)
            except Exception:
                pass

        today_pdf = reports_dir() / f"QuotaSync_{today}.pdf"
        if force or not today_pdf.is_file() or (now - self._last_pdf_gen >= 600.0):
            try:
                with self.lock:
                    generate_daily_pdf(self.store, today)
                self._last_pdf_gen = now
                self._last_report_date = today
            except Exception:
                pass

    def _check_update(self) -> dict[str, Any]:
        res = check_github_update(GITHUB_REPO, APP_VERSION)
        with self.lock:
            self._last_update_check = time.time()
            applying = self.update_status.get("applying", False)
            prev_latest = str(self.update_status.get("latest_version") or "")
            new_latest = str(res.get("latest_version") or "")
            prev_auto_at = float(self.update_status.get("auto_update_at") or 0.0)
            keep_auto_at = prev_auto_at if (prev_latest == new_latest and new_latest) else 0.0
            status_msg = self.update_status.get("status_msg", "") if applying else ""
            self.update_status = {
                **res,
                "applying": applying,
                "auto_update_at": keep_auto_at,
                "status_msg": status_msg,
            }
        self._maybe_schedule_auto_update()
        with self.lock:
            return dict(self.update_status)

    def _loop(self) -> None:
        try:
            with self.lock:
                needs_bf = self.store.get_cfg("conv_stats_backfilled") != "1"
            if needs_bf:
                deltas = backfill_conv_stats()
                with self.lock:
                    self.store.record_conv_deltas(deltas, replace=True)
                    self.store.set_cfg("conv_stats_backfilled", "1")
        except Exception:
            pass
        self.sync_now(force_push=True, full_backfill=True)
        self._maybe_auto_pdf(force=True)
        # Check GitHub releases once shortly after startup
        threading.Thread(target=self._check_update, daemon=True).start()
        while not self.stop_event.is_set():
            now = time.time()
            try:
                if now - self._last_scan >= 10.0:
                    self._scan_transcripts()
                if now - self._last_agy >= 60.0:
                    self._poll_agy()
                if now - self._last_sync >= 20.0:
                    self._room_sync(force_push=self._dirty_push and (now - float(self.sync_status["last_push"]) >= 30.0))
                if now - self._last_pdf_gen >= 600.0:
                    self._maybe_auto_pdf(force=False)
                if now - self._last_update_check >= 60.0:
                    self._check_update()
                with self.lock:
                    due = (
                        float(self.update_status.get("auto_update_at") or 0.0) > 0.0
                        and now >= float(self.update_status["auto_update_at"])
                        and not self.update_status.get("applying")
                        and self._on_shutdown is not None
                    )
                    if due:
                        self.update_status["auto_update_at"] = 0.0
                if due:
                    self.apply_update_async(self._on_shutdown)
                if self._check_window_lifecycle(now) and self._on_shutdown is not None:
                    self._on_shutdown()
                    break
            except Exception as exc:
                with self.lock:
                    self.sync_status["last_error"] = str(exc)[:200]
            self.stop_event.wait(2.0)

    def _scan_transcripts(self, brain_dir: Path | None = None) -> int:
        with self.lock:
            offsets = self.store.load_file_offsets()
            ignore_local = self.store.get_cfg("ignore_local_usage", "0") == "1"
        if ignore_local:
            # Advance file offsets to EOF without recording Account B turns
            updated_offsets = advance_transcript_offsets(offsets, brain_dir=brain_dir)
            with self.lock:
                self.store.save_file_offsets(updated_offsets)
                self._last_scan = time.time()
            return 0
        new_turns, conv_deltas, updated_offsets = scan_local_transcripts_with_diagnostics(offsets, brain_dir=brain_dir)
        with self.lock:
            self.store.save_file_offsets(updated_offsets)
            inserted = self.store.record_local_turns(new_turns)
            self.store.record_conv_deltas(conv_deltas)
            self._last_scan = time.time()
            if inserted > 0:
                self._dirty_push = True
        if inserted > 0:
            self._evaluate_alerts_and_pauses()
        return inserted

    def _poll_agy(self) -> bool:
        with self.lock:
            ignore_local = self.store.get_cfg("ignore_local_usage", "0") == "1"
            custom_path = self.store.get_cfg("agy_path", "")
        if ignore_local:
            now = time.time()
            with self.lock:
                self._last_agy = now
                self.agy_status["paused_other_account"] = True
            return False
        res = fetch_agy_quota(custom_path)
        now = time.time()
        with self.lock:
            self._last_agy = now
            self.agy_status["paused_other_account"] = False
            self.agy_status["last_check"] = now
            self.agy_status["agy_path"] = res.get("agy_path") or find_agy_binary(custom_path) or ""
            if res.get("ok"):
                self.agy_status["ok"] = True
                self.agy_status["error"] = ""
                self.store.record_quota_snapshot(
                    res["captured_at"],
                    res["buckets"],
                    source_device=self.store.get_cfg("device_id"),
                )
                self._dirty_push = True
                ok = True
            else:
                self.agy_status["ok"] = False
                self.agy_status["error"] = res.get("message") or res.get("error") or "Unknown error"
                ok = False
        if ok:
            self._evaluate_alerts_and_pauses()
        return ok

    def _evaluate_alerts_and_pauses(self) -> None:
        toasts: list[tuple[str, str]] = []
        focus_window = False
        with self.lock:
            settings = self.store.get_settings()
            threshold = float(settings["alert_threshold_pct"])
            alert_enabled = bool(settings["alert_enabled"])
            auto_pause = bool(settings["auto_pause_on_limit"])
            active_pauses = self.store.get_active_pauses()
            active_keys = {(p["target_device_id"], p["bucket_id"]) for p in active_pauses}
            win_cache: dict[str, dict[str, Any]] = {}

            for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
                win = self.store.compute_window_attribution(bid)
                if not win.get("available"):
                    continue
                win_cache[bid] = win
                rtime = win.get("reset_time") or "active"
                wlabel = WINDOW_LABELS.get(bid, bid)
                for m in win.get("members") or []:
                    if m.get("is_local"):
                        continue
                    used = float(m.get("used_pct") or 0.0)
                    extra_allowed = self.store.get_granted_extra_pct(m["device_id"], bid, rtime)
                    eff_threshold = threshold + extra_allowed
                    if used >= eff_threshold and eff_threshold <= 100.0:
                        akey = f"threshold:{bid}:{rtime}:{m['device_id']}:{int(eff_threshold)}"
                        title = f"QuotaSync: {m['name']} used {used:.1f}%"
                        body = f"{m['name']} crossed the {int(eff_threshold)}% limit on {wlabel} ({win['remaining_pct']:.1f}% left)."
                        if self.store.record_alert_once(akey, "threshold", title, body) and alert_enabled:
                            toasts.append((title, body))
                        if auto_pause and (m["device_id"], bid) not in active_keys:
                            self.store.set_pause_state(
                                m["device_id"],
                                bid,
                                True,
                                f"Auto-paused: exceeded {int(eff_threshold)}% fair-share limit",
                            )
                            active_keys.add((m["device_id"], bid))
                            self._dirty_push = True

            for p in self.store.get_active_pauses():
                wlabel = WINDOW_LABELS.get(p["bucket_id"], p["bucket_id"])
                if p.get("is_local_target"):
                    akey = f"paused_me:{p['bucket_id']}:{p['reset_time']}:{int(p['updated_at'])}"
                    title = "QuotaSync: Fair-Share Limit Reached"
                    body = f"{p['set_by_name']} paused {wlabel} until quota reset. {p['reason']}".strip()
                    if self.store.record_alert_once(akey, "paused", title, body):
                        if alert_enabled:
                            toasts.append((title, body))
                        focus_window = True

                # Paused-activity escalation: alert BOTH PCs if paused user keeps sending turns!
                win = win_cache.get(p["bucket_id"])
                if win:
                    target_m = next((m for m in (win.get("members") or []) if m["device_id"] == p["target_device_id"]), None)
                    if target_m:
                        base_turns = int(p.get("baseline_turns") or 0)
                        base_pct = float(p.get("baseline_pct") or 0.0)
                        extra_turns = int(target_m.get("turns") or 0) - base_turns
                        extra_pct = max(0.0, float(target_m.get("used_pct") or 0.0) - base_pct)
                        if extra_turns > 0:
                            step_bucket = 1 if extra_turns < 5 else (extra_turns // 5 + 1)
                            ekey = f"paused_act:{p['bucket_id']}:{p['reset_time']}:{p['target_device_id']}:{int(p['updated_at'])}:{step_bucket}"
                            etitle = f"Activity Detected While Paused ({p['target_name']})"
                            ebody = f"{p['target_name']} sent +{extra_turns} turns (+{extra_pct:.1f}%) on {wlabel} while paused."
                            if self.store.record_alert_once(ekey, "paused_activity", etitle, ebody):
                                toasts.append((etitle, ebody))
                                if p.get("is_local_target"):
                                    focus_window = True

            # Quota request & approval notifications
            for qr in self.store.get_active_quota_requests():
                wlabel = WINDOW_LABELS.get(qr["bucket_id"], qr["bucket_id"])
                if qr["status"] == "pending" and not qr.get("is_local_requester"):
                    qkey = f"qreq_in:{qr['req_id']}"
                    qtitle = f"QuotaSync: {qr['requester_name']} Requests Extra Quota"
                    qbody = f"{wlabel}: {qr['note'] or 'Requesting approval to continue using quota.'}"
                    if self.store.record_alert_once(qkey, "quota_request", qtitle, qbody):
                        toasts.append((qtitle, qbody))
                elif qr["status"] in ("approved_15", "approved_reset", "denied") and qr.get("is_local_requester"):
                    dkey = f"qreq_dec:{qr['req_id']}:{qr['status']}:{int(qr['updated_at'])}"
                    if qr["status"] == "approved_15":
                        dtitle = f"QuotaSync: {qr['decided_by_name']} Allowed +15%"
                        dbody = f"Extra +15% approved on {wlabel}. You can continue!"
                    elif qr["status"] == "approved_reset":
                        dtitle = f"QuotaSync: {qr['decided_by_name']} Allowed Until Reset"
                        dbody = f"{wlabel} pause lifted until quota reset."
                    else:
                        dtitle = f"QuotaSync: {qr['decided_by_name']} Kept Quota Paused"
                        dbody = f"Please wait until {wlabel} resets."
                    if self.store.record_alert_once(dkey, "quota_decision", dtitle, dbody):
                        toasts.append((dtitle, dbody))

            # Proactive local burn-diagnostic alerts (zero chat text)
            diag = self.store.get_burn_diagnostics(24)
            bucket_15m = int(time.time() // 900)
            for w in diag.get("warnings") or []:
                wcode = str(w.get("code") or "diag")
                wcid = str(w.get("conv_id") or "")
                akey = f"diag:{wcode}:{wcid or bucket_15m}"
                title = str(w.get("title") or "QuotaSync Burn Alert")
                body = f"{w.get('detail', '')} {w.get('recommendation', '')}".strip()
                if self.store.record_alert_once(akey, wcode, title, body) and alert_enabled:
                    toasts.append((title, body))

            # Deliver newly received direct partner text / emoji messages
            new_pms = self.store.pop_unnotified_partner_messages(max_age_secs=3600.0)
            if new_pms:
                self._dirty_push = True  # push delivered receipts back to sender right away
            for pm in new_pms:
                toasts.append((f"QuotaSync: {pm['from_name']}", pm["body"]))

        for t, b in toasts:
            send_windows_toast(t, b)
        if focus_window:
            bring_quotasync_to_front()

    def _room_sync(self, force_push: bool = False, full_backfill: bool = False) -> None:
        settings = self.store.get_settings()
        room = settings["room_code"]
        relay = settings["relay_url"]
        client = RoomSyncClient(relay)
        now = time.time()
        err = ""

        if force_push or self._dirty_push:
            need_full = full_backfill or (self._last_full_push == 0.0) or (now - self._last_full_push >= 7200.0)
            with self.lock:
                if need_full:
                    payload = self.store.build_sync_payload(lookback_days=8)
                else:
                    payload = self.store.build_compact_sync_payload(room, lookback_days=2, max_bytes=INLINE_SAFE_BYTES)
            try:
                client.push_state(room, payload)
                with self.lock:
                    self.sync_status["last_push"] = time.time()
                    if need_full:
                        self._last_full_push = time.time()
                    self._dirty_push = False
            except Exception as exc:
                err = f"Push: {str(exc)[:140]}"

        peer_newer = False
        new_peer_joined = False
        try:
            with self.lock:
                known_devs = {
                    r["device_id"]
                    for r in self.store.conn.execute("SELECT device_id FROM devices").fetchall()
                }
                seen_snapshot = set(self._seen_relay_ids)
            msgs = client.pull_messages(room, since="all", seen_ids=seen_snapshot)
            with self.lock:
                self._seen_relay_ids.update(seen_snapshot)
                local_dev = self.store.get_cfg("device_id")
                for m in msgs:
                    if isinstance(m, dict) and m.get("app_version") and is_newer(str(m.get("app_version")), APP_VERSION):
                        peer_newer = True
                    m_dev = str(m.get("device_id") or "") if isinstance(m, dict) else ""
                    if self.store.merge_remote_payload(m) and m_dev and m_dev != local_dev and m_dev not in known_devs:
                        known_devs.add(m_dev)
                        new_peer_joined = True
                if new_peer_joined:
                    self._dirty_push = True
                    self._last_full_push = 0.0
                self.sync_status["messages_seen"] = max(len(self._seen_relay_ids), len(msgs))
        except Exception as exc:
            err = (err + " | " if err else "") + f"Pull: {str(exc)[:140]}"

        with self.lock:
            self._last_sync = now + (45.0 if "429" in err else 0.0)
            self.sync_status["last_sync"] = time.time()
            self.sync_status["last_error"] = err
            self.sync_status["state"] = "error" if err else "ok"

        if peer_newer and (time.time() - self._last_update_check >= 30.0):
            threading.Thread(target=self._check_update, daemon=True).start()
        self._evaluate_alerts_and_pauses()

    def sync_now(self, force_push: bool = True, full_backfill: bool = False) -> dict[str, Any]:
        with self.lock:
            self.sync_status["state"] = "syncing"
        self._scan_transcripts()
        self._poll_agy()
        self._room_sync(force_push=force_push, full_backfill=full_backfill)
        return self.get_state()

    def get_state(self) -> dict[str, Any]:
        surfaces = [label for label, _ in discover_brain_dirs()]
        saved_pdfs = list_saved_reports()
        with self.lock:
            return self.store.dashboard_state(
                dict(self.sync_status),
                dict(self.agy_status),
                surfaces_detected=surfaces,
                reports_list=saved_pdfs,
                update_status=dict(self.update_status),
            )

    def install_agy_async(self) -> None:
        with self.lock:
            if self.sync_status.get("installing_agy"):
                return
            self.sync_status["installing_agy"] = True
            self.sync_status["install_msg"] = "Installing official Antigravity CLI..."

        def _worker() -> None:
            creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            try:
                proc = subprocess.run(
                    [
                        "powershell.exe",
                        "-NoProfile",
                        "-ExecutionPolicy",
                        "Bypass",
                        "-Command",
                        "irm https://antigravity.google/cli/install.ps1 | iex",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=240,
                    creationflags=creationflags,
                )
                msg = "Installed successfully! Refreshing quota..." if proc.returncode == 0 else (proc.stderr or proc.stdout or "Install failed")[-220:]
            except Exception as exc:
                msg = f"Install error: {exc}"
            with self.lock:
                self.sync_status["installing_agy"] = False
                self.sync_status["install_msg"] = msg
            if find_agy_binary():
                self._poll_agy()

        threading.Thread(target=_worker, daemon=True).start()

    def apply_update_async(self, on_shutdown) -> dict[str, Any]:
        with self.lock:
            dl_url = str(self.update_status.get("download_url") or "")
            if self.update_status.get("applying"):
                return {"ok": True, "msg": "Already updating..."}
            if not dl_url:
                return {"ok": False, "error": "No update download URL available. Check for updates first."}
            self.update_status["applying"] = True
            self.update_status["status_msg"] = "Starting download..."

        def _progress(msg: str) -> None:
            with self.lock:
                self.update_status["status_msg"] = msg

        def _worker() -> None:
            res = download_and_apply_update(dl_url, on_shutdown=on_shutdown, progress_cb=_progress)
            if not res.get("ok"):
                with self.lock:
                    self.update_status["applying"] = False
                    self.update_status["status_msg"] = res.get("error") or "Update failed."

        threading.Thread(target=_worker, daemon=True).start()
        return {"ok": True, "msg": "Downloading update..."}


def make_server(engine: SyncEngine, port: int = 0, on_shutdown=None) -> ThreadingHTTPServer:
    ui_file = resolve_ui_path()
    if on_shutdown is not None:
        engine.set_shutdown_callback(on_shutdown)

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args) -> None:
            return

        def _send_json(self, obj: Any, status: int = 200) -> None:
            raw = json.dumps(obj).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length") or "0")
            if length <= 0:
                return {}
            return json.loads(self.rfile.read(length).decode("utf-8"))

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            path = parsed.path
            if path in ("/", "/index.html"):
                engine.note_client_activity()
                raw = ui_file.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if path == "/api/state":
                engine.note_client_activity()
                self._send_json(engine.get_state())
                return
            if path == "/api/window-closing":
                engine.note_window_closing(4.0)
                self._send_json({"ok": True})
                return
            if path == "/api/report/download":
                qs = parse_qs(parsed.query)
                fname = (qs.get("file") or [""])[0]
                if not REPORT_NAME_RE.match(fname):
                    self.send_error(400)
                    return
                fp = reports_dir() / fname
                if not fp.is_file():
                    self.send_error(404)
                    return
                raw = fp.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "application/pdf")
                self.send_header("Content-Disposition", f'inline; filename="{fname}"')
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            self.send_error(404)

        def do_POST(self) -> None:
            path = urlparse(self.path).path
            try:
                if path == "/api/window-closing":
                    engine.note_window_closing(4.0)
                    self._send_json({"ok": True})
                    return
                if path == "/api/shutdown":
                    self._send_json({"ok": True})
                    if on_shutdown:
                        threading.Thread(target=on_shutdown, daemon=True).start()
                    return
                engine.note_client_activity()
                if path == "/api/sync":
                    self._send_json(engine.sync_now(force_push=True, full_backfill=True))
                    return
                if path == "/api/settings":
                    body = self._read_json()
                    with engine.lock:
                        prev_room = engine.store.get_cfg("room_code")
                        prev_ignore = engine.store.get_cfg("ignore_local_usage", "0") == "1"
                        engine.store.update_settings(body)
                        new_room = engine.store.get_cfg("room_code")
                        new_ignore = engine.store.get_cfg("ignore_local_usage", "0") == "1"
                        if new_room != prev_room:
                            engine._seen_relay_ids.clear()
                            engine._last_full_push = 0.0
                        if prev_ignore and not new_ignore:
                            # Skip any trailing turns written on Account B right before switching back
                            offs = engine.store.load_file_offsets()
                            engine.store.save_file_offsets(advance_transcript_offsets(offs))
                        engine._dirty_push = True
                    if "auto_update" in body:
                        if bool(body["auto_update"]):
                            engine._cancelled_version = ""
                            engine._maybe_schedule_auto_update()
                        else:
                            with engine.lock:
                                engine.update_status["auto_update_at"] = 0.0
                    threading.Thread(
                        target=engine.sync_now,
                        kwargs={"force_push": True, "full_backfill": (new_room != prev_room)},
                        daemon=True,
                    ).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/new-room":
                    new_code = generate_room_code()
                    with engine.lock:
                        engine.store.set_cfg("room_code", new_code)
                        engine._seen_relay_ids.clear()
                        engine._last_full_push = 0.0
                        engine._dirty_push = True
                    threading.Thread(
                        target=engine.sync_now,
                        kwargs={"force_push": True, "full_backfill": True},
                        daemon=True,
                    ).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/install-agy":
                    engine.install_agy_async()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/report/generate":
                    body = self._read_json()
                    date_str = body.get("date") or None
                    with engine.lock:
                        pdf_path = generate_daily_pdf(engine.store, date_str)
                    self._send_json({
                        "ok": True,
                        "filename": pdf_path.name,
                        "path": str(pdf_path),
                        "reports": list_saved_reports(),
                    })
                    return
                if path == "/api/report/open-folder":
                    rdir = reports_dir()
                    try:
                        os.startfile(str(rdir))  # type: ignore[attr-defined]
                    except Exception:
                        subprocess.Popen(["explorer.exe", str(rdir)])
                    self._send_json({"ok": True, "path": str(rdir)})
                    return
                if path == "/api/update/check":
                    engine._check_update()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/update/cancel":
                    engine.cancel_auto_update()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/update/apply":
                    res = engine.apply_update_async(on_shutdown or (lambda: None))
                    self._send_json(res, status=200 if res.get("ok") else 400)
                    return
                if path == "/api/pause":
                    body = self._read_json()
                    tid = str(body.get("device_id") or "")
                    bid = str(body.get("bucket_id") or "gemini-5h")
                    paused = bool(body.get("paused"))
                    reason = str(body.get("reason") or "")
                    if not tid:
                        self._send_json({"error": "Missing device_id"}, status=400)
                        return
                    with engine.lock:
                        engine.store.set_pause_state(tid, bid, paused, reason)
                        engine._dirty_push = True
                    threading.Thread(target=engine.sync_now, kwargs={"force_push": True}, daemon=True).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/alerts/dismiss":
                    body = self._read_json()
                    akey = str(body.get("alert_key") or "")
                    if akey:
                        with engine.lock:
                            engine.store.dismiss_alert(akey)
                    self._send_json(engine.get_state())
                    return
                if path == "/api/alerts/test":
                    send_windows_toast("QuotaSync Test Alert", "Windows desktop notifications are working!")
                    self._send_json({"ok": True})
                    return
                if path == "/api/message":
                    body = self._read_json()
                    text = str(body.get("body") or "").strip()
                    to_dev = str(body.get("to_device") or "")
                    if not text:
                        self._send_json({"error": "Message cannot be empty."}, status=400)
                        return
                    with engine.lock:
                        engine.store.send_partner_message(text, to_dev)
                        engine._dirty_push = True
                    threading.Thread(
                        target=engine._room_sync,
                        kwargs={"force_push": True, "full_backfill": False},
                        daemon=True,
                    ).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/messages/seen":
                    body = self._read_json()
                    ids = body.get("msg_ids") or []
                    with engine.lock:
                        changed = engine.store.mark_partner_messages_seen(ids)
                        if changed > 0:
                            engine._dirty_push = True
                    if changed > 0:
                        threading.Thread(
                            target=engine._room_sync,
                            kwargs={"force_push": True, "full_backfill": False},
                            daemon=True,
                        ).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/quota-request":
                    body = self._read_json()
                    bid = str(body.get("bucket_id") or "gemini-5h")
                    note = str(body.get("note") or "")
                    with engine.lock:
                        engine.store.create_quota_request(bid, note)
                        engine._dirty_push = True
                    threading.Thread(
                        target=engine._room_sync,
                        kwargs={"force_push": True, "full_backfill": False},
                        daemon=True,
                    ).start()
                    self._send_json(engine.get_state())
                    return
                if path == "/api/quota-request/decide":
                    body = self._read_json()
                    rid = str(body.get("req_id") or "")
                    dec = str(body.get("decision") or "")
                    if not rid or not dec:
                        self._send_json({"error": "Missing req_id or decision"}, status=400)
                        return
                    with engine.lock:
                        engine.store.decide_quota_request(rid, dec)
                        engine._dirty_push = True
                    threading.Thread(
                        target=engine._room_sync,
                        kwargs={"force_push": True, "full_backfill": False},
                        daemon=True,
                    ).start()
                    self._send_json(engine.get_state())
                    return
                self.send_error(404)
            except Exception as exc:
                self._send_json({"error": str(exc)}, status=400)

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
