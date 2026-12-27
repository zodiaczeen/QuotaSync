"""Automated tests for QuotaSync crypto, privacy, attribution, and live HTTPS E2E sync."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

os.environ["QUOTASYNC_NO_TOAST"] = "1"
sys.path.insert(0, str(Path(__file__).resolve().parent))

from attribution import QuotaStore
from collector import (
    classify_model,
    compute_turn_cost,
    read_local_conversation_titles,
    scan_local_transcripts,
    scan_local_transcripts_with_diagnostics,
    surface_label_for_subdir,
)
from crypto_sync import (
    INLINE_SAFE_BYTES,
    RoomSyncClient,
    decrypt_payload,
    derive_room_keys,
    encrypt_payload,
    generate_room_code,
)
from pdf_report import generate_daily_pdf
from server import SyncEngine
from updater import is_newer
from version import APP_VERSION


class TestCryptoSync(unittest.TestCase):
    def test_encrypt_decrypt_roundtrip_and_tamper_rejection(self) -> None:
        code = generate_room_code()
        other = generate_room_code()
        self.assertTrue(code.startswith("AGY-"))
        self.assertNotEqual(derive_room_keys(code)[0], derive_room_keys(other)[0])

        payload = {"v": 1, "device_id": "abc", "name": "Ayush", "buckets": [[1000, "gemini", "Gemini Neon", 3, 10, 20, 30, 500.0]]}
        tok = encrypt_payload(payload, code)
        self.assertEqual(decrypt_payload(tok, code), payload)

        # Wrong room code MUST fail HMAC check
        with self.assertRaises(ValueError):
            decrypt_payload(tok, other)

        # Tampered token MUST fail HMAC check
        tampered = tok[:-4] + ("AAAA" if tok[-4:] != "AAAA" else "BBBB")
        with self.assertRaises(ValueError):
            decrypt_payload(tampered, code)

    def test_live_ntfy_roundtrip_two_stores(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "member_color": "#38e8ff", "room_code": room})
            gf.update_settings({"member_name": "Partner", "member_color": "#ff6ec7", "room_code": room})

            now = time.time()
            me.record_local_turns([{
                "conv_id": "c1", "step_index": 1, "ts": now - 120, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 5000, "output_tokens": 500, "weighted_cost": 7700.0,
            }])
            gf.record_local_turns([{
                "conv_id": "c2", "step_index": 1, "ts": now - 60, "group": "gemini",
                "model": "gemini-4-helium", "tier": "Gemini Helium",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 200, "weighted_cost": 810.0,
            }])

            client = RoomSyncClient()
            try:
                try:
                    client.push_state(room, me.build_sync_payload())
                    client.push_state(room, gf.build_sync_payload())
                    msgs = []
                    for _ in range(3):
                        time.sleep(0.7)
                        msgs = client.pull_messages(room, since="all")
                        if len(msgs) >= 2:
                            break
                except Exception as exc:
                    if "429" in str(exc):
                        self.skipTest("ntfy.sh rate-limited (HTTP 429) during rapid re-test")
                    raise
                self.assertGreaterEqual(len(msgs), 2)
                for m in msgs:
                    me.merge_remote_payload(m)
                    gf.merge_remote_payload(m)

                me_devs = {d["name"] for d in me.dashboard_state({}, {})["devices"]}
                gf_devs = {d["name"] for d in gf.dashboard_state({}, {})["devices"]}
            finally:
                me.close()
                gf.close()
            self.assertEqual(me_devs, {"Ayush", "Partner"})
            self.assertEqual(gf_devs, {"Ayush", "Partner"})


class TestCollectorPrivacy(unittest.TestCase):
    def test_scan_extracts_numeric_only_never_text(self) -> None:
        secret_prompt = "MY_SUPER_SECRET_PROMPT_DO_NOT_LEAK"
        secret_reply = "MY_SUPER_SECRET_REPLY_DO_NOT_LEAK"
        with tempfile.TemporaryDirectory() as td:
            log_dir = Path(td) / "conv-123" / ".system_generated" / "logs"
            log_dir.mkdir(parents=True)
            tf = log_dir / "transcript.jsonl"
            lines = [
                json.dumps({"step_index": 1, "source": "USER_EXPLICIT", "created_at": "2026-12-26T18:00:00Z", "content": secret_prompt}),
                json.dumps({"step_index": 2, "source": "MODEL", "created_at": "2026-12-26T18:00:05Z", "model": "gemini-4-neon-high", "input_tokens": 1000, "cache_read_tokens": 2000, "output_tokens": 300, "content": secret_reply, "thinking": "PRIVATE_THINKING"}),
            ]
            tf.write_text("\n".join(lines) + "\n", encoding="utf-8")

            turns, offsets = scan_local_transcripts({}, brain_dir=Path(td))
            self.assertEqual(len(turns), 1)
            self.assertEqual(turns[0]["tier"], "Gemini Neon")
            self.assertEqual(turns[0]["input_tokens"], 1000)
            self.assertEqual(turns[0]["cache_tokens"], 2000)
            self.assertEqual(turns[0]["output_tokens"], 300)
            blob = json.dumps(turns)
            self.assertNotIn(secret_prompt, blob)
            self.assertNotIn(secret_reply, blob)
            self.assertNotIn("PRIVATE_THINKING", blob)

            # Re-scan without changes must yield 0 new turns (incremental offset cache)
            turns2, _ = scan_local_transcripts(offsets, brain_dir=Path(td))
            self.assertEqual(turns2, [])

            # Ensure sync payload also contains zero chat text
            store = QuotaStore(Path(td) / "priv.db")
            store.record_local_turns(turns)
            sync_blob = json.dumps(store.build_sync_payload())
            store.close()
            self.assertNotIn(secret_prompt, sync_blob)
            self.assertNotIn(secret_reply, sync_blob)

    def test_model_classification_and_cost(self) -> None:
        self.assertEqual(classify_model("gemini-4-neon-high")[0:2], ("gemini", "Gemini Neon"))
        self.assertEqual(classify_model("claude-opus-5.5")[0:2], ("3p", "Claude Opus"))
        self.assertGreater(
            compute_turn_cost("gemini-4-neon-high", 1000, 0, 500),
            compute_turn_cost("gemini-4-helium", 1000, 0, 500),
        )


class TestAttributionEngine(unittest.TestCase):
    def test_solo_overlap_retroactive_and_history_rollover(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "member_color": "#38e8ff"})
            gf.update_settings({"member_name": "GF", "member_color": "#ff6ec7"})

            t0 = 1798300000.0
            reset1 = "2026-12-27T01:00:00Z"
            reset1_ts = t0 + 18000.0

            # Interval 0 (before first snapshot): Ayush used 10% alone
            me.record_local_turns([{
                "conv_id": "a", "step_index": 1, "ts": t0 + 60, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 100.0,
            }])
            me.record_quota_snapshot(t0 + 600, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.90, "reset_time": reset1, "reset_ts": reset1_ts}}, "me")

            # Interval 1 (t0+600 .. t0+1200): GF used 20% while OFFLINE (not synced yet!)
            gf.record_local_turns([{
                "conv_id": "g", "step_index": 1, "ts": t0 + 900, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 200.0,
            }])
            me.record_quota_snapshot(t0 + 1200, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.70, "reset_time": reset1, "reset_ts": reset1_ts}}, "me")

            # Before GF syncs: 10% Ayush, 20% Unattributed
            before = me.compute_window_attribution("gemini-5h", reset1)
            self.assertAlmostEqual(before["used_pct"], 30.0, places=1)
            self.assertAlmostEqual(before["unattributed_pct"], 20.0, places=1)
            ayush_before = next(m for m in before["members"] if m["name"] == "Ayush")
            self.assertAlmostEqual(ayush_before["used_pct"], 10.0, places=1)

            # Interval 2 (t0+1200 .. t0+1800): Overlap! Ayush=100 cost, GF=300 cost -> 40% drop split 10% / 30%
            me.record_local_turns([{
                "conv_id": "a", "step_index": 2, "ts": t0 + 1500, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 100.0,
            }])
            gf.record_local_turns([{
                "conv_id": "g", "step_index": 2, "ts": t0 + 1500, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 300.0,
            }])
            me.record_quota_snapshot(t0 + 1800, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.30, "reset_time": reset1, "reset_ts": reset1_ts}}, "me")

            # Now GF comes online and syncs!
            gf_payload = gf.build_sync_payload(lookback_days=30)
            self.assertTrue(me.merge_remote_payload(gf_payload))

            after = me.compute_window_attribution("gemini-5h", reset1)
            self.assertAlmostEqual(after["used_pct"], 70.0, places=1)
            self.assertAlmostEqual(after["unattributed_pct"], 0.0, places=1)
            ayush_after = next(m for m in after["members"] if m["name"] == "Ayush")
            gf_after = next(m for m in after["members"] if m["name"] == "GF")
            # Ayush = 10% (init) + 10% (overlap) = 20%; GF = 20% (offline solo) + 30% (overlap) = 50%
            self.assertAlmostEqual(ayush_after["used_pct"], 20.0, places=1)
            self.assertAlmostEqual(gf_after["used_pct"], 50.0, places=1)

            # New reset window appears -> previous window preserved in history!
            reset2 = "2026-12-27T06:00:00Z"
            me.record_quota_snapshot(t0 + 20000, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.95, "reset_time": reset2, "reset_ts": reset1_ts + 18000}}, "me")
            hist = me.get_window_history(10)
            me.close()
            gf.close()
            self.assertEqual(len(hist), 2)
            self.assertEqual(hist[0]["reset_time"], reset2)
            self.assertEqual(hist[1]["reset_time"], reset1)


class TestV11Features(unittest.TestCase):
    def test_surface_labels(self) -> None:
        self.assertEqual(surface_label_for_subdir("antigravity"), "App / VS Code")
        self.assertEqual(surface_label_for_subdir("antigravity-cli"), "CLI")
        self.assertEqual(surface_label_for_subdir("antigravity-ide"), "IDE")

    def test_daily_pdf_generation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "pdf.db")
            store.update_settings({"member_name": "Ayush", "member_color": "#38e8ff"})
            now = time.time()
            store.record_local_turns([{
                "conv_id": "p1", "step_index": 1, "ts": now - 60, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 2500, "cache_tokens": 8000, "output_tokens": 600, "weighted_cost": 9900.0,
            }])
            store.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.62, "reset_time": "2026-12-27T04:00:00Z", "reset_ts": now + 14400}}, "local")
            out_pdf = Path(td) / "QuotaSync_test.pdf"
            generate_daily_pdf(store, out_path=out_pdf)
            store.close()
            raw = out_pdf.read_bytes()
            self.assertTrue(raw.startswith(b"%PDF-1.4"))
            self.assertTrue(raw.rstrip().endswith(b"%%EOF"))
            self.assertIn(b"Ayush", raw)
            self.assertIn(b"Daily Usage Report", raw)

    def test_updater_semver(self) -> None:
        self.assertTrue(is_newer("v1.2.0", "1.1.0"))
        self.assertTrue(is_newer("v1.1.1", "1.1.0"))
        self.assertFalse(is_newer("v1.1.0", "1.1.0"))
        self.assertFalse(is_newer("v1.0.9", "1.1.0"))
        self.assertTrue(is_newer("2.0", "1.9.9"))


class TestV12AutoUpdate(unittest.TestCase):
    def test_auto_update_setting_and_payload_version(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "au.db")
            self.assertTrue(store.get_settings()["auto_update"])
            self.assertEqual(store.build_sync_payload()["app_version"], APP_VERSION)

            store.update_settings({"auto_update": False})
            self.assertFalse(store.get_settings()["auto_update"])
            store.update_settings({"auto_update": True})
            self.assertTrue(store.get_settings()["auto_update"])
            store.close()

    def test_schedule_and_cancel_auto_update(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "sched.db")
            engine = SyncEngine(store)
            engine.set_shutdown_callback(lambda: None)
            engine.update_status.update({
                "update_available": True,
                "latest_version": "v9.9.9",
                "applying": False,
                "auto_update_at": 0.0,
            })
            with mock.patch("server.getattr", side_effect=lambda obj, name, default=None: True if name == "frozen" else getattr(obj, name, default)):
                engine._maybe_schedule_auto_update()
                self.assertGreater(engine.update_status["auto_update_at"], time.time())
                self.assertIn("v9.9.9", engine.update_status["status_msg"])

                engine.cancel_auto_update()
                self.assertEqual(engine.update_status["auto_update_at"], 0.0)

                # Cancelled version must not be rescheduled
                engine._maybe_schedule_auto_update()
                self.assertEqual(engine.update_status["auto_update_at"], 0.0)
            store.close()

    def test_peer_newer_version_triggers_check_update(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "peer.db")
            engine = SyncEngine(store)
            called = []

            class FakeClient:
                def __init__(self, relay):
                    pass

                def push_state(self, room, payload):
                    pass

                def pull_messages(self, room, since="all", seen_ids=None):
                    return [{"v": 1, "device_id": "peer123", "name": "GF", "color": "#ff6ec7", "app_version": "9.9.9", "buckets": [], "snaps": []}]

            class ImmediateThread:
                def __init__(self, target=None, daemon=None):
                    self._target = target

                def start(self):
                    if self._target:
                        self._target()

            with (
                mock.patch("server.RoomSyncClient", FakeClient),
                mock.patch.object(engine, "_check_update", side_effect=lambda: called.append(True)),
                mock.patch("server.threading.Thread", ImmediateThread),
            ):
                engine._room_sync(force_push=False)
            store.close()
            self.assertEqual(called, [True])


class TestWindowLifecycle(unittest.TestCase):
    def test_window_closing_and_refresh_cancel(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "lc1.db")
            engine = SyncEngine(store)
            engine.enable_window_lifecycle(lambda: None)

            engine.note_window_closing(0.05)
            engine.note_client_activity()  # simulates F5 refresh
            time.sleep(0.08)
            self.assertFalse(engine._check_window_lifecycle(time.time()))

            engine.note_window_closing(0.05)
            time.sleep(0.08)
            self.assertTrue(engine._check_window_lifecycle(time.time()))
            store.close()

    def test_missed_heartbeats_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "lc2.db")
            engine = SyncEngine(store)
            engine.enable_window_lifecycle(lambda: None)
            engine.note_client_activity()

            future = time.time() + 10.0
            for _ in range(9):
                self.assertFalse(engine._check_window_lifecycle(future))
            # Activity resets the missed heartbeat counter
            engine.note_client_activity()
            future2 = time.time() + 10.0
            for _ in range(9):
                self.assertFalse(engine._check_window_lifecycle(future2))
            self.assertTrue(engine._check_window_lifecycle(future2))
            store.close()


class TestV13AlertsAndPauses(unittest.TestCase):
    def test_alert_defaults_and_updates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "al1.db")
            s = store.get_settings()
            self.assertEqual(s["alert_threshold_pct"], 50)
            self.assertTrue(s["alert_enabled"])
            self.assertFalse(s["auto_pause_on_limit"])

            store.update_settings({"alert_threshold_pct": 65, "alert_enabled": False, "auto_pause_on_limit": True})
            s2 = store.get_settings()
            self.assertEqual(s2["alert_threshold_pct"], 65)
            self.assertFalse(s2["alert_enabled"])
            self.assertTrue(s2["auto_pause_on_limit"])
            store.close()

    def test_threshold_alert_dedup_and_auto_pause(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "auto_pause_on_limit": True, "alert_threshold_pct": 50})
            gf.update_settings({"member_name": "Partner", "member_color": "#ff6ec7"})

            now = time.time()
            reset1 = "2026-12-27T08:00:00Z"
            gf.record_local_turns([{
                "conv_id": "g1", "step_index": 1, "ts": now - 60, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 5000, "cache_tokens": 0, "output_tokens": 1000, "weighted_cost": 5000.0,
            }])
            me.merge_remote_payload(gf.build_sync_payload())
            me.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.40, "reset_time": reset1, "reset_ts": now + 14400}}, "local")

            engine = SyncEngine(me)
            toasts = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: toasts.append((t, b))):
                engine._evaluate_alerts_and_pauses()
                engine._evaluate_alerts_and_pauses()  # must NOT duplicate!

            self.assertEqual(len(toasts), 1)
            self.assertIn("60.0%", toasts[0][0])
            pauses = me.get_active_pauses()
            self.assertEqual(len(pauses), 1)
            self.assertEqual(pauses[0]["target_device_id"], gf.get_cfg("device_id"))

            # Sync pause to GF -> GF sees is_local_target=True
            gf.merge_remote_payload(me.build_sync_payload())
            gf_pauses = gf.get_active_pauses()
            self.assertEqual(len(gf_pauses), 1)
            self.assertTrue(gf_pauses[0]["is_local_target"])

            # Resume via LWW
            time.sleep(0.02)
            me.set_pause_state(gf.get_cfg("device_id"), "gemini-5h", False, "Resumed")
            gf.merge_remote_payload(me.build_sync_payload())
            self.assertEqual(gf.get_active_pauses(), [])

            # Pause auto-expires when a new reset_time snapshot appears
            me.set_pause_state(gf.get_cfg("device_id"), "gemini-5h", True, "Paused again")
            self.assertEqual(len(me.get_active_pauses()), 1)
            me.record_quota_snapshot(now + 60, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 1.0, "reset_time": "2026-12-27T13:00:00Z", "reset_ts": now + 32400}}, "local")
            self.assertEqual(me.get_active_pauses(), [])

            me.close()
            gf.close()


class TestV14DiagnosticsAndReports(unittest.TestCase):
    def test_ntfy_attachment_pull_seen_cache_and_origin_guard(self) -> None:
        room = generate_room_code()
        payload_att = {"v": 1, "device_id": "attdev", "name": "GF", "color": "#ff6ec7", "buckets": [], "snaps": []}
        tok_att = encrypt_payload(payload_att, room)
        payload_evil = {"v": 1, "device_id": "evildev", "name": "Evil", "color": "#ff0000", "buckets": [], "snaps": []}
        tok_evil = encrypt_payload(payload_evil, room)

        env_lines = "\n".join([
            json.dumps({
                "id": "msg_att_1",
                "event": "message",
                "time": 1000,
                "message": "You received a file: sync.txt",
                "attachment": {"url": "https://ntfy.sh/file/abc123.txt"},
            }),
            json.dumps({
                "id": "msg_evil_1",
                "event": "message",
                "time": 1001,
                "message": "file",
                "attachment": {"url": "https://evil.example.com/payload.txt"},
            }),
        ])
        downloaded_urls: list[str] = []

        class FakeResp:
            def __init__(self, body: str):
                self._body = body.encode("utf-8")

            def read(self, n: int = -1) -> bytes:
                return self._body if n < 0 else self._body[:n]

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        def fake_urlopen(req, context=None, timeout=10):
            url = req.full_url if hasattr(req, "full_url") else str(req)
            if "/json?poll=1" in url:
                return FakeResp(env_lines)
            downloaded_urls.append(url)
            if url == "https://ntfy.sh/file/abc123.txt":
                return FakeResp(tok_att)
            return FakeResp(tok_evil)

        client = RoomSyncClient("https://ntfy.sh")
        seen: set[str] = set()
        with mock.patch("crypto_sync.urllib.request.urlopen", side_effect=fake_urlopen):
            msgs1 = client.pull_messages(room, since="all", seen_ids=seen)
            msgs2 = client.pull_messages(room, since="all", seen_ids=seen)

        self.assertEqual(len(msgs1), 1)
        self.assertEqual(msgs1[0]["device_id"], "attdev")
        self.assertEqual(downloaded_urls, ["https://ntfy.sh/file/abc123.txt"])
        self.assertIn("msg_att_1", seen)
        # Second poll skips cached msg_att_1 and does NOT re-download attachment
        self.assertEqual(msgs2, [])
        self.assertEqual(len(downloaded_urls), 1)

    def test_compact_sync_payload_stays_inline(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "cmp.db")
            now = time.time()
            # Insert many distinct 5-minute buckets so full payload exceeds INLINE_SAFE_BYTES
            turns = []
            for i in range(400):
                turns.append({
                    "conv_id": f"c{i}", "step_index": 1, "ts": now - (i * 310), "group": "gemini",
                    "model": f"gemini-4-neon-high", "tier": f"Tier-{i % 17}",
                    "input_tokens": 1000 + i * 13, "cache_tokens": 5000 + i * 29,
                    "output_tokens": 200 + i * 7, "weighted_cost": 1000.0 + i * 41.0,
                })
            store.record_local_turns(turns)
            store.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.75, "reset_time": "2026-12-27T08:00:00Z", "reset_ts": now + 14400}}, "local")

            compact = store.build_compact_sync_payload(room, lookback_days=2, max_bytes=INLINE_SAFE_BYTES)
            tok_len = len(encrypt_payload(compact, room))
            store.close()
            self.assertLessEqual(tok_len, INLINE_SAFE_BYTES)
            self.assertEqual(len(compact["snaps"]), 1)

    def test_collector_diagnostics_counts_without_text(self) -> None:
        secret = "SUPER_SECRET_ERROR_OR_PROMPT_TEXT"
        with tempfile.TemporaryDirectory() as td:
            log_dir = Path(td) / "conv-diag" / ".system_generated" / "logs"
            log_dir.mkdir(parents=True)
            tf = log_dir / "transcript.jsonl"
            lines = [
                json.dumps({"step_index": 1, "source": "USER_EXPLICIT", "created_at": "2026-12-26T18:00:00Z", "content": secret}),
                json.dumps({"step_index": 2, "source": "MODEL", "created_at": "2026-12-26T18:00:05Z", "model": "gemini-4-neon-high", "input_tokens": 1000, "cache_read_tokens": 2000, "output_tokens": 100, "content": secret}),
                json.dumps({"step_index": 3, "source": "MODEL", "created_at": "2026-12-26T18:00:06Z", "error": secret, "exit_code": 1}),
            ]
            tf.write_text("\n".join(lines) + "\n", encoding="utf-8")

            turns, deltas, _ = scan_local_transcripts_with_diagnostics({}, brain_dir=Path(td))
            self.assertEqual(len(turns), 1)
            self.assertEqual(deltas["conv-diag"]["user_msgs"], 1)
            self.assertEqual(deltas["conv-diag"]["error_steps"], 1)
            self.assertNotIn(secret, json.dumps(turns))
            self.assertNotIn(secret, json.dumps(deltas))

    def test_historical_daily_summary_anchors_snapshots(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "hist.db")
            # Past date: 2026-12-20 noon local
            from datetime import datetime
            day_dt = datetime(2026, 12, 20, 12, 0, 0).astimezone()
            ts_past = day_dt.timestamp()
            ts_now = time.time()

            store.record_quota_snapshot(ts_past, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.40, "reset_time": "2026-12-20T15:00:00Z", "reset_ts": ts_past + 10800}}, "local")
            store.record_quota_snapshot(ts_now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.90, "reset_time": "2026-12-27T15:00:00Z", "reset_ts": ts_now + 10800}}, "local")

            s_past = store.get_daily_summary("2026-12-20")
            store.close()
            self.assertTrue(s_past["windows"]["gemini-5h"]["available"])
            self.assertAlmostEqual(s_past["windows"]["gemini-5h"]["remaining_pct"], 40.0, places=1)

    def test_burn_diagnostics_flags_alerts_and_pdf(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "diag.db")
            store.update_settings({"member_name": "Ayush", "alert_enabled": True})
            now = time.time()
            # Build a heavy conversation triggering critical_ctx, tool_loop, error_churn, cache_miss, heavy_model
            turns = []
            for i in range(42):
                turns.append({
                    "conv_id": "hotchat12345",
                    "step_index": i + 1,
                    "ts": now - (i * 5),
                    "group": "gemini",
                    "model": "gemini-4-neon-high",
                    "tier": "Gemini Neon",
                    "input_tokens": 300000,
                    "cache_tokens": 220000,
                    "output_tokens": 800,
                    "weighted_cost": 325000.0,
                })
            store.record_local_turns(turns)
            store.record_conv_deltas({"hotchat12345": {"user_msgs": 1, "error_steps": 12, "last_ts": now}})
            store.record_quota_snapshot(now - 600, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.95, "reset_time": "2026-12-27T09:00:00Z", "reset_ts": now + 14400}}, "local")
            store.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.70, "reset_time": "2026-12-27T09:00:00Z", "reset_ts": now + 14400}}, "local")

            diag = store.get_burn_diagnostics(24)
            self.assertEqual(len(diag["hotspots"]), 1)
            flags = set(diag["hotspots"][0]["flags"])
            self.assertIn("critical_ctx", flags)
            self.assertIn("tool_loop", flags)
            self.assertIn("error_churn", flags)
            self.assertIn("cache_miss", flags)
            self.assertIn("heavy_model", flags)
            self.assertGreater(diag["burn_rates"]["gemini-5h"]["pct_per_hour"], 0.0)

            engine = SyncEngine(store)
            toasts = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: toasts.append((t, b))):
                engine._evaluate_alerts_and_pauses()
                count1 = len(toasts)
                engine._evaluate_alerts_and_pauses()  # deduplicated!
                count2 = len(toasts)
            self.assertGreaterEqual(count1, 1)
            self.assertEqual(count1, count2)

            out_pdf = Path(td) / "QuotaSync_v14.pdf"
            generate_daily_pdf(store, out_path=out_pdf)
            raw = out_pdf.read_bytes()
            store.close()
            self.assertTrue(raw.startswith(b"%PDF-1.4"))
            self.assertTrue(raw.rstrip().endswith(b"%%EOF"))
            self.assertIn(b"QUOTA BURN HOTSPOTS", raw)
            self.assertIn(b"MODEL TIER BREAKDOWN", raw)
            self.assertIn(b"ALERTS & INCIDENTS", raw)

    def test_ui_contains_pairing_and_diagnostics_elements(self) -> None:
        html = (Path(__file__).resolve().parent / "ui" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="btn-banner-join"', html)
        self.assertIn('id="btn-paste-join"', html)
        self.assertIn('id="card-diagnostics"', html)
        self.assertIn("openPairAndFocusRoom", html)
        self.assertIn("memberDisplayColor", html)
        self.assertIn("Est. Pending Sync", html)

    def test_snapshot_dedup_prevents_historical_duplicates(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "dedup.db")
            t0 = 1798300000.0
            rtime = "2026-12-27T09:47:26Z"
            snap1 = {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.90, "reset_time": rtime, "reset_ts": t0 + 18000}}
            snap2 = {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.85, "reset_time": rtime, "reset_ts": t0 + 18000}}
            store.record_quota_snapshot(t0, snap1, "local")
            store.record_quota_snapshot(t0 + 120, snap2, "local")
            # Re-insert older snapshot (simulates re-pulling from peer)
            store.record_quota_snapshot(t0 + 5, snap1, "peer")
            cnt = store.conn.execute("SELECT COUNT(*) AS c FROM quota_snapshots WHERE bucket_id='gemini-5h'").fetchone()["c"]
            store.close()
            self.assertEqual(cnt, 2)

    def test_calibrated_stale_partner_capping_and_reconcile(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "member_color": "#38e8ff"})
            gf.update_settings({"member_name": "GF", "member_color": "#38e8ff"})

            t0 = 1798300000.0
            rtime = "2026-12-27T09:47:26Z"
            rts = t0 + 18000.0

            # Interval 1 (t0..t0+600, both synced): Ayush 1.0M cost, pool drops 5% (calib = 5%/1M)
            me.record_local_turns([{
                "conv_id": "a1", "step_index": 1, "ts": t0 + 300, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 1_000_000.0,
            }])
            me.record_quota_snapshot(t0 + 600, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.95, "reset_time": rtime, "reset_ts": rts}}, "me")
            me.upsert_device(gf.get_cfg("device_id"), "GF", "#38e8ff", is_local=False, last_seen=t0 + 600, last_active=0.0)

            # Interval 2 (t0+600..t0+1200, GF stale since t0+600): Ayush 1.0M cost, pool drops 12%
            me.record_local_turns([{
                "conv_id": "a1", "step_index": 2, "ts": t0 + 900, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 1_000_000.0,
            }])
            me.record_quota_snapshot(t0 + 1200, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.83, "reset_time": rtime, "reset_ts": rts}}, "me")

            before = me.compute_window_attribution("gemini-5h", rtime)
            ayush_b = next(m for m in before["members"] if m["name"] == "Ayush")
            self.assertAlmostEqual(before["used_pct"], 17.0, places=1)
            self.assertAlmostEqual(ayush_b["used_pct"], 10.0, places=1)
            self.assertAlmostEqual(before["unattributed_pct"], 7.0, places=1)
            self.assertEqual(len(before["stale_peers"]), 1)
            self.assertEqual(before["stale_peers"][0]["name"], "GF")

            # Now GF syncs her 1.4M cost bucket at t0+1200
            gf.record_local_turns([{
                "conv_id": "g1", "step_index": 1, "ts": t0 + 900, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 0, "weighted_cost": 1_400_000.0,
            }])
            gf_payload = gf.build_sync_payload(lookback_days=30)
            gf_payload["sent_at"] = t0 + 1200
            me.merge_remote_payload(gf_payload)

            after = me.compute_window_attribution("gemini-5h", rtime)
            ayush_a = next(m for m in after["members"] if m["name"] == "Ayush")
            gf_a = next(m for m in after["members"] if m["name"] == "GF")
            self.assertEqual(after["stale_peers"], [])
            self.assertAlmostEqual(after["unattributed_pct"], 0.0, places=1)
            self.assertAlmostEqual(ayush_a["used_pct"], 10.0, places=1)
            self.assertAlmostEqual(gf_a["used_pct"], 7.0, places=1)

            me.close()
            gf.close()


class TestV141CurrentChatAndMessaging(unittest.TestCase):
    def test_read_local_conversation_titles_readonly_and_privacy(self) -> None:
        import sqlite3
        with tempfile.TemporaryDirectory() as td:
            db_p = Path(td) / "conversation_summaries.db"
            c = sqlite3.connect(str(db_p))
            c.execute(
                "CREATE TABLE conversation_summaries ("
                "conversation_id TEXT PRIMARY KEY, title TEXT, preview TEXT, last_modified_time TEXT, not_fully_idle INTEGER)"
            )
            c.execute(
                "INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?)",
                ("conv_abc123", "My Private Title", "SECRET_PREVIEW_NEVER_READ", "2026-12-27T05:00:00Z", 1),
            )
            c.commit()
            c.close()

            titles = read_local_conversation_titles(db_p)
            self.assertEqual(titles["conv_abc123"]["title"], "My Private Title")
            self.assertTrue(titles["conv_abc123"]["not_fully_idle"])
            self.assertNotIn("SECRET_PREVIEW_NEVER_READ", json.dumps(titles))

            # Ensure room sync payload NEVER transmits local chat titles
            store = QuotaStore(Path(td) / "sync.db")
            now = time.time()
            store.record_local_turns([{
                "conv_id": "conv_abc123", "step_index": 1, "ts": now, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 1000, "cache_tokens": 0, "output_tokens": 100, "weighted_cost": 5000.0,
            }])
            payload_json = json.dumps(store.build_sync_payload())
            store.close()
            self.assertNotIn("My Private Title", payload_json)
            self.assertNotIn("SECRET_PREVIEW_NEVER_READ", payload_json)

    def test_current_chat_diagnostics_and_ratio_scope(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = QuotaStore(Path(td) / "cur.db")
            now = time.time()
            turns = []
            # 10 older turns (>48h ago) on Neon Medium + 1 recent cheap Helium turn = 11 total turns; user_msgs=2 -> ratio MUST be 5.5
            # Peak ctx 210K with 90% cache hit MUST be healthy (no false-alarm /compact warning!)
            for i in range(10):
                turns.append({
                    "conv_id": "chat_ratio_1", "step_index": i + 1, "ts": now - (3 * 86400) + i * 10, "group": "gemini",
                    "model": "gemini-4-neon-medium", "tier": "Gemini Neon",
                    "input_tokens": 20000, "cache_tokens": 190000, "output_tokens": 200, "weighted_cost": 80000.0,
                })
            turns.append({
                "conv_id": "chat_ratio_1", "step_index": 11, "ts": now - 30, "group": "gemini",
                "model": "gemini-helium-medium", "tier": "Gemini Helium",
                "input_tokens": 20000, "cache_tokens": 190000, "output_tokens": 200, "weighted_cost": 15000.0,
            })
            store.record_local_turns(turns)
            store.record_conv_deltas({"chat_ratio_1": {"user_msgs": 2, "error_steps": 0, "last_ts": now - 30}})

            titles = {"chat_ratio_1": {"title": "QuotaSync Tuning", "not_fully_idle": True, "last_modified_time": ""}}
            diag = store.get_burn_diagnostics(24, titles=titles)

            cc = diag["current_chat"]
            self.assertIsNotNone(cc)
            self.assertEqual(cc["conv_id"], "chat_ratio_1")
            self.assertEqual(cc["title"], "QuotaSync Tuning")
            self.assertTrue(cc["not_fully_idle"])
            # Dominant cost model must be Neon Medium, NOT the last cheap Helium turn
            self.assertEqual(cc["top_model"], "gemini-4-neon-medium")
            self.assertEqual(cc["total_turns"], 11)
            self.assertAlmostEqual(cc["turn_ratio"], 5.5, places=1)
            # 210K with 90% cache hit is healthy (no false alarm)
            self.assertEqual(cc["flags"], [])
            self.assertEqual(cc["actions"][0]["severity"], "ok")
            self.assertAlmostEqual(diag["hotspots"][0]["turn_ratio"], 5.5, places=1)

            # Now push context to 380K -> SHOULD trigger high_ctx & /compact recommendation
            store.record_local_turns([{
                "conv_id": "chat_ratio_1", "step_index": 12, "ts": now - 10, "group": "gemini",
                "model": "gemini-4-neon-medium", "tier": "Gemini Neon",
                "input_tokens": 30000, "cache_tokens": 350000, "output_tokens": 200, "weighted_cost": 90000.0,
            }])
            diag2 = store.get_burn_diagnostics(24, titles=titles)
            store.close()
            self.assertIn("high_ctx", diag2["current_chat"]["flags"])
            self.assertTrue(any("/compact" in a["text"] for a in diag2["current_chat"]["actions"]))

    def test_partner_message_e2e_sync_and_toast(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "room_code": room})
            gf.update_settings({"member_name": "Sakshi", "room_code": room})

            me.send_partner_message("Hey ❤️ pause?")
            compact = me.build_compact_sync_payload(room, lookback_days=2, max_bytes=INLINE_SAFE_BYTES)
            self.assertTrue(gf.merge_remote_payload(compact))

            engine = SyncEngine(gf)
            toasts: list[tuple[str, str]] = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: toasts.append((t, b))):
                engine._evaluate_alerts_and_pauses()
                engine._evaluate_alerts_and_pauses()  # must NOT duplicate toast!

            self.assertEqual(len(toasts), 1)
            self.assertIn("Ayush", toasts[0][0])
            self.assertEqual(toasts[0][1], "Hey ❤️ pause?")
            gf_msg = gf.get_recent_partner_messages(5)[0]
            self.assertEqual(gf_msg["body"], "Hey ❤️ pause?")

            # 1) Before GF syncs back: sender sees status == "sent"
            self.assertEqual(me.get_recent_partner_messages(5)[0]["status"], "sent")

            # 2) GF enables notifications and syncs delivered receipt back -> sender sees "delivered" & notif_status="granted"
            gf.update_settings({"notif_status": "granted"})
            me.merge_remote_payload(gf.build_compact_sync_payload(room, lookback_days=2, max_bytes=INLINE_SAFE_BYTES))
            self.assertEqual(me.get_recent_partner_messages(5)[0]["status"], "delivered")
            gf_dev = next(d for d in me.dashboard_state({}, {})["devices"] if not d["is_local"])
            self.assertEqual(gf_dev["notif_status"], "granted")

            # 3) GF views message -> mark_partner_messages_seen -> syncs back -> sender sees BLUE TICK ("seen")
            self.assertEqual(gf.mark_partner_messages_seen([gf_msg["msg_id"]]), 1)
            me.merge_remote_payload(gf.build_compact_sync_payload(room, lookback_days=2, max_bytes=INLINE_SAFE_BYTES))
            self.assertEqual(me.get_recent_partner_messages(5)[0]["status"], "seen")
            me.close()
            gf.close()

    def test_ui_contains_v141_elements(self) -> None:
        html = (Path(__file__).resolve().parent / "ui" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="card-partner-msg"', html)
        self.assertIn('id="inp-partner-msg"', html)
        self.assertIn('id="btn-send-msg"', html)
        self.assertIn('id="diag-tabs"', html)
        self.assertIn('id="notif-perm-banner"', html)
        self.assertIn('id="pmsg-tick-bar"', html)
        self.assertIn("requestWindowsNotifPermission", html)
        self.assertIn("Current Chat", html)


class TestV15ApprovalGateAndEscalation(unittest.TestCase):
    def test_request_approve_15_unpauses_and_raises_threshold(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            u1 = QuotaStore(Path(td) / "u1.db")
            u2 = QuotaStore(Path(td) / "u2.db")
            u1.update_settings({"member_name": "Sakshi", "room_code": room})
            u2.update_settings({"member_name": "Ayush", "room_code": room, "alert_threshold_pct": 50, "auto_pause_on_limit": True})

            now = time.time()
            rtime = "2026-12-27T12:00:00Z"
            u1.record_local_turns([{
                "conv_id": "s1", "step_index": 1, "ts": now - 60, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 5000, "cache_tokens": 0, "output_tokens": 1000, "weighted_cost": 5000.0,
            }])
            u2.merge_remote_payload(u1.build_sync_payload())
            u2.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.45, "reset_time": rtime, "reset_ts": now + 14400}}, "u2")

            # U2 evaluates -> auto-pauses U1 at 55% (>50%)
            eng2 = SyncEngine(u2)
            with mock.patch("server.send_windows_toast"), mock.patch("server.bring_quotasync_to_front"):
                eng2._evaluate_alerts_and_pauses()
            self.assertEqual(len(u2.get_active_pauses()), 1)

            # Sync pause to U1 -> U1 sees lock + sends extra quota request
            u1.merge_remote_payload(u2.build_sync_payload())
            self.assertEqual(len(u1.get_active_pauses()), 1)
            self.assertTrue(u1.get_active_pauses()[0]["is_local_target"])
            req = u1.create_quota_request("gemini-5h", "Finishing bug fix, need +15%")

            # Sync request to U2 -> U2 gets Windows toast & approves +15%
            u2.merge_remote_payload(u1.build_sync_payload())
            u2_toasts: list[tuple[str, str]] = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: u2_toasts.append((t, b))), mock.patch("server.bring_quotasync_to_front"):
                eng2._evaluate_alerts_and_pauses()
            self.assertTrue(any("Requests Extra Quota" in t for t, _ in u2_toasts))

            u2.decide_quota_request(req["req_id"], "approved_15")
            self.assertEqual(u2.get_active_pauses(), [])
            self.assertAlmostEqual(u2.get_granted_extra_pct(u1.get_cfg("device_id"), "gemini-5h", rtime), 15.0, places=1)

            # Re-evaluating at 55% MUST NOT re-pause U1 because effective threshold is now 65%!
            with mock.patch("server.send_windows_toast"), mock.patch("server.bring_quotasync_to_front"):
                eng2._evaluate_alerts_and_pauses()
            self.assertEqual(u2.get_active_pauses(), [])

            # Sync approval back to U1 -> U1 is unpaused & gets approval toast
            u1.merge_remote_payload(u2.build_sync_payload())
            self.assertEqual(u1.get_active_pauses(), [])
            eng1 = SyncEngine(u1)
            u1_toasts: list[tuple[str, str]] = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: u1_toasts.append((t, b))), mock.patch("server.bring_quotasync_to_front"):
                eng1._evaluate_alerts_and_pauses()
            self.assertTrue(any("Allowed +15%" in t for t, _ in u1_toasts))

            u1.close()
            u2.close()

    def test_paused_activity_escalation_and_deny(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            u1 = QuotaStore(Path(td) / "u1.db")
            u2 = QuotaStore(Path(td) / "u2.db")
            u1.update_settings({"member_name": "Sakshi", "room_code": room})
            u2.update_settings({"member_name": "Ayush", "room_code": room})

            now = time.time()
            rtime = "2026-12-27T12:00:00Z"
            u1.record_local_turns([{
                "conv_id": "s2", "step_index": 1, "ts": now - 120, "group": "gemini",
                "model": "gemini-4-neon-high", "tier": "Gemini Neon",
                "input_tokens": 5000, "cache_tokens": 0, "output_tokens": 1000, "weighted_cost": 5000.0,
            }])
            u2.merge_remote_payload(u1.build_sync_payload())
            u2.record_quota_snapshot(now - 60, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.45, "reset_time": rtime, "reset_ts": now + 14400}}, "u2")
            u2.set_pause_state(u1.get_cfg("device_id"), "gemini-5h", True, "50% reached")

            # Sync pause to U1, U1 requests extra, U2 denies -> U1 stays paused
            u1.merge_remote_payload(u2.build_sync_payload())
            req = u1.create_quota_request("gemini-5h", "Please?")
            u2.merge_remote_payload(u1.build_sync_payload())
            u2.decide_quota_request(req["req_id"], "denied")
            u1.merge_remote_payload(u2.build_sync_payload())
            self.assertEqual(len(u1.get_active_pauses()), 1)

            # U1 keeps sending turns while paused!
            u1.record_local_turns([
                {"conv_id": "s2", "step_index": 2, "ts": now - 10, "group": "gemini", "model": "gemini-4-neon-high", "tier": "Gemini Neon", "input_tokens": 5000, "cache_tokens": 0, "output_tokens": 1000, "weighted_cost": 5000.0},
                {"conv_id": "s2", "step_index": 3, "ts": now - 5, "group": "gemini", "model": "gemini-4-neon-high", "tier": "Gemini Neon", "input_tokens": 5000, "cache_tokens": 0, "output_tokens": 1000, "weighted_cost": 5000.0},
            ])
            u1.record_quota_snapshot(now, {"gemini-5h": {"group": "gemini", "window": "5h", "remaining_fraction": 0.40, "reset_time": rtime, "reset_ts": now + 14400}}, "u1")

            eng1 = SyncEngine(u1)
            toasts1: list[tuple[str, str]] = []
            focused: list[bool] = []
            with (
                mock.patch("server.send_windows_toast", side_effect=lambda t, b: toasts1.append((t, b))),
                mock.patch("server.bring_quotasync_to_front", side_effect=lambda: focused.append(True)),
            ):
                eng1._evaluate_alerts_and_pauses()
            self.assertTrue(any("Activity Detected While Paused" in t for t, _ in toasts1))
            self.assertTrue(len(focused) >= 1)

            # Sync to U2 -> U2 also gets the paused-activity escalation toast!
            u2.merge_remote_payload(u1.build_sync_payload())
            eng2 = SyncEngine(u2)
            toasts2: list[tuple[str, str]] = []
            with mock.patch("server.send_windows_toast", side_effect=lambda t, b: toasts2.append((t, b))), mock.patch("server.bring_quotasync_to_front"):
                eng2._evaluate_alerts_and_pauses()
            self.assertTrue(any("Activity Detected While Paused" in t for t, _ in toasts2))

            u1.close()
            u2.close()

    def test_ui_contains_v15_lock_overlay_and_approval_controls(self) -> None:
        html = (Path(__file__).resolve().parent / "ui" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="pause-lock-overlay"', html)
        self.assertIn('id="request-banner"', html)
        self.assertIn('id="btn-request-extra"', html)
        self.assertIn("Allow +15%", html)
        self.assertIn("Allow Until Reset", html)
        self.assertIn("Keep Paused", html)


class TestV151OtherAccountMode(unittest.TestCase):
    def test_ignore_local_usage_skips_turns_and_agy_and_never_backfills(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            brain = Path(td) / "brain"
            log_dir = brain / "conv-other-acc" / ".system_generated" / "logs"
            log_dir.mkdir(parents=True)
            tf = log_dir / "transcript.jsonl"
            line1 = json.dumps({
                "step_index": 1, "source": "MODEL", "created_at": "2026-12-27T01:00:00Z",
                "model": "gemini-4-neon-high", "input_tokens": 2000, "cache_read_tokens": 5000, "output_tokens": 300,
            })
            tf.write_text(line1 + "\n", encoding="utf-8")

            store = QuotaStore(Path(td) / "oa.db")
            store.update_settings({"ignore_local_usage": True})
            engine = SyncEngine(store)

            # While ignore_local_usage=True: _scan_transcripts skips Account B turn & advances offset, _poll_agy skips fetch_agy_quota
            with mock.patch("server.fetch_agy_quota") as m_agy:
                inserted = engine._scan_transcripts(brain_dir=brain)
                polled = engine._poll_agy()
            self.assertEqual(inserted, 0)
            self.assertFalse(polled)
            m_agy.assert_not_called()
            self.assertTrue(engine.agy_status.get("paused_other_account"))
            self.assertEqual(store.conn.execute("SELECT COUNT(*) c FROM local_turns").fetchone()["c"], 0)

            # Switch back to Shared Account A -> append a new Account A turn (step 2)
            store.update_settings({"ignore_local_usage": False})
            line2 = json.dumps({
                "step_index": 2, "source": "MODEL", "created_at": "2026-12-27T01:05:00Z",
                "model": "gemini-4-neon-medium", "input_tokens": 1500, "cache_read_tokens": 0, "output_tokens": 200,
            })
            with tf.open("a", encoding="utf-8") as fh:
                fh.write(line2 + "\n")

            inserted2 = engine._scan_transcripts(brain_dir=brain)
            rows = store.conn.execute("SELECT step_index, model FROM local_turns").fetchall()
            store.close()
            self.assertEqual(inserted2, 1)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["step_index"], 2)
            self.assertEqual(rows[0]["model"], "gemini-4-neon-medium")

    def test_ignoring_local_syncs_and_ui_controls(self) -> None:
        room = generate_room_code()
        with tempfile.TemporaryDirectory() as td:
            me = QuotaStore(Path(td) / "me.db")
            gf = QuotaStore(Path(td) / "gf.db")
            me.update_settings({"member_name": "Ayush", "room_code": room, "ignore_local_usage": True})
            gf.update_settings({"member_name": "Sakshi", "room_code": room})

            gf.merge_remote_payload(me.build_sync_payload())
            ayush_dev = next(d for d in gf.dashboard_state({}, {})["devices"] if not d["is_local"])
            self.assertTrue(bool(ayush_dev["ignoring_local"]))
            me.close()
            gf.close()

        html = (Path(__file__).resolve().parent / "ui" / "index.html").read_text(encoding="utf-8")
        self.assertIn('id="btn-other-account"', html)
        self.assertIn('id="other-account-banner"', html)
        self.assertIn('id="chk-ignore-local"', html)
        self.assertIn('id="btn-lock-other-account"', html)


if __name__ == "__main__":
    unittest.main()
