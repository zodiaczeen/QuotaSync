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
from collector import classify_model, compute_turn_cost, scan_local_transcripts, surface_label_for_subdir
from crypto_sync import (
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
            client.push_state(room, me.build_sync_payload())
            client.push_state(room, gf.build_sync_payload())
            msgs = []
            for _ in range(3):
                time.sleep(0.7)
                msgs = client.pull_messages(room, since="all")
                if len(msgs) >= 2:
                    break
            self.assertGreaterEqual(len(msgs), 2)
            for m in msgs:
                me.merge_remote_payload(m)
                gf.merge_remote_payload(m)

            me_devs = {d["name"] for d in me.dashboard_state({}, {})["devices"]}
            gf_devs = {d["name"] for d in gf.dashboard_state({}, {})["devices"]}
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

                def pull_messages(self, room, since="all"):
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


if __name__ == "__main__":
    unittest.main()
