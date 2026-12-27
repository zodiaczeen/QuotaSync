"""SQLite storage, CRDT-like device merge, and shared-pool quota attribution engine.

Reconciles observed quota drops from `agy usage --json` against every synced
member's 5-minute cost-weighted token buckets — retroactively updating past
intervals whenever a partner's PC comes back online and syncs.
"""
from __future__ import annotations

import os
import sqlite3
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from collector import read_local_conversation_titles
from crypto_sync import DEFAULT_RELAY_URL, INLINE_SAFE_BYTES, encrypt_payload, generate_room_code, normalize_room_code
from version import APP_VERSION, GITHUB_REPO

BUCKET_SECS = 300  # 5-minute aggregation buckets
WINDOW_SECONDS = {"5h": 5 * 3600, "weekly": 7 * 86400}


def default_data_dir() -> Path:
    base = os.environ.get("LOCALAPPDATA")
    if base:
        return Path(base) / "QuotaSync"
    return Path.home() / ".quotasync"


def _now_ts() -> float:
    return time.time()


def _bucket_start(ts: float) -> int:
    return int(ts // BUCKET_SECS) * BUCKET_SECS


class QuotaStore:
    def __init__(self, db_path: Path | None = None):
        self.db_path = db_path or (default_data_dir() / "quotasync.db")
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def close(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass

    def _init_schema(self) -> None:
        cur = self.conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS config (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS file_offsets (
                path TEXT PRIMARY KEY,
                offset INTEGER NOT NULL,
                mtime REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS local_turns (
                conv_id TEXT NOT NULL,
                step_index INTEGER NOT NULL,
                ts REAL NOT NULL,
                grp TEXT NOT NULL,
                model TEXT NOT NULL,
                tier TEXT NOT NULL,
                input_tokens INTEGER NOT NULL,
                cache_tokens INTEGER NOT NULL,
                output_tokens INTEGER NOT NULL,
                weighted_cost REAL NOT NULL,
                PRIMARY KEY (conv_id, step_index)
            );
            CREATE INDEX IF NOT EXISTS idx_local_turns_ts ON local_turns(ts);

            CREATE TABLE IF NOT EXISTS devices (
                device_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                color TEXT NOT NULL,
                is_local INTEGER NOT NULL DEFAULT 0,
                last_seen REAL NOT NULL,
                last_active REAL NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS member_buckets (
                device_id TEXT NOT NULL,
                bucket_ts INTEGER NOT NULL,
                grp TEXT NOT NULL,
                tier TEXT NOT NULL,
                turns INTEGER NOT NULL,
                input_tokens INTEGER NOT NULL,
                cache_tokens INTEGER NOT NULL,
                output_tokens INTEGER NOT NULL,
                weighted_cost REAL NOT NULL,
                PRIMARY KEY (device_id, bucket_ts, grp, tier)
            );
            CREATE INDEX IF NOT EXISTS idx_member_buckets_ts ON member_buckets(bucket_ts);

            CREATE TABLE IF NOT EXISTS quota_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                captured_at REAL NOT NULL,
                bucket_id TEXT NOT NULL,
                grp TEXT NOT NULL,
                window_type TEXT NOT NULL,
                remaining_fraction REAL NOT NULL,
                reset_time TEXT NOT NULL,
                reset_ts REAL,
                source_device TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_qsnap_bucket ON quota_snapshots(bucket_id, reset_time, captured_at);

            CREATE TABLE IF NOT EXISTS pause_states (
                target_device_id TEXT NOT NULL,
                bucket_id TEXT NOT NULL,
                reset_time TEXT NOT NULL,
                reset_ts REAL,
                paused INTEGER NOT NULL,
                reason TEXT NOT NULL,
                set_by_device TEXT NOT NULL,
                set_by_name TEXT NOT NULL,
                updated_at REAL NOT NULL,
                PRIMARY KEY (target_device_id, bucket_id)
            );

            CREATE TABLE IF NOT EXISTS alerts_log (
                alert_key TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                kind TEXT NOT NULL,
                title TEXT NOT NULL,
                body TEXT NOT NULL,
                dismissed INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS conv_stats (
                conv_id TEXT PRIMARY KEY,
                user_msgs INTEGER NOT NULL DEFAULT 0,
                error_steps INTEGER NOT NULL DEFAULT 0,
                last_ts REAL NOT NULL DEFAULT 0
            );

            CREATE TABLE IF NOT EXISTS partner_messages (
                msg_id TEXT PRIMARY KEY,
                created_at REAL NOT NULL,
                from_device TEXT NOT NULL,
                from_name TEXT NOT NULL,
                to_device TEXT NOT NULL DEFAULT '',
                body TEXT NOT NULL,
                notified INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_pmsg_ts ON partner_messages(created_at);

            CREATE TABLE IF NOT EXISTS partner_msg_receipts (
                msg_id TEXT NOT NULL,
                device_id TEXT NOT NULL,
                delivered_at REAL NOT NULL DEFAULT 0,
                seen_at REAL NOT NULL DEFAULT 0,
                PRIMARY KEY (msg_id, device_id)
            );

            CREATE TABLE IF NOT EXISTS quota_requests (
                req_id TEXT PRIMARY KEY,
                requester_device_id TEXT NOT NULL,
                requester_name TEXT NOT NULL,
                bucket_id TEXT NOT NULL,
                reset_time TEXT NOT NULL,
                reset_ts REAL,
                note TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'pending',
                granted_extra_pct REAL NOT NULL DEFAULT 0.0,
                decided_by_device TEXT NOT NULL DEFAULT '',
                decided_by_name TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_qreq_ts ON quota_requests(updated_at);
            """
        )
        for alter_sql in (
            "ALTER TABLE devices ADD COLUMN notif_status TEXT NOT NULL DEFAULT ''",
            "ALTER TABLE devices ADD COLUMN ignoring_local INTEGER NOT NULL DEFAULT 0",
            "ALTER TABLE pause_states ADD COLUMN baseline_pct REAL NOT NULL DEFAULT 0.0",
            "ALTER TABLE pause_states ADD COLUMN baseline_turns INTEGER NOT NULL DEFAULT 0",
        ):
            try:
                cur.execute(alter_sql)
            except sqlite3.OperationalError:
                pass
        self.conn.commit()
        self._ensure_defaults()

    def _ensure_defaults(self) -> None:
        if not self.get_cfg("device_id"):
            self.set_cfg("device_id", uuid.uuid4().hex[:12])
        if not self.get_cfg("member_name"):
            user = os.environ.get("USERNAME") or "Me"
            self.set_cfg("member_name", user)
        if not self.get_cfg("member_color"):
            self.set_cfg("member_color", "#38e8ff")
        if not self.get_cfg("room_code"):
            self.set_cfg("room_code", generate_room_code())
        if not self.get_cfg("relay_url"):
            self.set_cfg("relay_url", DEFAULT_RELAY_URL)
        if self.get_cfg("auto_update") == "":
            self.set_cfg("auto_update", "1")
        if self.get_cfg("alert_threshold_pct") == "":
            self.set_cfg("alert_threshold_pct", "50")
        if self.get_cfg("alert_enabled") == "":
            self.set_cfg("alert_enabled", "1")
        if self.get_cfg("auto_pause_on_limit") == "":
            self.set_cfg("auto_pause_on_limit", "0")
        if self.get_cfg("ignore_local_usage") == "":
            self.set_cfg("ignore_local_usage", "0")
        self.upsert_device(
            self.get_cfg("device_id"),
            self.get_cfg("member_name"),
            self.get_cfg("member_color"),
            is_local=True,
            last_seen=_now_ts(),
        )

    def get_cfg(self, key: str, default: str = "") -> str:
        row = self.conn.execute("SELECT value FROM config WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def set_cfg(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO config(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, str(value)),
        )
        self.conn.commit()

    def get_settings(self) -> dict[str, Any]:
        return {
            "device_id": self.get_cfg("device_id"),
            "member_name": self.get_cfg("member_name"),
            "member_color": self.get_cfg("member_color"),
            "room_code": self.get_cfg("room_code"),
            "relay_url": self.get_cfg("relay_url", DEFAULT_RELAY_URL),
            "agy_path": self.get_cfg("agy_path", ""),
            "auto_update": self.get_cfg("auto_update", "1") == "1",
            "alert_threshold_pct": int(float(self.get_cfg("alert_threshold_pct", "50") or 50)),
            "alert_enabled": self.get_cfg("alert_enabled", "1") == "1",
            "auto_pause_on_limit": self.get_cfg("auto_pause_on_limit", "0") == "1",
            "ignore_local_usage": self.get_cfg("ignore_local_usage", "0") == "1",
            "notif_status": self.get_cfg("notif_status", ""),
        }

    def update_settings(self, data: dict[str, Any]) -> dict[str, Any]:
        if "member_name" in data and str(data["member_name"]).strip():
            self.set_cfg("member_name", str(data["member_name"]).strip()[:24])
        if "member_color" in data and str(data["member_color"]).startswith("#"):
            self.set_cfg("member_color", str(data["member_color"]).strip()[:12])
        if "room_code" in data and str(data["room_code"]).strip():
            norm = normalize_room_code(str(data["room_code"]))
            if len(norm) >= 8:
                self.set_cfg("room_code", norm)
        if "relay_url" in data and str(data["relay_url"]).strip():
            self.set_cfg("relay_url", str(data["relay_url"]).strip().rstrip("/"))
        if "agy_path" in data:
            self.set_cfg("agy_path", str(data["agy_path"]).strip())
        if "auto_update" in data:
            self.set_cfg("auto_update", "1" if bool(data["auto_update"]) else "0")
        if "alert_threshold_pct" in data:
            try:
                val = int(float(data["alert_threshold_pct"]))
            except Exception:
                val = 50
            val = max(5, min(100, val))
            self.set_cfg("alert_threshold_pct", str(val))
        if "alert_enabled" in data:
            self.set_cfg("alert_enabled", "1" if bool(data["alert_enabled"]) else "0")
        if "auto_pause_on_limit" in data:
            self.set_cfg("auto_pause_on_limit", "1" if bool(data["auto_pause_on_limit"]) else "0")
        if "ignore_local_usage" in data:
            self.set_cfg("ignore_local_usage", "1" if bool(data["ignore_local_usage"]) else "0")
        if "notif_status" in data:
            ns = str(data["notif_status"] or "").strip().lower()[:16]
            if ns in ("", "granted", "denied", "dismissed", "pending"):
                self.set_cfg("notif_status", ns)
        self.upsert_device(
            self.get_cfg("device_id"),
            self.get_cfg("member_name"),
            self.get_cfg("member_color"),
            is_local=True,
            last_seen=_now_ts(),
            notif_status=self.get_cfg("notif_status", ""),
            ignoring_local=(self.get_cfg("ignore_local_usage", "0") == "1"),
        )
        return self.get_settings()

    def upsert_device(
        self,
        device_id: str,
        name: str,
        color: str,
        is_local: bool = False,
        last_seen: float | None = None,
        last_active: float | None = None,
        notif_status: str | None = None,
        ignoring_local: bool | None = None,
    ) -> None:
        now = last_seen if last_seen is not None else _now_ts()
        prev = self.conn.execute(
            "SELECT is_local, last_active, notif_status, ignoring_local FROM devices WHERE device_id=?",
            (device_id,),
        ).fetchone()
        loc_val = 1 if (is_local or (prev and prev["is_local"])) else 0
        act_val = max(float(prev["last_active"]) if prev else 0.0, float(last_active or 0.0))
        ns_val = str(notif_status) if notif_status is not None else (str(prev["notif_status"]) if prev else "")
        ign_val = (1 if ignoring_local else 0) if ignoring_local is not None else (int(prev["ignoring_local"]) if prev else 0)
        self.conn.execute(
            """
            INSERT INTO devices(device_id, name, color, is_local, last_seen, last_active, notif_status, ignoring_local)
            VALUES(?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                name=excluded.name,
                color=excluded.color,
                is_local=MAX(devices.is_local, excluded.is_local),
                last_seen=MAX(devices.last_seen, excluded.last_seen),
                last_active=MAX(devices.last_active, excluded.last_active),
                notif_status=CASE WHEN excluded.notif_status != '' THEN excluded.notif_status ELSE devices.notif_status END,
                ignoring_local=excluded.ignoring_local
            """,
            (device_id, name[:24], color[:12], loc_val, now, act_val, ns_val[:16], ign_val),
        )
        self.conn.commit()

    def load_file_offsets(self) -> dict[str, tuple[int, float]]:
        rows = self.conn.execute("SELECT path, offset, mtime FROM file_offsets").fetchall()
        return {r["path"]: (int(r["offset"]), float(r["mtime"])) for r in rows}

    def save_file_offsets(self, offsets: dict[str, tuple[int, float]]) -> None:
        self.conn.executemany(
            "INSERT INTO file_offsets(path, offset, mtime) VALUES(?, ?, ?) "
            "ON CONFLICT(path) DO UPDATE SET offset=excluded.offset, mtime=excluded.mtime",
            [(p, o, m) for p, (o, m) in offsets.items()],
        )
        self.conn.commit()

    def record_local_turns(self, turns: list[dict[str, Any]]) -> int:
        if not turns:
            return 0
        cur = self.conn.cursor()
        inserted = 0
        affected_buckets: set[int] = set()
        max_ts = 0.0
        for t in turns:
            cur.execute(
                """
                INSERT OR IGNORE INTO local_turns
                (conv_id, step_index, ts, grp, model, tier, input_tokens, cache_tokens, output_tokens, weighted_cost)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    t["conv_id"],
                    t["step_index"],
                    t["ts"],
                    t["group"],
                    t["model"],
                    t["tier"],
                    t["input_tokens"],
                    t["cache_tokens"],
                    t["output_tokens"],
                    t["weighted_cost"],
                ),
            )
            if cur.rowcount > 0:
                inserted += 1
                affected_buckets.add(_bucket_start(t["ts"]))
                if t["ts"] > max_ts:
                    max_ts = t["ts"]

        if inserted > 0:
            self._rebuild_local_buckets(affected_buckets)
            dev_id = self.get_cfg("device_id")
            self.upsert_device(
                dev_id,
                self.get_cfg("member_name"),
                self.get_cfg("member_color"),
                is_local=True,
                last_seen=_now_ts(),
                last_active=max_ts,
            )
        self.conn.commit()
        return inserted

    def record_conv_deltas(self, conv_deltas: dict[str, dict[str, Any]], replace: bool = False) -> None:
        if not conv_deltas:
            return
        cur = self.conn.cursor()
        for conv_id, d in conv_deltas.items():
            um = int(d.get("user_msgs") or 0)
            es = int(d.get("error_steps") or 0)
            lts = float(d.get("last_ts") or 0.0)
            if replace:
                cur.execute(
                    """
                    INSERT INTO conv_stats(conv_id, user_msgs, error_steps, last_ts)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(conv_id) DO UPDATE SET
                        user_msgs=MAX(conv_stats.user_msgs, excluded.user_msgs),
                        error_steps=MAX(conv_stats.error_steps, excluded.error_steps),
                        last_ts=MAX(conv_stats.last_ts, excluded.last_ts)
                    """,
                    (conv_id, um, es, lts),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO conv_stats(conv_id, user_msgs, error_steps, last_ts)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(conv_id) DO UPDATE SET
                        user_msgs=conv_stats.user_msgs + excluded.user_msgs,
                        error_steps=conv_stats.error_steps + excluded.error_steps,
                        last_ts=MAX(conv_stats.last_ts, excluded.last_ts)
                    """,
                    (conv_id, um, es, lts),
                )
        self.conn.commit()

    def _rebuild_local_buckets(self, bucket_starts: set[int]) -> None:
        dev_id = self.get_cfg("device_id")
        for bts in bucket_starts:
            self.conn.execute(
                "DELETE FROM member_buckets WHERE device_id=? AND bucket_ts=?",
                (dev_id, bts),
            )
            rows = self.conn.execute(
                """
                SELECT grp, tier, COUNT(*) AS turns,
                       SUM(input_tokens) AS in_tok,
                       SUM(cache_tokens) AS ca_tok,
                       SUM(output_tokens) AS out_tok,
                       SUM(weighted_cost) AS w_cost
                FROM local_turns
                WHERE ts >= ? AND ts < ?
                GROUP BY grp, tier
                """,
                (bts, bts + BUCKET_SECS),
            ).fetchall()
            for r in rows:
                self.conn.execute(
                    """
                    INSERT INTO member_buckets
                    (device_id, bucket_ts, grp, tier, turns, input_tokens, cache_tokens, output_tokens, weighted_cost)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        dev_id,
                        bts,
                        r["grp"],
                        r["tier"],
                        int(r["turns"]),
                        int(r["in_tok"] or 0),
                        int(r["ca_tok"] or 0),
                        int(r["out_tok"] or 0),
                        float(r["w_cost"] or 0.0),
                    ),
                )

    def record_quota_snapshot(self, captured_at: float, buckets: dict[str, dict[str, Any]], source_device: str) -> None:
        if not buckets:
            return
        for bid, b in buckets.items():
            rem = float(b["remaining_fraction"])
            rtime = str(b.get("reset_time") or "")
            rts = b.get("reset_ts")
            dup = self.conn.execute(
                "SELECT 1 FROM quota_snapshots "
                "WHERE bucket_id=? AND reset_time=? AND ABS(captured_at - ?) < 40.0 AND ABS(remaining_fraction - ?) < 1e-6 "
                "LIMIT 1",
                (bid, rtime, captured_at, rem),
            ).fetchone()
            if dup:
                continue
            self.conn.execute(
                """
                INSERT INTO quota_snapshots
                (captured_at, bucket_id, grp, window_type, remaining_fraction, reset_time, reset_ts, source_device)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (captured_at, bid, b["group"], b["window"], rem, rtime, rts, source_device),
            )
        self.conn.commit()

    def build_sync_payload(self, lookback_days: int = 8) -> dict[str, Any]:
        """Build compact E2E-syncable payload containing ONLY numeric stats (zero chat text)."""
        dev_id = self.get_cfg("device_id")
        cutoff = int(_now_ts() - lookback_days * 86400)
        dev = self.conn.execute("SELECT name, color, last_active FROM devices WHERE device_id=?", (dev_id,)).fetchone()
        b_rows = self.conn.execute(
            """
            SELECT bucket_ts, grp, tier, turns, input_tokens, cache_tokens, output_tokens, weighted_cost
            FROM member_buckets
            WHERE device_id=? AND bucket_ts >= ?
            ORDER BY bucket_ts ASC
            """,
            (dev_id, cutoff),
        ).fetchall()
        compact_buckets = [
            [
                int(r["bucket_ts"]),
                r["grp"],
                r["tier"],
                int(r["turns"]),
                int(r["input_tokens"]),
                int(r["cache_tokens"]),
                int(r["output_tokens"]),
                round(float(r["weighted_cost"]), 1),
            ]
            for r in b_rows
        ]
        snaps: list[list[Any]] = []
        for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
            sr = self.conn.execute(
                """
                SELECT captured_at, bucket_id, grp, window_type, remaining_fraction, reset_time, reset_ts
                FROM quota_snapshots
                WHERE bucket_id=?
                ORDER BY captured_at DESC LIMIT 1
                """,
                (bid,),
            ).fetchone()
            if sr:
                snaps.append([
                    round(float(sr["captured_at"]), 1),
                    sr["bucket_id"],
                    sr["grp"],
                    sr["window_type"],
                    round(float(sr["remaining_fraction"]), 6),
                    sr["reset_time"],
                    sr["reset_ts"],
                ])
        p_rows = self.conn.execute(
            """
            SELECT target_device_id, bucket_id, reset_time, reset_ts, paused, reason,
                   set_by_device, set_by_name, updated_at, baseline_pct, baseline_turns
            FROM pause_states
            WHERE updated_at >= ?
            """,
            (cutoff,),
        ).fetchall()
        pauses_out = [dict(r) for r in p_rows]
        req_rows = self.conn.execute(
            """
            SELECT req_id, requester_device_id, requester_name, bucket_id, reset_time, reset_ts,
                   note, status, granted_extra_pct, decided_by_device, decided_by_name, created_at, updated_at
            FROM quota_requests
            WHERE updated_at >= ?
            ORDER BY updated_at DESC
            LIMIT 15
            """,
            (cutoff,),
        ).fetchall()
        reqs_out = [dict(r) for r in req_rows]
        msg_cutoff = _now_ts() - 86400.0
        m_rows = self.conn.execute(
            """
            SELECT msg_id, created_at, from_device, from_name, to_device, body
            FROM partner_messages
            WHERE created_at >= ?
            ORDER BY created_at DESC
            LIMIT 20
            """,
            (msg_cutoff,),
        ).fetchall()
        msgs_out = [
            [
                str(r["msg_id"]),
                round(float(r["created_at"]), 1),
                str(r["from_device"]),
                str(r["from_name"]),
                str(r["to_device"] or ""),
                str(r["body"]),
            ]
            for r in reversed(m_rows)
        ]
        r_rows = self.conn.execute(
            """
            SELECT msg_id, device_id, delivered_at, seen_at
            FROM partner_msg_receipts
            WHERE MAX(delivered_at, seen_at) >= ?
            ORDER BY MAX(delivered_at, seen_at) DESC
            LIMIT 40
            """,
            (msg_cutoff,),
        ).fetchall()
        receipts_out = [
            [
                str(r["msg_id"]),
                str(r["device_id"]),
                round(float(r["delivered_at"] or 0.0), 1),
                round(float(r["seen_at"] or 0.0), 1),
            ]
            for r in r_rows
        ]
        return {
            "v": 1,
            "app_version": APP_VERSION,
            "device_id": dev_id,
            "name": dev["name"] if dev else self.get_cfg("member_name"),
            "color": dev["color"] if dev else self.get_cfg("member_color"),
            "notif_status": self.get_cfg("notif_status", ""),
            "ignoring_local": self.get_cfg("ignore_local_usage", "0") == "1",
            "sent_at": round(_now_ts(), 1),
            "last_active": round(float(dev["last_active"]) if dev else 0.0, 1),
            "buckets": compact_buckets,
            "snaps": snaps,
            "pauses": pauses_out,
            "requests": reqs_out,
            "messages": msgs_out,
            "receipts": receipts_out,
        }

    def build_compact_sync_payload(
        self,
        room_code: str,
        lookback_days: int = 2,
        max_bytes: int = INLINE_SAFE_BYTES,
    ) -> dict[str, Any]:
        """Build a compact sync payload guaranteed to fit inline under ntfy.sh's 4 KB limit when possible."""
        payload = self.build_sync_payload(lookback_days=lookback_days)
        buckets = payload.get("buckets") or []
        while buckets:
            try:
                token_len = len(encrypt_payload(payload, room_code))
            except Exception:
                break
            if token_len <= max_bytes:
                break
            drop = max(1, len(buckets) // 2)
            buckets = buckets[drop:]
            payload["buckets"] = buckets
        return payload

    def merge_remote_payload(self, payload: dict[str, Any]) -> bool:
        """Merge a decrypted peer payload into local SQLite (idempotent CRDT-style)."""
        if not isinstance(payload, dict) or payload.get("v") != 1:
            return False
        rem_dev = str(payload.get("device_id") or "")
        local_dev = self.get_cfg("device_id")
        if not rem_dev or rem_dev == local_dev:
            return False

        self.upsert_device(
            rem_dev,
            str(payload.get("name") or "Partner"),
            str(payload.get("color") or "#ff6ec7"),
            is_local=False,
            last_seen=float(payload.get("sent_at") or _now_ts()),
            last_active=float(payload.get("last_active") or 0.0),
            notif_status=str(payload.get("notif_status") or "") if "notif_status" in payload else None,
            ignoring_local=bool(payload.get("ignoring_local")) if "ignoring_local" in payload else None,
        )

        for row in payload.get("buckets") or []:
            if not isinstance(row, list) or len(row) < 8:
                continue
            bts, grp, tier, turns, in_tok, ca_tok, out_tok, w_cost = row[:8]
            self.conn.execute(
                """
                INSERT INTO member_buckets
                (device_id, bucket_ts, grp, tier, turns, input_tokens, cache_tokens, output_tokens, weighted_cost)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(device_id, bucket_ts, grp, tier) DO UPDATE SET
                    turns=MAX(member_buckets.turns, excluded.turns),
                    input_tokens=MAX(member_buckets.input_tokens, excluded.input_tokens),
                    cache_tokens=MAX(member_buckets.cache_tokens, excluded.cache_tokens),
                    output_tokens=MAX(member_buckets.output_tokens, excluded.output_tokens),
                    weighted_cost=MAX(member_buckets.weighted_cost, excluded.weighted_cost)
                """,
                (rem_dev, int(bts), str(grp), str(tier), int(turns), int(in_tok), int(ca_tok), int(out_tok), float(w_cost)),
            )

        for s in payload.get("snaps") or []:
            if not isinstance(s, list) or len(s) < 7:
                continue
            cap_at, bid, grp, wtype, rem_f, rtime, rts = s[:7]
            self.record_quota_snapshot(
                float(cap_at),
                {
                    str(bid): {
                        "group": str(grp),
                        "window": str(wtype),
                        "remaining_fraction": float(rem_f),
                        "reset_time": str(rtime or ""),
                        "reset_ts": rts,
                    }
                },
                source_device=rem_dev,
            )

        for p in payload.get("pauses") or []:
            if isinstance(p, dict):
                self.merge_pause_row(p)

        for qr in payload.get("requests") or []:
            if isinstance(qr, dict):
                self.merge_quota_request_row(qr)

        now_ts = _now_ts()
        for m in payload.get("messages") or []:
            if not isinstance(m, list) or len(m) < 6:
                continue
            mid, cts, fdev, fname, tdev, body = m[:6]
            mid_s = str(mid or "").strip()
            body_s = str(body or "").strip()[:240]
            fdev_s = str(fdev or "").strip()
            if not mid_s or not body_s or not fdev_s:
                continue
            notified = 1 if fdev_s == local_dev else 0
            cur = self.conn.execute(
                """
                INSERT OR IGNORE INTO partner_messages
                (msg_id, created_at, from_device, from_name, to_device, body, notified)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (mid_s, float(cts or now_ts), fdev_s, str(fname or "Partner")[:24], str(tdev or ""), body_s, notified),
            )
            if fdev_s != local_dev:
                self.conn.execute(
                    """
                    INSERT INTO partner_msg_receipts(msg_id, device_id, delivered_at, seen_at)
                    VALUES (?, ?, ?, 0)
                    ON CONFLICT(msg_id, device_id) DO UPDATE SET
                        delivered_at=CASE WHEN partner_msg_receipts.delivered_at > 0 THEN partner_msg_receipts.delivered_at ELSE excluded.delivered_at END
                    """,
                    (mid_s, local_dev, now_ts),
                )

        for rc in payload.get("receipts") or []:
            if not isinstance(rc, list) or len(rc) < 4:
                continue
            mid_s = str(rc[0] or "").strip()
            dev_s = str(rc[1] or "").strip()
            del_ts = float(rc[2] or 0.0)
            seen_ts = float(rc[3] or 0.0)
            if not mid_s or not dev_s:
                continue
            self.conn.execute(
                """
                INSERT INTO partner_msg_receipts(msg_id, device_id, delivered_at, seen_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(msg_id, device_id) DO UPDATE SET
                    delivered_at=MAX(partner_msg_receipts.delivered_at, excluded.delivered_at),
                    seen_at=MAX(partner_msg_receipts.seen_at, excluded.seen_at)
                """,
                (mid_s, dev_s, del_ts, seen_ts),
            )

        self.conn.commit()
        return True

    def mark_partner_messages_seen(self, msg_ids: list[str]) -> int:
        if not msg_ids:
            return 0
        local_dev = self.get_cfg("device_id")
        now_ts = _now_ts()
        updated = 0
        for mid in msg_ids:
            mid_s = str(mid or "").strip()
            if not mid_s:
                continue
            row = self.conn.execute(
                "SELECT from_device FROM partner_messages WHERE msg_id=?",
                (mid_s,),
            ).fetchone()
            if not row or row["from_device"] == local_dev:
                continue
            prev = self.conn.execute(
                "SELECT seen_at FROM partner_msg_receipts WHERE msg_id=? AND device_id=?",
                (mid_s, local_dev),
            ).fetchone()
            if prev and float(prev["seen_at"] or 0.0) > 0.0:
                continue
            self.conn.execute(
                """
                INSERT INTO partner_msg_receipts(msg_id, device_id, delivered_at, seen_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(msg_id, device_id) DO UPDATE SET
                    delivered_at=CASE WHEN partner_msg_receipts.delivered_at > 0 THEN partner_msg_receipts.delivered_at ELSE excluded.delivered_at END,
                    seen_at=MAX(partner_msg_receipts.seen_at, excluded.seen_at)
                """,
                (mid_s, local_dev, now_ts, now_ts),
            )
            updated += 1
        if updated > 0:
            self.conn.commit()
        return updated

    def send_partner_message(self, body: str, to_device: str = "") -> dict[str, Any]:
        clean = str(body or "").strip()[:240]
        if not clean:
            raise ValueError("Message cannot be empty.")
        msg = {
            "msg_id": uuid.uuid4().hex[:12],
            "created_at": _now_ts(),
            "from_device": self.get_cfg("device_id"),
            "from_name": self.get_cfg("member_name"),
            "to_device": str(to_device or ""),
            "body": clean,
            "notified": 1,
        }
        self.conn.execute(
            """
            INSERT INTO partner_messages(msg_id, created_at, from_device, from_name, to_device, body, notified)
            VALUES (?, ?, ?, ?, ?, ?, 1)
            """,
            (msg["msg_id"], msg["created_at"], msg["from_device"], msg["from_name"], msg["to_device"], msg["body"]),
        )
        self.conn.commit()
        msg["is_local"] = True
        return msg

    def get_recent_partner_messages(self, limit: int = 12) -> list[dict[str, Any]]:
        local_dev = self.get_cfg("device_id")
        rows = self.conn.execute(
            "SELECT msg_id, created_at, from_device, from_name, to_device, body "
            "FROM partner_messages ORDER BY created_at DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["is_local"] = (d["from_device"] == local_dev)
            rc = self.conn.execute(
                """
                SELECT MAX(delivered_at) AS d_at, MAX(seen_at) AS s_at
                FROM partner_msg_receipts
                WHERE msg_id=? AND device_id != ?
                """,
                (d["msg_id"], d["from_device"]),
            ).fetchone()
            d_at = float(rc["d_at"] or 0.0) if rc else 0.0
            s_at = float(rc["s_at"] or 0.0) if rc else 0.0
            d["delivered_at"] = d_at
            d["seen_at"] = s_at
            d["status"] = "seen" if s_at > 0 else ("delivered" if d_at > 0 else "sent")
            out.append(d)
        return out

    def pop_unnotified_partner_messages(self, max_age_secs: float = 3600.0) -> list[dict[str, Any]]:
        local_dev = self.get_cfg("device_id")
        rows = self.conn.execute(
            "SELECT msg_id, created_at, from_device, from_name, to_device, body "
            "FROM partner_messages WHERE from_device != ? AND notified = 0 ORDER BY created_at ASC",
            (local_dev,),
        ).fetchall()
        if not rows:
            return []
        ids = [(r["msg_id"],) for r in rows]
        self.conn.executemany("UPDATE partner_messages SET notified = 1 WHERE msg_id = ?", ids)
        self.conn.commit()
        cutoff = _now_ts() - max_age_secs
        return [dict(r) for r in rows if float(r["created_at"]) >= cutoff]

    def set_pause_state(self, target_device_id: str, bucket_id: str, paused: bool, reason: str = "") -> dict[str, Any]:
        snap = self.conn.execute(
            "SELECT reset_time, reset_ts FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
            (bucket_id,),
        ).fetchone()
        if snap:
            rtime = str(snap["reset_time"] or "")
            rts = snap["reset_ts"]
        else:
            rtime = ""
            rts = _now_ts() + WINDOW_SECONDS.get("weekly" if "weekly" in bucket_id else "5h", 18000)
        base_pct = 0.0
        base_turns = 0
        if paused:
            win = self.compute_window_attribution(bucket_id)
            if win.get("available"):
                for m in win.get("members") or []:
                    if m["device_id"] == str(target_device_id):
                        base_pct = float(m.get("used_pct") or 0.0)
                        base_turns = int(m.get("turns") or 0)
                        break
        row = {
            "target_device_id": str(target_device_id),
            "bucket_id": str(bucket_id),
            "reset_time": rtime,
            "reset_ts": float(rts) if rts is not None else None,
            "paused": 1 if paused else 0,
            "reason": str(reason or "")[:160],
            "set_by_device": self.get_cfg("device_id"),
            "set_by_name": self.get_cfg("member_name"),
            "updated_at": _now_ts(),
            "baseline_pct": round(base_pct, 2),
            "baseline_turns": base_turns,
        }
        self.merge_pause_row(row)
        self.conn.commit()
        return row

    def merge_pause_row(self, row: dict[str, Any]) -> None:
        tid = str(row.get("target_device_id") or "")
        bid = str(row.get("bucket_id") or "")
        if not tid or not bid:
            return
        self.conn.execute(
            """
            INSERT INTO pause_states
            (target_device_id, bucket_id, reset_time, reset_ts, paused, reason,
             set_by_device, set_by_name, updated_at, baseline_pct, baseline_turns)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(target_device_id, bucket_id) DO UPDATE SET
                reset_time=excluded.reset_time,
                reset_ts=excluded.reset_ts,
                paused=excluded.paused,
                reason=excluded.reason,
                set_by_device=excluded.set_by_device,
                set_by_name=excluded.set_by_name,
                updated_at=excluded.updated_at,
                baseline_pct=excluded.baseline_pct,
                baseline_turns=excluded.baseline_turns
            WHERE excluded.updated_at >= pause_states.updated_at
            """,
            (
                tid,
                bid,
                str(row.get("reset_time") or ""),
                float(row["reset_ts"]) if row.get("reset_ts") is not None else None,
                1 if int(row.get("paused") or 0) else 0,
                str(row.get("reason") or "")[:160],
                str(row.get("set_by_device") or ""),
                str(row.get("set_by_name") or "Partner")[:24],
                float(row.get("updated_at") or _now_ts()),
                float(row.get("baseline_pct") or 0.0),
                int(row.get("baseline_turns") or 0),
            ),
        )

    def create_quota_request(self, bucket_id: str, note: str = "") -> dict[str, Any]:
        snap = self.conn.execute(
            "SELECT reset_time, reset_ts FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
            (bucket_id,),
        ).fetchone()
        rtime = str(snap["reset_time"] or "") if snap else ""
        rts = float(snap["reset_ts"]) if (snap and snap["reset_ts"] is not None) else (_now_ts() + WINDOW_SECONDS.get("weekly" if "weekly" in bucket_id else "5h", 18000))
        now = _now_ts()
        row = {
            "req_id": uuid.uuid4().hex[:12],
            "requester_device_id": self.get_cfg("device_id"),
            "requester_name": self.get_cfg("member_name"),
            "bucket_id": str(bucket_id),
            "reset_time": rtime,
            "reset_ts": rts,
            "note": str(note or "").strip()[:160],
            "status": "pending",
            "granted_extra_pct": 0.0,
            "decided_by_device": "",
            "decided_by_name": "",
            "created_at": now,
            "updated_at": now,
        }
        self.merge_quota_request_row(row)
        self.conn.commit()
        return row

    def merge_quota_request_row(self, row: dict[str, Any]) -> None:
        rid = str(row.get("req_id") or "").strip()
        if not rid:
            return
        self.conn.execute(
            """
            INSERT INTO quota_requests
            (req_id, requester_device_id, requester_name, bucket_id, reset_time, reset_ts,
             note, status, granted_extra_pct, decided_by_device, decided_by_name, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(req_id) DO UPDATE SET
                status=excluded.status,
                granted_extra_pct=excluded.granted_extra_pct,
                decided_by_device=excluded.decided_by_device,
                decided_by_name=excluded.decided_by_name,
                updated_at=excluded.updated_at
            WHERE excluded.updated_at >= quota_requests.updated_at
            """,
            (
                rid,
                str(row.get("requester_device_id") or ""),
                str(row.get("requester_name") or "Partner")[:24],
                str(row.get("bucket_id") or "gemini-5h"),
                str(row.get("reset_time") or ""),
                float(row["reset_ts"]) if row.get("reset_ts") is not None else None,
                str(row.get("note") or "")[:160],
                str(row.get("status") or "pending")[:20],
                float(row.get("granted_extra_pct") or 0.0),
                str(row.get("decided_by_device") or ""),
                str(row.get("decided_by_name") or "")[:24],
                float(row.get("created_at") or _now_ts()),
                float(row.get("updated_at") or _now_ts()),
            ),
        )

    def decide_quota_request(self, req_id: str, decision: str) -> dict[str, Any]:
        row = self.conn.execute("SELECT * FROM quota_requests WHERE req_id=?", (str(req_id),)).fetchone()
        if not row:
            raise ValueError("Quota request not found.")
        dec = str(decision or "").strip().lower()
        if dec not in ("approved_15", "approved_reset", "denied"):
            raise ValueError("Invalid decision.")
        extra = 15.0 if dec == "approved_15" else (100.0 if dec == "approved_reset" else 0.0)
        now = _now_ts()
        updated = dict(row)
        updated["status"] = dec
        updated["granted_extra_pct"] = extra
        updated["decided_by_device"] = self.get_cfg("device_id")
        updated["decided_by_name"] = self.get_cfg("member_name")
        updated["updated_at"] = max(now, float(row["updated_at"]) + 0.01)
        self.merge_quota_request_row(updated)
        if dec in ("approved_15", "approved_reset"):
            reason = "Approved +15% extra quota" if dec == "approved_15" else "Approved until quota reset"
            self.set_pause_state(updated["requester_device_id"], updated["bucket_id"], False, reason)
        self.conn.commit()
        return updated

    def get_granted_extra_pct(self, device_id: str, bucket_id: str, reset_time: str) -> float:
        row = self.conn.execute(
            """
            SELECT SUM(granted_extra_pct) AS s
            FROM quota_requests
            WHERE requester_device_id=? AND bucket_id=? AND reset_time=?
              AND status IN ('approved_15', 'approved_reset')
            """,
            (str(device_id), str(bucket_id), str(reset_time or "")),
        ).fetchone()
        return float(row["s"] or 0.0) if row else 0.0

    def get_active_quota_requests(self) -> list[dict[str, Any]]:
        now = _now_ts()
        local_dev = self.get_cfg("device_id")
        latest_resets = {}
        for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
            sr = self.conn.execute(
                "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
                (bid,),
            ).fetchone()
            if sr and sr["reset_time"]:
                latest_resets[bid] = str(sr["reset_time"])
        rows = self.conn.execute(
            "SELECT * FROM quota_requests WHERE created_at >= ? ORDER BY updated_at DESC LIMIT 12",
            (now - 86400.0,),
        ).fetchall()
        out = []
        for r in rows:
            rts = r["reset_ts"]
            if rts is not None and now >= float(rts):
                continue
            rtime = str(r["reset_time"] or "")
            lat_rt = latest_resets.get(r["bucket_id"], "")
            if rtime and lat_rt and lat_rt != rtime:
                continue
            d = dict(r)
            d["is_local_requester"] = (d["requester_device_id"] == local_dev)
            out.append(d)
        return out

    def get_active_pauses(self) -> list[dict[str, Any]]:
        now = _now_ts()
        local_dev = self.get_cfg("device_id")
        devices = {r["device_id"]: r["name"] for r in self.conn.execute("SELECT device_id, name FROM devices").fetchall()}
        latest_resets = {}
        for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
            sr = self.conn.execute(
                "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
                (bid,),
            ).fetchone()
            if sr and sr["reset_time"]:
                latest_resets[bid] = str(sr["reset_time"])
        rows = self.conn.execute("SELECT * FROM pause_states WHERE paused=1 ORDER BY updated_at DESC").fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            rts = r["reset_ts"]
            if rts is not None and now >= float(rts):
                continue
            rtime = str(r["reset_time"] or "")
            lat_rt = latest_resets.get(r["bucket_id"], "")
            if rtime and lat_rt and lat_rt != rtime:
                continue
            d = dict(r)
            d["target_name"] = devices.get(d["target_device_id"], d["target_device_id"][:8])
            d["is_local_target"] = (d["target_device_id"] == local_dev)
            out.append(d)
        return out

    def record_alert_once(self, alert_key: str, kind: str, title: str, body: str) -> bool:
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO alerts_log(alert_key, created_at, kind, title, body, dismissed) VALUES (?, ?, ?, ?, ?, 0)",
            (str(alert_key), _now_ts(), str(kind)[:24], str(title)[:120], str(body)[:280]),
        )
        self.conn.commit()
        return cur.rowcount > 0

    def get_recent_alerts(self, limit: int = 10) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            "SELECT alert_key, created_at, kind, title, body FROM alerts_log WHERE dismissed=0 ORDER BY created_at DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
        return [dict(r) for r in rows]

    def dismiss_alert(self, alert_key: str) -> None:
        self.conn.execute("UPDATE alerts_log SET dismissed=1 WHERE alert_key=?", (str(alert_key),))
        self.conn.commit()

    def _member_costs_in_range(self, grp: str, t0: float, t1: float) -> dict[str, dict[str, Any]]:
        """Sum cost-weighted token usage per device_id overlapping [t0, t1] (weighted by overlap)."""
        if t1 <= t0:
            t1 = t0 + 1.0
        b0 = _bucket_start(t0)
        b1 = _bucket_start(t1)
        rows = self.conn.execute(
            """
            SELECT device_id, bucket_ts, tier, turns, input_tokens, cache_tokens, output_tokens, weighted_cost
            FROM member_buckets
            WHERE grp=? AND bucket_ts >= ? AND bucket_ts <= ?
            """,
            (grp, b0, b1),
        ).fetchall()
        by_dev: dict[str, dict[str, Any]] = {}
        for r in rows:
            bts = float(r["bucket_ts"])
            ov = min(t1, bts + BUCKET_SECS) - max(t0, bts)
            if ov <= 0.0:
                continue
            frac = min(1.0, ov / BUCKET_SECS)
            did = r["device_id"]
            entry = by_dev.setdefault(
                did,
                {"cost": 0.0, "turns": 0, "input_tokens": 0, "cache_tokens": 0, "output_tokens": 0, "tiers": {}},
            )
            entry["cost"] += float(r["weighted_cost"] or 0.0) * frac
            if frac < 0.999:
                entry["turns"] += int(round(int(r["turns"] or 0) * frac))
                entry["input_tokens"] += int(round(int(r["input_tokens"] or 0) * frac))
                entry["cache_tokens"] += int(round(int(r["cache_tokens"] or 0) * frac))
                entry["output_tokens"] += int(round(int(r["output_tokens"] or 0) * frac))
            else:
                entry["turns"] += int(r["turns"] or 0)
                entry["input_tokens"] += int(r["input_tokens"] or 0)
                entry["cache_tokens"] += int(r["cache_tokens"] or 0)
                entry["output_tokens"] += int(r["output_tokens"] or 0)
            entry["tiers"][r["tier"]] = entry["tiers"].get(r["tier"], 0.0) + float(r["weighted_cost"] or 0.0) * frac
        return by_dev

    def _calibrated_pct_per_cost(
        self,
        bucket_id: str,
        grp: str,
        devices: dict[str, dict[str, Any]],
        max_ts: float,
    ) -> float | None:
        """Estimate % of quota burned per unit weighted_cost using only fully-synced intervals."""
        cutoff = max_ts - 7 * 86400.0
        rows = self.conn.execute(
            """
            SELECT captured_at, window_type, remaining_fraction, reset_time, reset_ts
            FROM quota_snapshots
            WHERE bucket_id=? AND captured_at >= ? AND captured_at <= ?
            ORDER BY reset_time ASC, captured_at ASC
            """,
            (bucket_id, cutoff, max_ts),
        ).fetchall()
        if not rows:
            return None

        remote_devs = [d for d in devices.values() if not d.get("is_local")]

        def all_remotes_synced(ts_end: float) -> bool:
            return all(float(d.get("last_seen") or 0.0) >= ts_end - 90.0 for d in remote_devs)

        by_reset: dict[str, list[sqlite3.Row]] = defaultdict(list)
        for r in rows:
            by_reset[str(r["reset_time"] or "")].append(r)

        sum_pct = 0.0
        sum_cost = 0.0
        for rsnaps in by_reset.values():
            wtype = rsnaps[0]["window_type"]
            win_len = WINDOW_SECONDS.get(wtype, 5 * 3600)
            first_ts = float(rsnaps[0]["captured_at"])
            first_rem = float(rsnaps[0]["remaining_fraction"])
            reset_ts = rsnaps[-1]["reset_ts"]
            win_start = (float(reset_ts) - win_len) if reset_ts else (first_ts - win_len)

            init_drop = max(0.0, (1.0 - first_rem) * 100.0)
            if init_drop >= 0.5 and all_remotes_synced(first_ts):
                init_costs = self._member_costs_in_range(grp, win_start, first_ts)
                tot_c = sum(v["cost"] for v in init_costs.values())
                if tot_c >= 50_000.0:
                    sum_pct += init_drop
                    sum_cost += tot_c

            prev_ts = first_ts
            prev_rem = first_rem
            for s in rsnaps[1:]:
                cur_ts = float(s["captured_at"])
                cur_rem = float(s["remaining_fraction"])
                delta_pct = (prev_rem - cur_rem) * 100.0
                if delta_pct >= 0.5 and all_remotes_synced(cur_ts):
                    costs = self._member_costs_in_range(grp, prev_ts, cur_ts)
                    tot_c = sum(v["cost"] for v in costs.values())
                    if tot_c >= 50_000.0:
                        sum_pct += delta_pct
                        sum_cost += tot_c
                prev_ts = cur_ts
                prev_rem = cur_rem

        if sum_cost >= 50_000.0 and sum_pct > 0.0:
            return sum_pct / sum_cost
        return None

    def compute_window_attribution(
        self,
        bucket_id: str,
        reset_time: str | None = None,
        as_of_ts: float | None = None,
    ) -> dict[str, Any]:
        """Attribute total % used in a specific quota window across all synced devices."""
        if reset_time is None:
            if as_of_ts is not None:
                latest = self.conn.execute(
                    "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? AND captured_at <= ? ORDER BY captured_at DESC LIMIT 1",
                    (bucket_id, float(as_of_ts)),
                ).fetchone()
            else:
                latest = self.conn.execute(
                    "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
                    (bucket_id,),
                ).fetchone()
            if not latest:
                return {"bucket_id": bucket_id, "available": False}
            reset_time = latest["reset_time"]

        if as_of_ts is not None:
            snaps = self.conn.execute(
                """
                SELECT captured_at, grp, window_type, remaining_fraction, reset_time, reset_ts
                FROM quota_snapshots
                WHERE bucket_id=? AND reset_time=? AND captured_at <= ?
                ORDER BY captured_at ASC
                """,
                (bucket_id, reset_time, float(as_of_ts)),
            ).fetchall()
        else:
            snaps = self.conn.execute(
                """
                SELECT captured_at, grp, window_type, remaining_fraction, reset_time, reset_ts
                FROM quota_snapshots
                WHERE bucket_id=? AND reset_time=?
                ORDER BY captured_at ASC
                """,
                (bucket_id, reset_time),
            ).fetchall()
        if not snaps:
            return {"bucket_id": bucket_id, "available": False}

        grp = snaps[0]["grp"]
        wtype = snaps[0]["window_type"]
        win_len = WINDOW_SECONDS.get(wtype, 5 * 3600)
        last_snap = snaps[-1]
        last_cap_ts = float(last_snap["captured_at"])
        reset_ts = last_snap["reset_ts"]
        win_start = (float(reset_ts) - win_len) if reset_ts else (float(snaps[0]["captured_at"]) - win_len)
        win_end = float(reset_ts) if reset_ts else last_cap_ts

        devices = {
            r["device_id"]: dict(r)
            for r in self.conn.execute("SELECT * FROM devices ORDER BY is_local DESC, name ASC").fetchall()
        }
        calib_rate = self._calibrated_pct_per_cost(bucket_id, grp, devices, last_cap_ts)

        def has_stale_missing_peer(cur_ts: float, interval_costs: dict[str, Any]) -> bool:
            for d in devices.values():
                if d.get("is_local"):
                    continue
                if float(d.get("last_seen") or 0.0) < cur_ts - 90.0 and d["device_id"] not in interval_costs:
                    return True
            return False

        pct_by_dev: dict[str, float] = defaultdict(float)
        unattributed_pct = 0.0

        def attribute_interval(delta_pct: float, cur_ts: float, costs: dict[str, Any]) -> None:
            nonlocal unattributed_pct
            tot_c = sum(v["cost"] for v in costs.values())
            if tot_c <= 0:
                unattributed_pct += delta_pct
                return
            if calib_rate is not None and has_stale_missing_peer(cur_ts, costs):
                expected_pct = tot_c * calib_rate
                if delta_pct > expected_pct * 1.25:
                    for did, v in costs.items():
                        pct_by_dev[did] += expected_pct * (v["cost"] / tot_c)
                    unattributed_pct += delta_pct - expected_pct
                    return
            for did, v in costs.items():
                pct_by_dev[did] += delta_pct * (v["cost"] / tot_c)

        # 1. Attribute initial consumption prior to first snapshot in this window
        first_rem = float(snaps[0]["remaining_fraction"])
        first_ts = float(snaps[0]["captured_at"])
        first_used_pct = max(0.0, (1.0 - first_rem) * 100.0)
        if first_used_pct > 0.001:
            init_costs = self._member_costs_in_range(grp, win_start, first_ts)
            attribute_interval(first_used_pct, first_ts, init_costs)

        # 2. Attribute every observed delta between consecutive snapshots
        prev_rem = first_rem
        prev_ts = first_ts
        for s in snaps[1:]:
            cur_rem = float(s["remaining_fraction"])
            cur_ts = float(s["captured_at"])
            delta_pct = (prev_rem - cur_rem) * 100.0
            if delta_pct > 0.001:
                costs = self._member_costs_in_range(grp, prev_ts, cur_ts)
                attribute_interval(delta_pct, cur_ts, costs)
            prev_rem = cur_rem
            prev_ts = cur_ts

        full_stats = self._member_costs_in_range(grp, win_start, max(win_end, last_cap_ts))
        total_used_pct = max(0.0, (1.0 - float(last_snap["remaining_fraction"])) * 100.0)

        attr_sum = sum(pct_by_dev.values()) + unattributed_pct
        if attr_sum > 1e-6 and abs(attr_sum - total_used_pct) > 0.01:
            scale = total_used_pct / attr_sum
            for did in list(pct_by_dev.keys()):
                pct_by_dev[did] *= scale
            unattributed_pct *= scale

        all_dids = list(devices.keys())
        for did in list(pct_by_dev.keys()) + list(full_stats.keys()):
            if did not in devices:
                all_dids.append(did)

        members_out = []
        for did in all_dids:
            dev = devices.get(did, {"device_id": did, "name": did[:8], "color": "#ff6ec7", "is_local": 0, "last_seen": 0, "last_active": 0})
            st = full_stats.get(did, {"cost": 0.0, "turns": 0, "input_tokens": 0, "cache_tokens": 0, "output_tokens": 0, "tiers": {}})
            used_p = round(pct_by_dev.get(did, 0.0), 2)
            share_p = round((used_p / total_used_pct) * 100.0, 1) if total_used_pct > 0.01 else 0.0
            top_tiers = sorted(st["tiers"].items(), key=lambda kv: -kv[1])[:3]
            members_out.append({
                "device_id": did,
                "name": dev["name"],
                "color": dev["color"],
                "is_local": bool(dev["is_local"]),
                "ignoring_local": bool(dev.get("ignoring_local")),
                "last_seen": dev["last_seen"],
                "last_active": dev["last_active"],
                "used_pct": used_p,
                "share_pct": share_p,
                "turns": st["turns"],
                "input_tokens": st["input_tokens"],
                "cache_tokens": st["cache_tokens"],
                "output_tokens": st["output_tokens"],
                "weighted_cost": round(st["cost"], 1),
                "top_models": [t[0] for t in top_tiers],
            })

        stale_peers = [
            {
                "device_id": d["device_id"],
                "name": d["name"],
                "last_seen": d["last_seen"],
            }
            for d in devices.values()
            if not d.get("is_local") and float(d.get("last_seen") or 0.0) < last_cap_ts - 90.0
        ]

        return {
            "bucket_id": bucket_id,
            "available": True,
            "group": grp,
            "window": wtype,
            "reset_time": reset_time,
            "reset_ts": reset_ts,
            "window_start": win_start,
            "last_checked": last_cap_ts,
            "remaining_pct": round(float(last_snap["remaining_fraction"]) * 100.0, 2),
            "used_pct": round(total_used_pct, 2),
            "unattributed_pct": round(unattributed_pct, 2),
            "calibrated_pct_per_1m": round(calib_rate * 1_000_000.0, 2) if calib_rate is not None else None,
            "stale_peers": stale_peers,
            "members": members_out,
        }

    def get_timeline(self, grp: str = "gemini", hours: int = 5) -> dict[str, Any]:
        """Return bucketed activity series per device for the last N hours."""
        now = _now_ts()
        step = 900 if hours <= 6 else (3600 if hours <= 48 else 6 * 3600)
        start = int((now - hours * 3600) // step) * step
        end = int(now // step) * step + step
        slots = list(range(start, end, step))
        slot_idx = {ts: i for i, ts in enumerate(slots)}

        devices = [dict(r) for r in self.conn.execute("SELECT * FROM devices ORDER BY is_local DESC, name ASC").fetchall()]
        series = {d["device_id"]: [0.0] * len(slots) for d in devices}

        rows = self.conn.execute(
            "SELECT device_id, bucket_ts, SUM(weighted_cost) AS w FROM member_buckets "
            "WHERE grp=? AND bucket_ts >= ? GROUP BY device_id, bucket_ts",
            (grp, start),
        ).fetchall()
        for r in rows:
            did = r["device_id"]
            if did not in series:
                continue
            s_ts = int(int(r["bucket_ts"]) // step) * step
            idx = slot_idx.get(s_ts)
            if idx is not None:
                series[did][idx] += float(r["w"] or 0.0)

        return {
            "group": grp,
            "hours": hours,
            "step_secs": step,
            "slots": slots,
            "members": [
                {"device_id": d["device_id"], "name": d["name"], "color": d["color"], "is_local": bool(d["is_local"]), "values": [round(v, 1) for v in series[d["device_id"]]]}
                for d in devices
            ],
        }

    def get_window_history(self, limit: int = 20) -> list[dict[str, Any]]:
        """Return attributed summaries of current and past reset windows."""
        rows = self.conn.execute(
            """
            SELECT bucket_id, reset_time, MAX(captured_at) AS last_cap
            FROM quota_snapshots
            WHERE reset_time != ''
            GROUP BY bucket_id, reset_time
            ORDER BY last_cap DESC
            LIMIT ?
            """,
            (limit,),
        ).fetchall()
        out = []
        for r in rows:
            attr = self.compute_window_attribution(r["bucket_id"], r["reset_time"])
            if attr.get("available"):
                out.append(attr)
        return out

    def get_daily_summary(self, date_str: str | None = None) -> dict[str, Any]:
        """Compute local calendar day (YYYY-MM-DD) usage summary across all synced members."""
        if date_str:
            day_dt = datetime.strptime(date_str, "%Y-%m-%d").astimezone()
        else:
            now_dt = datetime.now().astimezone()
            day_dt = now_dt.replace(hour=0, minute=0, second=0, microsecond=0)
            date_str = day_dt.strftime("%Y-%m-%d")
        t0 = day_dt.timestamp()
        t1 = (day_dt + timedelta(days=1)).timestamp()

        rows = self.conn.execute(
            """
            SELECT device_id, bucket_ts, grp, tier, turns, input_tokens, cache_tokens, output_tokens, weighted_cost
            FROM member_buckets
            WHERE bucket_ts >= ? AND bucket_ts < ?
            ORDER BY bucket_ts ASC
            """,
            (int(t0), int(t1)),
        ).fetchall()

        devices = {
            r["device_id"]: dict(r)
            for r in self.conn.execute("SELECT * FROM devices ORDER BY is_local DESC, name ASC").fetchall()
        }
        by_dev: dict[str, dict[str, Any]] = {}
        hourly: dict[int, dict[str, dict[str, Any]]] = defaultdict(dict)
        total_cost = 0.0
        total_turns = 0

        for r in rows:
            did = r["device_id"]
            cost = float(r["weighted_cost"] or 0.0)
            turns = int(r["turns"] or 0)
            total_cost += cost
            total_turns += turns
            entry = by_dev.setdefault(
                did,
                {"cost": 0.0, "turns": 0, "input_tokens": 0, "cache_tokens": 0, "output_tokens": 0, "tiers": {}},
            )
            entry["cost"] += cost
            entry["turns"] += turns
            entry["input_tokens"] += int(r["input_tokens"] or 0)
            entry["cache_tokens"] += int(r["cache_tokens"] or 0)
            entry["output_tokens"] += int(r["output_tokens"] or 0)
            entry["tiers"][r["tier"]] = entry["tiers"].get(r["tier"], 0.0) + cost

            hr = datetime.fromtimestamp(float(r["bucket_ts"])).astimezone().hour
            h_ent = hourly[hr].setdefault(did, {"turns": 0, "cost": 0.0})
            h_ent["turns"] += turns
            h_ent["cost"] += cost

        all_dids = list(devices.keys())
        for did in by_dev:
            if did not in devices:
                all_dids.append(did)

        members_out = []
        for did in all_dids:
            dev = devices.get(did, {"device_id": did, "name": did[:8], "color": "#ff6ec7", "is_local": 0})
            st = by_dev.get(did, {"cost": 0.0, "turns": 0, "input_tokens": 0, "cache_tokens": 0, "output_tokens": 0, "tiers": {}})
            share = round((st["cost"] / total_cost) * 100.0, 1) if total_cost > 0 else 0.0
            top_tiers = [t[0] for t in sorted(st["tiers"].items(), key=lambda kv: -kv[1])[:3]]
            members_out.append({
                "device_id": did,
                "name": dev["name"],
                "color": dev["color"],
                "is_local": bool(dev["is_local"]),
                "share_pct": share,
                "turns": st["turns"],
                "input_tokens": st["input_tokens"],
                "cache_tokens": st["cache_tokens"],
                "output_tokens": st["output_tokens"],
                "weighted_cost": round(st["cost"], 1),
                "top_models": top_tiers,
            })

        hourly_rows = []
        for hr in sorted(hourly.keys()):
            hr_cost = sum(v["cost"] for v in hourly[hr].values())
            hourly_rows.append({
                "hour": hr,
                "label": f"{hr:02d}:00",
                "total_turns": sum(v["turns"] for v in hourly[hr].values()),
                "members": [
                    {
                        "name": devices.get(did, {}).get("name", did[:8]),
                        "color": devices.get(did, {}).get("color", "#ff6ec7"),
                        "turns": v["turns"],
                        "share_pct": round((v["cost"] / hr_cost) * 100.0, 1) if hr_cost > 0 else 0.0,
                    }
                    for did, v in sorted(hourly[hr].items(), key=lambda kv: -kv[1]["cost"])
                ],
            })

        return {
            "date": date_str,
            "total_turns": total_turns,
            "total_weighted_cost": round(total_cost, 1),
            "members": members_out,
            "hourly": hourly_rows,
            "windows": {
                bid: self.compute_window_attribution(bid, as_of_ts=(t1 if t1 < _now_ts() else None))
                for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly")
            },
            "hotspots": self._build_conversation_hotspots(t0, t1, limit=5),
            "model_breakdown": self._model_breakdown_in_range(t0, t1),
            "burn_rates": self._compute_burn_rates(t1 if t1 < _now_ts() else _now_ts()),
            "alerts": [
                dict(r)
                for r in self.conn.execute(
                    "SELECT alert_key, created_at, kind, title, body FROM alerts_log "
                    "WHERE created_at >= ? AND created_at < ? ORDER BY created_at DESC LIMIT 8",
                    (t0, t1),
                ).fetchall()
            ],
        }

    def _model_breakdown_in_range(self, t0: float, t1: float) -> list[dict[str, Any]]:
        rows = self.conn.execute(
            """
            SELECT model, tier, grp, COUNT(*) AS turns,
                   SUM(input_tokens) AS in_tok,
                   SUM(cache_tokens) AS ca_tok,
                   SUM(output_tokens) AS out_tok,
                   SUM(weighted_cost) AS wc
            FROM local_turns
            WHERE ts >= ? AND ts < ?
            GROUP BY model, tier, grp
            ORDER BY wc DESC
            """,
            (t0, t1),
        ).fetchall()
        tot_wc = sum(float(r["wc"] or 0.0) for r in rows)
        out = []
        for r in rows:
            wc = float(r["wc"] or 0.0)
            out.append({
                "model": r["model"],
                "tier": r["tier"],
                "group": r["grp"],
                "turns": int(r["turns"] or 0),
                "input_tokens": int(r["in_tok"] or 0),
                "cache_tokens": int(r["ca_tok"] or 0),
                "output_tokens": int(r["out_tok"] or 0),
                "weighted_cost": round(wc, 1),
                "share_pct": round((wc / tot_wc) * 100.0, 1) if tot_wc > 0 else 0.0,
            })
        return out

    def _compute_burn_rates(self, as_of_ts: float | None = None) -> dict[str, Any]:
        ref_ts = float(as_of_ts) if as_of_ts is not None else _now_ts()
        out: dict[str, Any] = {}
        for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly"):
            latest = self.conn.execute(
                "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? AND captured_at <= ? "
                "ORDER BY captured_at DESC LIMIT 1",
                (bid, ref_ts),
            ).fetchone()
            if not latest:
                out[bid] = {"available": False}
                continue
            rtime = latest["reset_time"]
            snaps = self.conn.execute(
                """
                SELECT captured_at, grp, window_type, remaining_fraction, reset_ts
                FROM quota_snapshots
                WHERE bucket_id=? AND reset_time=? AND captured_at <= ?
                ORDER BY captured_at ASC
                """,
                (bid, rtime, ref_ts),
            ).fetchall()
            if not snaps:
                out[bid] = {"available": False}
                continue
            first_s = snaps[0]
            last_s = snaps[-1]
            grp = first_s["grp"]
            wtype = first_s["window_type"]
            win_len = WINDOW_SECONDS.get(wtype, 5 * 3600)
            last_ts = float(last_s["captured_at"])
            last_rem = float(last_s["remaining_fraction"])
            rem_pct = round(last_rem * 100.0, 2)
            used_pct = max(0.0, (1.0 - last_rem) * 100.0)
            reset_ts = last_s["reset_ts"]
            win_start = (float(reset_ts) - win_len) if reset_ts else (float(first_s["captured_at"]) - win_len)

            span_s = last_ts - float(first_s["captured_at"])
            if len(snaps) >= 2 and span_s >= 60.0:
                drop_pct = max(0.0, (float(first_s["remaining_fraction"]) - last_rem) * 100.0)
                pct_per_hour = drop_pct / (span_s / 3600.0)
            else:
                elapsed_s = max(300.0, last_ts - win_start)
                pct_per_hour = used_pct / (elapsed_s / 3600.0)

            est_hours_left = round(rem_pct / pct_per_hour, 1) if pct_per_hour > 0.05 else None

            cutoff_15m = last_ts - 900.0
            recent_15m_drop_pct = 0.0
            older_15m = [s for s in snaps if float(s["captured_at"]) >= cutoff_15m]
            if len(older_15m) >= 2:
                max_rem_15m = max(float(s["remaining_fraction"]) for s in older_15m)
                recent_15m_drop_pct = max(0.0, (max_rem_15m - last_rem) * 100.0)

            cost_row = self.conn.execute(
                "SELECT SUM(weighted_cost) AS wc FROM member_buckets WHERE grp=? AND bucket_ts >= ? AND bucket_ts <= ?",
                (grp, _bucket_start(win_start), _bucket_start(last_ts)),
            ).fetchone()
            total_cost = float(cost_row["wc"] or 0.0) if cost_row else 0.0
            pct_per_1m_cost = (
                round(used_pct / (total_cost / 1_000_000.0), 3)
                if total_cost >= 100_000.0 and used_pct > 0.1
                else None
            )

            out[bid] = {
                "available": True,
                "remaining_pct": rem_pct,
                "used_pct": round(used_pct, 2),
                "pct_per_hour": round(pct_per_hour, 2),
                "est_hours_left": est_hours_left,
                "recent_15m_drop_pct": round(recent_15m_drop_pct, 2),
                "pct_per_1m_cost": pct_per_1m_cost,
            }
        return out

    def _build_conversation_hotspots(
        self,
        t0: float,
        t1: float,
        limit: int = 6,
        titles: dict[str, dict[str, Any]] | None = None,
    ) -> list[dict[str, Any]]:
        title_map = titles if titles is not None else {}
        rows = self.conn.execute(
            """
            SELECT l.conv_id,
                   COUNT(*) AS turns,
                   MAX(l.input_tokens + l.cache_tokens) AS peak_ctx,
                   SUM(l.input_tokens) AS in_tok,
                   SUM(l.cache_tokens) AS ca_tok,
                   SUM(l.output_tokens) AS out_tok,
                   SUM(l.weighted_cost) AS wc,
                   MIN(l.ts) AS first_ts,
                   MAX(l.ts) AS last_ts,
                   COALESCE(c.user_msgs, 0) AS user_msgs,
                   COALESCE(c.error_steps, 0) AS error_steps
            FROM local_turns l
            LEFT JOIN conv_stats c ON c.conv_id = l.conv_id
            WHERE l.ts >= ? AND l.ts < ?
            GROUP BY l.conv_id
            ORDER BY wc DESC
            """,
            (t0, t1),
        ).fetchall()
        if not rows:
            return []
        tot_wc = sum(float(r["wc"] or 0.0) for r in rows)
        out: list[dict[str, Any]] = []
        recent_cutoff = t1 - 600.0
        for r in rows[:limit]:
            cid = r["conv_id"]
            turns = int(r["turns"] or 0)
            peak_ctx = int(r["peak_ctx"] or 0)
            in_tok = int(r["in_tok"] or 0)
            ca_tok = int(r["ca_tok"] or 0)
            out_tok = int(r["out_tok"] or 0)
            wc = float(r["wc"] or 0.0)
            user_msgs = int(r["user_msgs"] or 0)
            error_steps = int(r["error_steps"] or 0)

            tot_t_row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM local_turns WHERE conv_id=?",
                (cid,),
            ).fetchone()
            total_turns = int(tot_t_row["c"] or turns) if tot_t_row else turns

            top_m_row = self.conn.execute(
                "SELECT model, SUM(weighted_cost) AS mwc FROM local_turns "
                "WHERE conv_id=? AND ts >= ? AND ts < ? GROUP BY model ORDER BY mwc DESC LIMIT 1",
                (cid, t0, t1),
            ).fetchone()
            top_model = str(top_m_row["model"]) if top_m_row else ""

            t10_row = self.conn.execute(
                "SELECT COUNT(*) AS c FROM local_turns WHERE conv_id=? AND ts >= ? AND ts < ?",
                (cid, recent_cutoff, t1),
            ).fetchone()
            turns_10m = int(t10_row["c"] or 0) if t10_row else 0

            # Always divide all-time total_turns by all-time user_msgs (never mix 24h vs all-time)
            turn_ratio = round(total_turns / user_msgs, 1) if user_msgs > 0 else None
            denom = in_tok + ca_tok
            cache_hit_pct = round((ca_tok / denom) * 100.0, 1) if denom > 0 else 0.0
            share_pct = round((wc / tot_wc) * 100.0, 1) if tot_wc > 0 else 0.0

            flags: list[str] = []
            if peak_ctx >= 500_000:
                flags.append("critical_ctx")
            elif peak_ctx >= 350_000 or (peak_ctx >= 250_000 and cache_hit_pct < 60.0 and total_turns >= 5):
                flags.append("high_ctx")
            if turns_10m >= 40 or (turn_ratio is not None and turn_ratio >= 25.0 and total_turns >= 25):
                flags.append("tool_loop")
            if error_steps >= 10 and peak_ctx >= 100_000:
                flags.append("error_churn")
            if cache_hit_pct < 50.0 and peak_ctx >= 100_000 and turns >= 5:
                flags.append("cache_miss")
            m_low = top_model.lower()
            if any(k in m_low for k in ("neon-high", "neon-xhigh", "opus")) and turns >= 20:
                flags.append("heavy_model")

            t_meta = title_map.get(cid) or {}
            out.append({
                "conv_id": cid,
                "short_id": cid[:8],
                "title": str(t_meta.get("title") or ""),
                "not_fully_idle": bool(t_meta.get("not_fully_idle")),
                "turns": turns,
                "total_turns": total_turns,
                "user_msgs": user_msgs,
                "turn_ratio": turn_ratio,
                "peak_ctx": peak_ctx,
                "input_tokens": in_tok,
                "cache_tokens": ca_tok,
                "output_tokens": out_tok,
                "cache_hit_pct": cache_hit_pct,
                "error_steps": error_steps,
                "weighted_cost": round(wc, 1),
                "share_pct": share_pct,
                "top_model": top_model,
                "turns_last_10m": turns_10m,
                "first_ts": float(r["first_ts"] or 0.0),
                "last_ts": float(r["last_ts"] or 0.0),
                "flags": flags,
            })
        return out

    def _build_current_chat(
        self,
        now: float,
        titles: dict[str, dict[str, Any]],
        burn_rates: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        recent_rows = self.conn.execute(
            "SELECT conv_id, MAX(ts) AS last_ts FROM local_turns GROUP BY conv_id ORDER BY last_ts DESC LIMIT 20"
        ).fetchall()
        if not recent_rows:
            return None

        chosen_cid = str(recent_rows[0]["conv_id"])
        for r in recent_rows:
            cid = str(r["conv_id"])
            if (titles.get(cid) or {}).get("not_fully_idle"):
                chosen_cid = cid
                break

        row = self.conn.execute(
            """
            SELECT l.conv_id,
                   COUNT(*) AS total_turns,
                   MAX(l.input_tokens + l.cache_tokens) AS peak_ctx,
                   SUM(l.input_tokens) AS in_tok,
                   SUM(l.cache_tokens) AS ca_tok,
                   SUM(l.output_tokens) AS out_tok,
                   SUM(l.weighted_cost) AS wc,
                   MIN(l.ts) AS first_ts,
                   MAX(l.ts) AS last_ts,
                   COALESCE(c.user_msgs, 0) AS user_msgs,
                   COALESCE(c.error_steps, 0) AS error_steps
            FROM local_turns l
            LEFT JOIN conv_stats c ON c.conv_id = l.conv_id
            WHERE l.conv_id = ?
            GROUP BY l.conv_id
            """,
            (chosen_cid,),
        ).fetchone()
        if not row:
            return None

        total_turns = int(row["total_turns"] or 0)
        peak_ctx = int(row["peak_ctx"] or 0)
        in_tok = int(row["in_tok"] or 0)
        ca_tok = int(row["ca_tok"] or 0)
        wc = float(row["wc"] or 0.0)
        user_msgs = int(row["user_msgs"] or 0)
        error_steps = int(row["error_steps"] or 0)

        top_m_row = self.conn.execute(
            "SELECT model, grp, SUM(weighted_cost) AS mwc FROM local_turns "
            "WHERE conv_id=? GROUP BY model, grp ORDER BY mwc DESC LIMIT 1",
            (chosen_cid,),
        ).fetchone()
        top_model = str(top_m_row["model"]) if top_m_row else ""
        top_grp = str(top_m_row["grp"]) if top_m_row else "gemini"

        t10_row = self.conn.execute(
            "SELECT COUNT(*) AS c FROM local_turns WHERE conv_id=? AND ts >= ?",
            (chosen_cid, now - 600.0),
        ).fetchone()
        turns_10m = int(t10_row["c"] or 0) if t10_row else 0

        turn_ratio = round(total_turns / user_msgs, 1) if user_msgs > 0 else None
        denom = in_tok + ca_tok
        cache_hit_pct = round((ca_tok / denom) * 100.0, 1) if denom > 0 else 0.0

        br = burn_rates or {}
        gw_rate = (br.get(f"{top_grp}-weekly") or {}).get("pct_per_1m_cost")
        g5_rate = (br.get(f"{top_grp}-5h") or {}).get("pct_per_1m_cost")
        est_weekly_pct = round((wc / 1_000_000.0) * float(gw_rate), 2) if gw_rate is not None else None
        est_5h_pct = round((wc / 1_000_000.0) * float(g5_rate), 2) if g5_rate is not None else None

        flags: list[str] = []
        actions: list[dict[str, str]] = []
        if peak_ctx >= 500_000:
            flags.append("critical_ctx")
            actions.append({
                "severity": "critical",
                "text": f"Context is {peak_ctx // 1000}K (>=500K) -> run /compact or start a new chat immediately.",
            })
        elif peak_ctx >= 350_000 or (peak_ctx >= 250_000 and cache_hit_pct < 60.0 and total_turns >= 5):
            flags.append("high_ctx")
            actions.append({
                "severity": "warn",
                "text": f"Context is {peak_ctx // 1000}K (cache {cache_hit_pct:.0f}%) -> consider running /compact or opening a fresh chat.",
            })
        if turns_10m >= 40 or (turn_ratio is not None and turn_ratio >= 25.0 and total_turns >= 25):
            flags.append("tool_loop")
            actions.append({
                "severity": "critical",
                "text": f"Possible tool loop: {turns_10m} turns in 10m ({turn_ratio or '?'}x ratio) -> check active retries.",
            })
        if error_steps >= 10 and peak_ctx >= 100_000:
            flags.append("error_churn")
            actions.append({
                "severity": "warn",
                "text": f"{error_steps} failed steps inside a {peak_ctx // 1000}K context -> pause & fix the root error.",
            })
        if cache_hit_pct < 50.0 and peak_ctx >= 100_000 and total_turns >= 5:
            flags.append("cache_miss")
            actions.append({
                "severity": "warn",
                "text": f"Low cache hit ({cache_hit_pct:.0f}%) -> full input billing (~10x cost). Avoid switching models mid-thread.",
            })
        m_low = top_model.lower()
        if any(k in m_low for k in ("neon-high", "neon-xhigh", "opus")) and total_turns >= 20:
            flags.append("heavy_model")
            actions.append({
                "severity": "warn",
                "text": f"{top_model} selected -> switch to Medium/Helium for routine edits to stretch quota.",
            })
        if not actions:
            actions.append({
                "severity": "ok",
                "text": "Healthy — context size, turn rate, and cache hit rate look good.",
            })

        t_meta = titles.get(chosen_cid) or {}
        return {
            "conv_id": chosen_cid,
            "short_id": chosen_cid[:8],
            "title": str(t_meta.get("title") or ""),
            "not_fully_idle": bool(t_meta.get("not_fully_idle")),
            "top_model": top_model,
            "user_msgs": user_msgs,
            "total_turns": total_turns,
            "turn_ratio": turn_ratio,
            "peak_ctx": peak_ctx,
            "cache_hit_pct": cache_hit_pct,
            "error_steps": error_steps,
            "turns_last_10m": turns_10m,
            "weighted_cost": round(wc, 1),
            "est_weekly_pct": est_weekly_pct,
            "est_5h_pct": est_5h_pct,
            "last_ts": float(row["last_ts"] or 0.0),
            "flags": flags,
            "actions": actions,
        }

    def get_burn_diagnostics(
        self,
        hours: int = 24,
        titles: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        now = _now_ts()
        title_map = titles if titles is not None else read_local_conversation_titles()
        t0 = now - hours * 3600.0
        burn_rates = self._compute_burn_rates(now)
        hotspots = self._build_conversation_hotspots(t0, now, limit=6, titles=title_map)
        current_chat = self._build_current_chat(now, title_map, burn_rates=burn_rates)
        model_breakdown = self._model_breakdown_in_range(t0, now)
        warnings: list[dict[str, Any]] = []

        active_cutoff = now - 1800.0
        for h in hotspots:
            if h["last_ts"] < active_cutoff:
                continue
            sid = h["short_id"]
            if "critical_ctx" in h["flags"]:
                warnings.append({
                    "severity": "critical",
                    "code": "critical_ctx",
                    "conv_id": h["conv_id"],
                    "title": f"Bloated context ({h['peak_ctx'] // 1000}K) in chat {sid}",
                    "detail": f"Chat {sid} hit {h['peak_ctx']:,} context tokens across {h['turns']} turns ({h['share_pct']:.0f}% of 24h burn).",
                    "recommendation": "Run /compact or start a fresh chat to stop re-sending huge history every turn.",
                })
            elif "high_ctx" in h["flags"]:
                warnings.append({
                    "severity": "warn",
                    "code": "high_ctx",
                    "conv_id": h["conv_id"],
                    "title": f"Large context ({h['peak_ctx'] // 1000}K) in chat {sid}",
                    "detail": f"Chat {sid} reached {h['peak_ctx']:,} context tokens ({h['share_pct']:.0f}% of 24h burn).",
                    "recommendation": "Consider running /compact soon to keep quota burn low.",
                })
            if "tool_loop" in h["flags"]:
                warnings.append({
                    "severity": "critical",
                    "code": "tool_loop",
                    "conv_id": h["conv_id"],
                    "title": f"Possible tool-call loop in chat {sid}",
                    "detail": f"{h['turns_last_10m']} turns in last 10m (ratio {h['turn_ratio'] or '?'}x model turns per user message).",
                    "recommendation": "Check the active agent task for repeating retries or loops.",
                })
            if "error_churn" in h["flags"]:
                warnings.append({
                    "severity": "warn",
                    "code": "error_churn",
                    "conv_id": h["conv_id"],
                    "title": f"High error/retry churn in chat {sid}",
                    "detail": f"{h['error_steps']} failed/non-zero steps inside a {h['peak_ctx'] // 1000}K context chat.",
                    "recommendation": "Pause and fix the root error directly instead of letting retries burn context.",
                })
            if "cache_miss" in h["flags"]:
                warnings.append({
                    "severity": "warn",
                    "code": "cache_miss",
                    "conv_id": h["conv_id"],
                    "title": f"Low cache hit ({h['cache_hit_pct']:.0f}%) in chat {sid}",
                    "detail": f"Un-cached input tokens cost ~10x more than cached reads in a {h['peak_ctx'] // 1000}K chat.",
                    "recommendation": "Avoid switching models mid-thread or leaving long gaps between prompts.",
                })

        g5 = burn_rates.get("gemini-5h") or {}
        if g5.get("available") and float(g5.get("recent_15m_drop_pct") or 0.0) >= 15.0:
            top_sid = hotspots[0]["short_id"] if hotspots else "unknown"
            warnings.append({
                "severity": "critical",
                "code": "velocity_5h",
                "conv_id": hotspots[0]["conv_id"] if hotspots else "",
                "title": f"Rapid 5-hour burn: -{g5['recent_15m_drop_pct']:.1f}% in 15m",
                "detail": f"Gemini 5h pool dropped {g5['recent_15m_drop_pct']:.1f}% in 15 minutes (top chat: {top_sid}).",
                "recommendation": "Switch routine tasks to Gemini Helium/Hydrogen or start a fresh chat.",
            })
        gw = burn_rates.get("gemini-weekly") or {}
        if gw.get("available") and float(gw.get("recent_15m_drop_pct") or 0.0) >= 5.0:
            top_sid = hotspots[0]["short_id"] if hotspots else "unknown"
            warnings.append({
                "severity": "critical",
                "code": "velocity_weekly",
                "conv_id": hotspots[0]["conv_id"] if hotspots else "",
                "title": f"Rapid weekly burn: -{gw['recent_15m_drop_pct']:.1f}% in 15m",
                "detail": f"Gemini weekly pool dropped {gw['recent_15m_drop_pct']:.1f}% in 15 minutes (top chat: {top_sid}).",
                "recommendation": "Check heavy Neon High/XHigh sessions immediately.",
            })

        return {
            "window_hours": hours,
            "current_chat": current_chat,
            "hotspots": hotspots,
            "burn_rates": burn_rates,
            "model_breakdown": model_breakdown,
            "warnings": warnings,
        }

    def list_available_dates(self, limit: int = 30) -> list[str]:
        rows = self.conn.execute("SELECT DISTINCT bucket_ts FROM member_buckets ORDER BY bucket_ts DESC").fetchall()
        dates: list[str] = []
        seen: set[str] = set()
        for r in rows:
            d = datetime.fromtimestamp(float(r["bucket_ts"])).astimezone().strftime("%Y-%m-%d")
            if d not in seen:
                seen.add(d)
                dates.append(d)
                if len(dates) >= limit:
                    break
        return dates

    def dashboard_state(
        self,
        sync_status: dict[str, Any],
        agy_status: dict[str, Any],
        *,
        surfaces_detected: list[str] | None = None,
        reports_list: list[dict[str, Any]] | None = None,
        update_status: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        devices = [dict(r) for r in self.conn.execute("SELECT * FROM devices ORDER BY is_local DESC, name ASC").fetchall()]
        windows = {
            bid: self.compute_window_attribution(bid)
            for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly")
        }
        return {
            "now": _now_ts(),
            "app_version": APP_VERSION,
            "github_repo": GITHUB_REPO,
            "settings": self.get_settings(),
            "devices": devices,
            "windows": windows,
            "daily_today": self.get_daily_summary(),
            "available_dates": self.list_available_dates(14),
            "timeline_5h": self.get_timeline("gemini", 5),
            "timeline_week": self.get_timeline("gemini", 168),
            "history": self.get_window_history(16),
            "surfaces_detected": surfaces_detected or [],
            "reports_list": reports_list or [],
            "update_status": update_status or {},
            "sync_status": sync_status,
            "agy_status": agy_status,
            "active_pauses": self.get_active_pauses(),
            "quota_requests": self.get_active_quota_requests(),
            "alerts": self.get_recent_alerts(10),
            "partner_messages": self.get_recent_partner_messages(12),
            "diagnostics": self.get_burn_diagnostics(24),
        }
