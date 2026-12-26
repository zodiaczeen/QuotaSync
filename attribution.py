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

from crypto_sync import DEFAULT_RELAY_URL, generate_room_code, normalize_room_code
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
            """
        )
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
        self.upsert_device(
            self.get_cfg("device_id"),
            self.get_cfg("member_name"),
            self.get_cfg("member_color"),
            is_local=True,
            last_seen=_now_ts(),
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
    ) -> None:
        now = last_seen if last_seen is not None else _now_ts()
        prev = self.conn.execute("SELECT is_local, last_active FROM devices WHERE device_id=?", (device_id,)).fetchone()
        loc_val = 1 if (is_local or (prev and prev["is_local"])) else 0
        act_val = max(float(prev["last_active"]) if prev else 0.0, float(last_active or 0.0))
        self.conn.execute(
            """
            INSERT INTO devices(device_id, name, color, is_local, last_seen, last_active)
            VALUES(?, ?, ?, ?, ?, ?)
            ON CONFLICT(device_id) DO UPDATE SET
                name=excluded.name,
                color=excluded.color,
                is_local=MAX(devices.is_local, excluded.is_local),
                last_seen=MAX(devices.last_seen, excluded.last_seen),
                last_active=MAX(devices.last_active, excluded.last_active)
            """,
            (device_id, name[:24], color[:12], loc_val, now, act_val),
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
            last = self.conn.execute(
                "SELECT captured_at, remaining_fraction, reset_time FROM quota_snapshots "
                "WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
                (bid,),
            ).fetchone()
            if last and abs(float(last["captured_at"]) - captured_at) < 40.0:
                if abs(float(last["remaining_fraction"]) - rem) < 1e-6 and last["reset_time"] == rtime:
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
            SELECT target_device_id, bucket_id, reset_time, reset_ts, paused, reason, set_by_device, set_by_name, updated_at
            FROM pause_states
            WHERE updated_at >= ?
            """,
            (cutoff,),
        ).fetchall()
        pauses_out = [dict(r) for r in p_rows]
        return {
            "v": 1,
            "app_version": APP_VERSION,
            "device_id": dev_id,
            "name": dev["name"] if dev else self.get_cfg("member_name"),
            "color": dev["color"] if dev else self.get_cfg("member_color"),
            "sent_at": round(_now_ts(), 1),
            "last_active": round(float(dev["last_active"]) if dev else 0.0, 1),
            "buckets": compact_buckets,
            "snaps": snaps,
            "pauses": pauses_out,
        }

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

        self.conn.commit()
        return True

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
            (target_device_id, bucket_id, reset_time, reset_ts, paused, reason, set_by_device, set_by_name, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(target_device_id, bucket_id) DO UPDATE SET
                reset_time=excluded.reset_time,
                reset_ts=excluded.reset_ts,
                paused=excluded.paused,
                reason=excluded.reason,
                set_by_device=excluded.set_by_device,
                set_by_name=excluded.set_by_name,
                updated_at=excluded.updated_at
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
            ),
        )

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
            entry["turns"] += int(r["turns"] or 0)
            entry["input_tokens"] += int(r["input_tokens"] or 0)
            entry["cache_tokens"] += int(r["cache_tokens"] or 0)
            entry["output_tokens"] += int(r["output_tokens"] or 0)
            entry["tiers"][r["tier"]] = entry["tiers"].get(r["tier"], 0.0) + float(r["weighted_cost"] or 0.0) * frac
        return by_dev

    def compute_window_attribution(self, bucket_id: str, reset_time: str | None = None) -> dict[str, Any]:
        """Attribute total % used in a specific quota window across all synced devices."""
        if reset_time is None:
            latest = self.conn.execute(
                "SELECT reset_time FROM quota_snapshots WHERE bucket_id=? ORDER BY captured_at DESC LIMIT 1",
                (bucket_id,),
            ).fetchone()
            if not latest:
                return {"bucket_id": bucket_id, "available": False}
            reset_time = latest["reset_time"]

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
        reset_ts = last_snap["reset_ts"]
        win_start = (float(reset_ts) - win_len) if reset_ts else (float(snaps[0]["captured_at"]) - win_len)
        win_end = float(reset_ts) if reset_ts else float(last_snap["captured_at"])

        pct_by_dev: dict[str, float] = defaultdict(float)
        unattributed_pct = 0.0

        # 1. Attribute initial consumption prior to first snapshot in this window
        first_rem = float(snaps[0]["remaining_fraction"])
        first_used_pct = max(0.0, (1.0 - first_rem) * 100.0)
        if first_used_pct > 0.001:
            init_costs = self._member_costs_in_range(grp, win_start, float(snaps[0]["captured_at"]))
            tot_c = sum(v["cost"] for v in init_costs.values())
            if tot_c > 0:
                for did, v in init_costs.items():
                    pct_by_dev[did] += first_used_pct * (v["cost"] / tot_c)
            else:
                unattributed_pct += first_used_pct

        # 2. Attribute every observed delta between consecutive snapshots
        prev_rem = first_rem
        prev_ts = float(snaps[0]["captured_at"])
        for s in snaps[1:]:
            cur_rem = float(s["remaining_fraction"])
            cur_ts = float(s["captured_at"])
            delta_pct = (prev_rem - cur_rem) * 100.0
            if delta_pct > 0.001:
                costs = self._member_costs_in_range(grp, prev_ts, cur_ts)
                tot_c = sum(v["cost"] for v in costs.values())
                if tot_c > 0:
                    for did, v in costs.items():
                        pct_by_dev[did] += delta_pct * (v["cost"] / tot_c)
                else:
                    unattributed_pct += delta_pct
            prev_rem = cur_rem
            prev_ts = cur_ts

        full_stats = self._member_costs_in_range(grp, win_start, max(win_end, float(last_snap["captured_at"])))
        total_used_pct = max(0.0, (1.0 - float(last_snap["remaining_fraction"])) * 100.0)

        attr_sum = sum(pct_by_dev.values()) + unattributed_pct
        if attr_sum > 1e-6 and abs(attr_sum - total_used_pct) > 0.01:
            scale = total_used_pct / attr_sum
            for did in list(pct_by_dev.keys()):
                pct_by_dev[did] *= scale
            unattributed_pct *= scale

        devices = {
            r["device_id"]: dict(r)
            for r in self.conn.execute("SELECT * FROM devices ORDER BY is_local DESC, name ASC").fetchall()
        }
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

        return {
            "bucket_id": bucket_id,
            "available": True,
            "group": grp,
            "window": wtype,
            "reset_time": reset_time,
            "reset_ts": reset_ts,
            "window_start": win_start,
            "last_checked": float(last_snap["captured_at"]),
            "remaining_pct": round(float(last_snap["remaining_fraction"]) * 100.0, 2),
            "used_pct": round(total_used_pct, 2),
            "unattributed_pct": round(unattributed_pct, 2),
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
                bid: self.compute_window_attribution(bid)
                for bid in ("gemini-5h", "gemini-weekly", "3p-5h", "3p-weekly")
            },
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
            "alerts": self.get_recent_alerts(10),
        }
