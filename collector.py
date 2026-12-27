"""Local Antigravity telemetry collector (official `agy usage --json` + local transcript token stats).

Strictly privacy-preserving: NEVER reads, stores, or transmits chat prompts,
responses, or thinking text — ONLY timestamps, model IDs, and numeric token counts.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

# Cost-weight multipliers matching Google's documented proportional-to-token-cost rule:
# cached input is ~10x cheaper than fresh input; output/thinking is ~4x fresh input.
CACHE_WEIGHT = 0.10
INPUT_WEIGHT = 1.00
OUTPUT_WEIGHT = 4.00


def parse_iso_utc(ts: str | None) -> float | None:
    if not ts or not isinstance(ts, str):
        return None
    s = ts.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).astimezone(timezone.utc).timestamp()
    except Exception:
        return None


def classify_model(model_name: str | None) -> tuple[str, str, float]:
    """Return (quota_group, display_tier, tier_cost_multiplier) for a model ID."""
    m = (model_name or "").lower().strip()
    if any(k in m for k in ("claude", "opus", "sonnet", "gpt", "o1", "o3", "o4")):
        if "opus" in m:
            return "3p", "Claude Opus", 2.2
        if "sonnet" in m:
            return "3p", "Claude Sonnet", 1.2
        return "3p", "Partner Model", 1.2

    # Gemini family
    if "neon" in m:
        mult = 2.2 if ("xhigh" in m or "high" in m) else (1.7 if "medium" in m else 1.3)
        return "gemini", "Gemini Neon", mult
    if "carbon" in m:
        return "gemini", "Gemini Carbon", 2.0
    if "argon" in m:
        return "gemini", "Gemini Argon", 1.8
    if "helium" in m:
        return "gemini", "Gemini Helium", 0.45
    if "hydrogen" in m or "flash" in m:
        return "gemini", "Gemini Hydrogen", 0.35
    if "pro" in m:
        return "gemini", "Gemini Pro", 1.4
    return "gemini", "Gemini", 1.0


def compute_turn_cost(model_name: str, input_tok: int, cache_tok: int, output_tok: int, thinking_tok: int = 0) -> float:
    _, _, mult = classify_model(model_name)
    raw = (
        max(0, input_tok) * INPUT_WEIGHT
        + max(0, cache_tok) * CACHE_WEIGHT
        + max(0, output_tok + thinking_tok) * OUTPUT_WEIGHT
    )
    return round(raw * mult, 2)


def find_agy_binary(custom_path: str | None = None) -> str | None:
    if custom_path and Path(custom_path).is_file():
        return str(Path(custom_path))
    found = shutil.which("agy")
    if found:
        return found
    local_app = os.environ.get("LOCALAPPDATA")
    candidates = []
    if local_app:
        candidates.append(Path(local_app) / "agy" / "bin" / "agy.exe")
    candidates.append(Path.home() / "AppData" / "Local" / "agy" / "bin" / "agy.exe")
    candidates.append(Path.home() / ".local" / "bin" / "agy")
    for c in candidates:
        if c.is_file():
            return str(c)
    return None


def fetch_agy_quota(custom_path: str | None = None, timeout: int = 20) -> dict[str, Any]:
    """Run official `agy usage --json` and return normalized bucket snapshots."""
    agy = find_agy_binary(custom_path)
    if not agy:
        return {"ok": False, "error": "agy_not_found", "message": "Antigravity CLI (agy) not found."}

    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    try:
        proc = subprocess.run(
            [agy, "usage", "--json"],
            capture_output=True,
            text=True,
            timeout=timeout,
            creationflags=creationflags,
        )
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "timeout", "message": "agy usage timed out."}
    except Exception as exc:
        return {"ok": False, "error": "exec_error", "message": str(exc)}

    raw_out = (proc.stdout or "").strip()
    if proc.returncode != 0 or not raw_out:
        err = (proc.stderr or raw_out or f"Exit code {proc.returncode}").strip()
        return {"ok": False, "error": "cli_error", "message": err[:400]}

    # Extract last JSON object in stdout (handles any leading warning line)
    data = None
    for line in reversed(raw_out.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                data = json.loads(line)
                break
            except Exception:
                continue
    if data is None:
        try:
            data = json.loads(raw_out)
        except Exception as exc:
            return {"ok": False, "error": "parse_error", "message": f"Invalid JSON from agy: {exc}"}

    groups = (((data.get("command") or {}).get("data") or {}).get("groups")) or []
    buckets: dict[str, dict[str, Any]] = {}
    for grp in groups:
        gname = grp.get("name", "")
        gkey = "3p" if ("claude" in gname.lower() or "gpt" in gname.lower() or "partner" in gname.lower()) else "gemini"
        for b in grp.get("buckets") or []:
            bid = b.get("id") or f"{gkey}-{b.get('window', 'unknown')}"
            rem = b.get("remaining_fraction")
            if rem is None:
                continue
            rem_f = max(0.0, min(1.0, float(rem)))
            buckets[bid] = {
                "id": bid,
                "group": gkey,
                "group_name": gname,
                "window": b.get("window") or ("weekly" if "weekly" in bid else "5h"),
                "remaining_fraction": rem_f,
                "remaining_pct": round(rem_f * 100.0, 2),
                "used_pct": round((1.0 - rem_f) * 100.0, 2),
                "reset_time": b.get("reset_time") or "",
                "reset_ts": parse_iso_utc(b.get("reset_time")),
                "description": b.get("description") or "",
            }

    return {
        "ok": True,
        "agy_path": agy,
        "captured_at": datetime.now(timezone.utc).timestamp(),
        "buckets": buckets,
    }


def default_brain_dir() -> Path:
    return Path.home() / ".gemini" / "antigravity" / "brain"


def surface_label_for_subdir(name: str) -> str:
    n = (name or "").lower()
    if n == "antigravity":
        return "App / VS Code"
    if n == "antigravity-cli":
        return "CLI"
    if n == "antigravity-ide":
        return "IDE"
    return name


def discover_brain_dirs(brain_dir: Path | None = None) -> list[tuple[str, Path]]:
    """Return all Antigravity brain directories across App, VS Code, IDE, and CLI."""
    if brain_dir is not None:
        return [("Custom", brain_dir)] if brain_dir.is_dir() else []
    gemini_root = Path.home() / ".gemini"
    found: list[tuple[str, Path]] = []
    if not gemini_root.is_dir():
        return found
    for sub in sorted(gemini_root.iterdir()):
        if not sub.is_dir():
            continue
        bdir = sub / "brain"
        if bdir.is_dir():
            found.append((surface_label_for_subdir(sub.name), bdir))
    return found


def scan_local_transcripts_with_diagnostics(
    file_offsets: dict[str, tuple[int, float]],
    brain_dir: Path | None = None,
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[str, tuple[int, float]]]:
    """Incrementally scan ALL Antigravity transcript.jsonl files across App, VS Code, IDE & CLI.

    Returns (new_turns, conv_deltas, updated_offsets).
    Strictly privacy-preserving: only numeric token/model/error/user-msg counts are extracted.
    """
    roots = discover_brain_dirs(brain_dir)
    if not roots:
        return [], {}, dict(file_offsets)

    updated = dict(file_offsets)
    new_turns: list[dict[str, Any]] = []
    conv_deltas: dict[str, dict[str, Any]] = {}
    seen_keys: set[tuple[str, int]] = set()

    for surface_label, root in roots:
        for conv_dir in root.iterdir():
            if not conv_dir.is_dir():
                continue
            tf = conv_dir / ".system_generated" / "logs" / "transcript.jsonl"
            if not tf.is_file():
                continue
            key = str(tf)
            try:
                st = tf.stat()
            except OSError:
                continue
            prev_off, prev_mtime = updated.get(key, (0, 0.0))
            if st.st_size == prev_off and abs(st.st_mtime - prev_mtime) < 1e-3:
                continue
            if st.st_size < prev_off:
                prev_off = 0  # file truncated/rewritten

            conv_id = conv_dir.name
            try:
                with tf.open("rb") as fh:
                    fh.seek(prev_off)
                    data = fh.read()
            except OSError:
                continue

            # Only process complete lines (keep partial trailing line for next poll)
            last_nl = data.rfind(b"\n")
            if last_nl == -1:
                continue
            valid_bytes = data[: last_nl + 1]
            actual_off = prev_off + len(valid_bytes)
            updated[key] = (actual_off, st.st_mtime)

            for raw_line in valid_bytes.splitlines():
                if not raw_line:
                    continue
                is_model_tok = b'"MODEL"' in raw_line and b'"input_tokens"' in raw_line
                is_user = b'"USER_EXPLICIT"' in raw_line
                is_err_cand = (
                    b'"error"' in raw_line
                    or b'"error_code"' in raw_line
                    or b'"exit_code"' in raw_line
                )
                if not (is_model_tok or is_user or is_err_cand):
                    continue
                try:
                    rec = json.loads(raw_line.decode("utf-8", errors="ignore"))
                except Exception:
                    continue
                ts = parse_iso_utc(rec.get("created_at"))
                src = rec.get("source")

                if src == "USER_EXPLICIT":
                    d = conv_deltas.setdefault(conv_id, {"user_msgs": 0, "error_steps": 0, "last_ts": 0.0})
                    d["user_msgs"] += 1
                    if ts is not None and ts > d["last_ts"]:
                        d["last_ts"] = ts

                exit_code = rec.get("exit_code")
                if rec.get("error") or rec.get("error_code") or (exit_code not in (None, 0)):
                    d = conv_deltas.setdefault(conv_id, {"user_msgs": 0, "error_steps": 0, "last_ts": 0.0})
                    d["error_steps"] += 1
                    if ts is not None and ts > d["last_ts"]:
                        d["last_ts"] = ts

                if not is_model_tok or src != "MODEL" or ts is None:
                    continue
                step_idx = int(rec.get("step_index") or 0)
                dedup_key = (conv_id, step_idx)
                if dedup_key in seen_keys:
                    continue
                model = str(rec.get("model") or "")
                in_tok = int(rec.get("input_tokens") or 0)
                cache_tok = int(rec.get("cache_read_tokens") or 0)
                out_tok = int(rec.get("output_tokens") or 0)
                think_tok = int(rec.get("thinking_tokens") or 0)
                if in_tok + cache_tok + out_tok + think_tok <= 0:
                    continue
                seen_keys.add(dedup_key)
                group, tier, _ = classify_model(model)
                cost = compute_turn_cost(model, in_tok, cache_tok, out_tok, think_tok)
                new_turns.append({
                    "conv_id": conv_id,
                    "step_index": step_idx,
                    "ts": ts,
                    "group": group,
                    "surface": surface_label,
                    "model": model,
                    "tier": tier,
                    "input_tokens": in_tok,
                    "cache_tokens": cache_tok,
                    "output_tokens": out_tok + think_tok,
                    "weighted_cost": cost,
                })

    return new_turns, conv_deltas, updated


def scan_local_transcripts(
    file_offsets: dict[str, tuple[int, float]],
    brain_dir: Path | None = None,
) -> tuple[list[dict[str, Any]], dict[str, tuple[int, float]]]:
    """Incrementally scan ALL Antigravity transcript.jsonl files across App, VS Code, IDE & CLI.

    Returns (new_turns, updated_offsets). Only numeric token/model metadata is extracted.
    """
    new_turns, _, updated = scan_local_transcripts_with_diagnostics(file_offsets, brain_dir=brain_dir)
    return new_turns, updated


def backfill_conv_stats(brain_dir: Path | None = None) -> dict[str, dict[str, Any]]:
    """One-time numeric-only scan of all transcripts to compute user_msgs and error_steps per conv_id."""
    _, conv_deltas, _ = scan_local_transcripts_with_diagnostics({}, brain_dir=brain_dir)
    return conv_deltas


def advance_transcript_offsets(
    file_offsets: dict[str, tuple[int, float]],
    brain_dir: Path | None = None,
) -> dict[str, tuple[int, float]]:
    """Advance file_offsets to current EOF for all transcripts WITHOUT recording turns.

    Used while 'Using Another Account (Ignore Local Usage)' mode is active so turns made
    on a separate Google account are permanently skipped and never retroactively imported.
    """
    roots = discover_brain_dirs(brain_dir)
    updated = dict(file_offsets)
    for _, root in roots:
        for conv_dir in root.iterdir():
            if not conv_dir.is_dir():
                continue
            tf = conv_dir / ".system_generated" / "logs" / "transcript.jsonl"
            if not tf.is_file():
                continue
            try:
                st = tf.stat()
            except OSError:
                continue
            updated[str(tf)] = (st.st_size, st.st_mtime)
    return updated


def read_local_conversation_titles(db_path: Path | None = None) -> dict[str, dict[str, Any]]:
    """Read ONLY conversation_id, title, last_modified_time, and not_fully_idle strictly read-only.

    NEVER reads preview, raw_summary, or FTS message bodies. Titles remain 100% local and are
    NEVER included in room sync payloads.
    """
    p = db_path or (Path.home() / ".gemini" / "antigravity" / "conversation_summaries.db")
    if not p.is_file():
        return {}
    conn: sqlite3.Connection | None = None
    try:
        uri = f"file:{p.as_posix()}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=1.0)
        rows = conn.execute(
            "SELECT conversation_id, title, last_modified_time, not_fully_idle FROM conversation_summaries"
        ).fetchall()
        out: dict[str, dict[str, Any]] = {}
        for cid, title, last_mod, not_idle in rows:
            if not cid:
                continue
            out[str(cid)] = {
                "title": str(title or "").strip()[:80],
                "last_modified_time": str(last_mod or ""),
                "not_fully_idle": bool(not_idle),
            }
        return out
    except Exception:
        return {}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
