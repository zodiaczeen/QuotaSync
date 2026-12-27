"""Pure-Python vector PDF 1.4 daily report generator for QuotaSync (zero dependencies)."""
from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path
from typing import Any

from attribution import QuotaStore, default_data_dir
from version import APP_VERSION, GITHUB_REPO

REPORT_NAME_RE = re.compile(r"^QuotaSync_\d{4}-\d{2}-\d{2}\.pdf$")


def reports_dir() -> Path:
    d = default_data_dir() / "reports"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _hex_rgb(hex_color: str) -> tuple[float, float, float]:
    h = (hex_color or "#38e8ff").lstrip("#")
    if len(h) != 6:
        return (0.22, 0.91, 1.0)
    try:
        return (int(h[0:2], 16) / 255.0, int(h[2:4], 16) / 255.0, int(h[4:6], 16) / 255.0)
    except Exception:
        return (0.22, 0.91, 1.0)


def _pdf_escape(text: str) -> str:
    safe = (text or "").encode("latin-1", "replace").decode("latin-1")
    return safe.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


def _fmt_tok(n: int) -> str:
    if n >= 1_000_000:
        return f"{n / 1_000_000:.2f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}K"
    return str(int(n))


class _PdfCanvas:
    """Minimal multi-page Letter-size (612x792) vector PDF 1.4 stream builder."""

    W = 612.0
    H = 792.0

    def __init__(self) -> None:
        self.pages: list[list[str]] = [[]]
        self.ops = self.pages[0]

    def new_page(self) -> None:
        self.pages.append([])
        self.ops = self.pages[-1]

    def rect(self, x: float, y: float, w: float, h: float, fill: tuple[float, float, float] | None = None,
             stroke: tuple[float, float, float] | None = None, line_w: float = 0.75) -> None:
        if fill is not None:
            self.ops.append(f"{fill[0]:.3f} {fill[1]:.3f} {fill[2]:.3f} rg")
        if stroke is not None:
            self.ops.append(f"{stroke[0]:.3f} {stroke[1]:.3f} {stroke[2]:.3f} RG {line_w:.2f} w")
        self.ops.append(f"{x:.2f} {y:.2f} {w:.2f} {h:.2f} re")
        if fill is not None and stroke is not None:
            self.ops.append("B")
        elif fill is not None:
            self.ops.append("f")
        elif stroke is not None:
            self.ops.append("S")

    def line(self, x1: float, y1: float, x2: float, y2: float, color: tuple[float, float, float], w: float = 0.6) -> None:
        self.ops.append(f"{color[0]:.3f} {color[1]:.3f} {color[2]:.3f} RG {w:.2f} w {x1:.2f} {y1:.2f} m {x2:.2f} {y2:.2f} l S")

    def text(self, x: float, y: float, s: str, size: float = 10.0, bold: bool = False,
             color: tuple[float, float, float] = (0.10, 0.14, 0.20)) -> None:
        font = "/F2" if bold else "/F1"
        self.ops.append(
            f"BT {font} {size:.1f} Tf {color[0]:.3f} {color[1]:.3f} {color[2]:.3f} rg "
            f"1 0 0 1 {x:.2f} {y:.2f} Tm ({_pdf_escape(s)}) Tj ET"
        )

    def build(self) -> bytes:
        # Object IDs: 1=Catalog, 2=Pages, 3=Helvetica, 4=Helvetica-Bold, then pairs of (Page, Content)
        num_pages = len(self.pages)
        page_ids = [5 + i * 2 for i in range(num_pages)]
        kids_str = " ".join(f"{pid} 0 R" for pid in page_ids)

        objs: list[bytes] = [
            b"1 0 obj << /Type /Catalog /Pages 2 0 R >> endobj\n",
            f"2 0 obj << /Type /Pages /Kids [{kids_str}] /Count {num_pages} >> endobj\n".encode("ascii"),
            b"3 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica >> endobj\n",
            b"4 0 obj << /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >> endobj\n",
        ]
        for i, ops in enumerate(self.pages):
            pid = 5 + i * 2
            cid = pid + 1
            content = "\n".join(ops).encode("latin-1", "replace")
            objs.append(
                f"{pid} 0 obj << /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
                f"/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> /Contents {cid} 0 R >> endobj\n".encode("ascii")
            )
            objs.append(
                f"{cid} 0 obj << /Length {len(content)} >> stream\n".encode("ascii") + content + b"\nendstream endobj\n"
            )

        out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
        offsets = [0]
        for o in objs:
            offsets.append(len(out))
            out.extend(o)
        xref_pos = len(out)
        out.extend(f"xref\n0 {len(offsets)}\n".encode("ascii"))
        out.extend(b"0000000000 65535 f \n")
        for off in offsets[1:]:
            out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
        out.extend(
            f"trailer << /Size {len(offsets)} /Root 1 0 R >>\nstartxref\n{xref_pos}\n%%EOF\n".encode("ascii")
        )
        return bytes(out)


def _draw_split_bar(c: _PdfCanvas, x: float, y: float, w: float, h: float, win: dict[str, Any]) -> None:
    c.rect(x, y, w, h, fill=(0.90, 0.93, 0.96))
    if not win or not win.get("available"):
        return
    cursor = x
    for m in win.get("members") or []:
        pct = max(0.0, float(m.get("used_pct") or 0.0))
        if pct <= 0.05:
            continue
        seg_w = min(w - (cursor - x), w * (pct / 100.0))
        if seg_w > 0.5:
            c.rect(cursor, y, seg_w, h, fill=_hex_rgb(m.get("color", "#38e8ff")))
            cursor += seg_w
    unattr = max(0.0, float(win.get("unattributed_pct") or 0.0))
    if unattr > 0.05:
        seg_w = min(w - (cursor - x), w * (unattr / 100.0))
        if seg_w > 0.5:
            c.rect(cursor, y, seg_w, h, fill=(0.60, 0.65, 0.72))


def generate_daily_pdf(store: QuotaStore, date_str: str | None = None, out_path: Path | None = None) -> Path:
    summary = store.get_daily_summary(date_str)
    day_str = summary["date"]
    target = out_path or (reports_dir() / f"QuotaSync_{day_str}.pdf")
    target.parent.mkdir(parents=True, exist_ok=True)

    c = _PdfCanvas()
    dark = (0.05, 0.09, 0.16)
    muted = (0.38, 0.45, 0.55)
    border = (0.82, 0.86, 0.92)
    accent = (0.08, 0.55, 0.78)

    # Header banner
    c.rect(0, 706, 612, 86, fill=dark)
    c.rect(0, 702, 612, 4, fill=(0.22, 0.91, 1.0))
    c.text(36, 754, "QuotaSync  |  Daily Usage Report", size=19, bold=True, color=(1, 1, 1))
    gen_ts = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M")
    c.text(36, 730, f"Report Date: {day_str}   |   Generated: {gen_ts}   |   App v{APP_VERSION}", size=9.5, color=(0.74, 0.84, 0.96))
    c.text(36, 714, f"Synced Devices: {len(summary['members'])}   |   Total Turns Today: {summary['total_turns']}", size=9.0, color=(0.56, 0.88, 1.0))

    # Section 1: Shared Pool Snapshot
    y = 678
    c.text(36, y, "SHARED QUOTA SNAPSHOT", size=10.5, bold=True, color=accent)
    y -= 10
    win_defs = [
        ("gemini-5h", "Gemini 5-Hour Pool", 36),
        ("gemini-weekly", "Gemini Weekly Pool", 316),
        ("3p-5h", "Partner (Claude/GPT) 5-Hour", 36),
        ("3p-weekly", "Partner (Claude/GPT) Weekly", 316),
    ]
    for i, (bid, label, wx) in enumerate(win_defs):
        row_y = y - 62 if i < 2 else y - 134
        c.rect(wx, row_y, 260, 56, fill=(0.97, 0.98, 0.995), stroke=border, line_w=0.8)
        wobj = summary["windows"].get(bid) or {}
        br = (summary.get("burn_rates") or {}).get(bid) or {}
        c.text(wx + 12, row_y + 42, label, size=9.0, bold=True, color=dark)
        if wobj.get("available"):
            rem = wobj["remaining_pct"]
            used = wobj["used_pct"]
            c.text(wx + 12, row_y + 26, f"{rem:.1f}% left  ({used:.1f}% used)", size=10.5, bold=True, color=(0.06, 0.36, 0.56))
            if br.get("available") and float(br.get("pct_per_hour") or 0.0) > 0.05:
                eta = f"  (~{br['est_hours_left']}h left)" if br.get("est_hours_left") is not None else ""
                c.text(wx + 12, row_y + 17, f"Burn: {br['pct_per_hour']:.1f}%/hr{eta}", size=7.2, color=muted)
            _draw_split_bar(c, wx + 12, row_y + 7, 236, 7, wobj)
        else:
            c.text(wx + 12, row_y + 22, "Waiting for quota snapshot", size=9.5, color=muted)

    # Section 2: Daily Member Breakdown Table
    y = y - 162
    c.text(36, y, f"MEMBER BREAKDOWN  ({day_str})", size=10.5, bold=True, color=accent)
    y -= 18
    c.rect(36, y - 4, 540, 20, fill=(0.92, 0.95, 0.98))
    cols = [(44, "Member"), (155, "Day Share"), (225, "G-5h %"), (280, "G-Wk %"), (336, "Turns"), (382, "In / Cache / Out"), (492, "Top Models")]
    for cx, cname in cols:
        c.text(cx, y + 2, cname, size=8.3, bold=True, color=dark)
    y -= 22

    g5_map = {m["device_id"]: m["used_pct"] for m in (summary["windows"].get("gemini-5h", {}).get("members") or [])}
    gw_map = {m["device_id"]: m["used_pct"] for m in (summary["windows"].get("gemini-weekly", {}).get("members") or [])}

    for m in summary["members"][:10]:
        rgb = _hex_rgb(m.get("color", "#38e8ff"))
        c.rect(40, y + 1, 6, 10, fill=rgb)
        c.text(50, y + 2, m["name"][:16], size=8.8, bold=True, color=dark)
        c.text(155, y + 2, f"{m['share_pct']:.1f}%", size=8.8, bold=True, color=dark)
        c.text(225, y + 2, f"{g5_map.get(m['device_id'], 0.0):.1f}%", size=8.5, color=dark)
        c.text(280, y + 2, f"{gw_map.get(m['device_id'], 0.0):.1f}%", size=8.5, color=dark)
        c.text(336, y + 2, str(m["turns"]), size=8.5, color=dark)
        tok_s = f"{_fmt_tok(m['input_tokens'])} / {_fmt_tok(m['cache_tokens'])} / {_fmt_tok(m['output_tokens'])}"
        c.text(382, y + 2, tok_s, size=8.0, color=muted)
        models_s = ", ".join((m.get("top_models") or ["-"])[:2])[:18]
        c.text(492, y + 2, models_s, size=7.8, color=muted)
        c.line(36, y - 5, 576, y - 5, border, 0.5)
        y -= 20

    unattr_5 = float((summary["windows"].get("gemini-5h") or {}).get("unattributed_pct") or 0.0)
    unattr_w = float((summary["windows"].get("gemini-weekly") or {}).get("unattributed_pct") or 0.0)
    if unattr_5 > 0.05 or unattr_w > 0.05:
        c.rect(40, y + 1, 6, 10, fill=(0.60, 0.65, 0.72))
        c.text(50, y + 2, "Unsynced / Other", size=8.6, color=muted)
        c.text(155, y + 2, "-", size=8.6, color=muted)
        c.text(225, y + 2, f"{unattr_5:.1f}%", size=8.5, color=muted)
        c.text(280, y + 2, f"{unattr_w:.1f}%", size=8.5, color=muted)
        c.line(36, y - 5, 576, y - 5, border, 0.5)
        y -= 22

    # Section 3 (Page 1): Model Tier Breakdown
    models_bd = summary.get("model_breakdown") or []
    y -= 20
    if y > 130:
        c.text(36, y, "MODEL TIER BREAKDOWN (LOCAL)", size=10.5, bold=True, color=accent)
        y -= 16
        if not models_bd:
            c.text(36, y, "No local model turns recorded on this date.", size=8.8, color=muted)
        else:
            c.rect(36, y - 4, 540, 18, fill=(0.92, 0.95, 0.98))
            c.text(44, y + 1, "Model ID", size=8.2, bold=True, color=dark)
            c.text(245, y + 1, "Turns", size=8.2, bold=True, color=dark)
            c.text(300, y + 1, "In / Cache / Out", size=8.2, bold=True, color=dark)
            c.text(435, y + 1, "Share %", size=8.2, bold=True, color=dark)
            y -= 19
            for mb in models_bd[:8]:
                if y < 68:
                    break
                c.text(44, y + 2, mb["model"][:34], size=8.1, bold=True, color=dark)
                c.text(245, y + 2, str(mb["turns"]), size=8.1, color=dark)
                tok_s = f"{_fmt_tok(mb['input_tokens'])} / {_fmt_tok(mb['cache_tokens'])} / {_fmt_tok(mb['output_tokens'])}"
                c.text(300, y + 2, tok_s, size=7.8, color=muted)
                share_p = float(mb.get("share_pct") or 0.0)
                c.text(435, y + 2, f"{share_p:.1f}%", size=8.1, bold=True, color=dark)
                bar_w = max(1.0, min(86.0, 86.0 * (share_p / 100.0)))
                c.rect(482, y + 1, 86, 7, fill=(0.90, 0.93, 0.96))
                c.rect(482, y + 1, bar_w, 7, fill=accent)
                c.line(36, y - 4, 576, y - 4, (0.90, 0.92, 0.95), 0.4)
                y -= 17

    # Page 1 Footer
    c.line(36, 44, 576, 44, border, 0.6)
    c.text(
        36, 30,
        f"Private by design  |  Zero chat text recorded  |  End-to-end encrypted sync  |  github.com/{GITHUB_REPO}",
        size=7.8,
        color=muted,
    )

    hotspots = summary.get("hotspots") or []
    hourly = summary.get("hourly") or []
    alerts = summary.get("alerts") or []
    if hotspots or hourly or alerts:
        c.new_page()
        c.rect(0, 744, 612, 48, fill=dark)
        c.rect(0, 740, 612, 4, fill=(0.22, 0.91, 1.0))
        c.text(36, 764, f"QuotaSync  |  Diagnostics & Timeline  ({day_str})", size=14, bold=True, color=(1, 1, 1))
        y = 716

        # Quota Burn Hotspots
        c.text(36, y, "QUOTA BURN HOTSPOTS (TOP HEAVY CONVERSATIONS)", size=10.5, bold=True, color=accent)
        y -= 18
        if not hotspots:
            c.text(36, y, "No heavy conversations recorded on this date.", size=8.8, color=muted)
            y -= 20
        else:
            c.rect(36, y - 4, 540, 18, fill=(0.92, 0.95, 0.98))
            hcols = [
                (42, "Chat ID"), (102, "Model"), (218, "U/M (Ratio)"),
                (292, "Peak Ctx"), (346, "Cache %"), (396, "Errs"),
                (432, "Share"), (478, "Flags"),
            ]
            for cx, cname in hcols:
                c.text(cx, y + 1, cname, size=7.8, bold=True, color=dark)
            y -= 20
            for h in hotspots[:5]:
                c.text(42, y + 2, h["short_id"], size=8.0, bold=True, color=dark)
                c.text(102, y + 2, (h.get("top_model") or "-")[:20], size=7.4, color=muted)
                ratio_s = f"{h['turn_ratio']:.1f}x" if h.get("turn_ratio") is not None else "-"
                c.text(218, y + 2, f"{h['user_msgs']}/{h['turns']} ({ratio_s})", size=7.6, color=dark)
                c.text(292, y + 2, _fmt_tok(h["peak_ctx"]), size=7.8, color=dark)
                c.text(346, y + 2, f"{h['cache_hit_pct']:.0f}%", size=7.8, color=dark)
                c.text(396, y + 2, str(h["error_steps"]), size=7.8, color=dark)
                c.text(432, y + 2, f"{h['share_pct']:.0f}%", size=7.8, bold=True, color=dark)
                flags_s = ", ".join(h.get("flags") or [])[:22] or "ok"
                c.text(478, y + 2, flags_s, size=7.2, color=(0.75, 0.22, 0.22) if h.get("flags") else muted)
                c.line(36, y - 4, 576, y - 4, border, 0.4)
                y -= 19

        # Active Hours Timeline
        y -= 18
        if y > 130:
            c.text(36, y, "ACTIVE HOURS TIMELINE", size=10.5, bold=True, color=accent)
            y -= 18
            if not hourly:
                c.text(36, y, "No local or synced turns recorded on this date yet.", size=9.0, color=muted)
                y -= 18
            else:
                c.rect(36, y - 4, 540, 18, fill=(0.92, 0.95, 0.98))
                c.text(44, y + 1, "Hour", size=8.2, bold=True, color=dark)
                c.text(110, y + 1, "Turns", size=8.2, bold=True, color=dark)
                c.text(170, y + 1, "Who Used It", size=8.2, bold=True, color=dark)
                y -= 19
                for hr in hourly[-14:]:
                    if y < 140:
                        break
                    c.text(44, y + 2, hr["label"], size=8.2, bold=True, color=dark)
                    c.text(110, y + 2, str(hr["total_turns"]), size=8.2, color=dark)
                    desc = "  |  ".join(f"{m['name']}: {m['turns']}t ({m['share_pct']:.0f}%)" for m in hr["members"])
                    c.text(170, y + 2, desc[:82], size=8.0, color=muted)
                    c.line(36, y - 4, 576, y - 4, (0.90, 0.92, 0.95), 0.4)
                    y -= 16

        # Alerts & Incidents Logged Today
        y -= 18
        if y > 90:
            c.text(36, y, "ALERTS & INCIDENTS LOGGED TODAY", size=10.5, bold=True, color=accent)
            y -= 18
            if not alerts:
                c.text(36, y, "No alerts or anomalies triggered today.", size=8.6, color=muted)
            else:
                for a in alerts[:6]:
                    if y < 62:
                        break
                    ts_s = datetime.fromtimestamp(float(a["created_at"])).astimezone().strftime("%H:%M")
                    c.text(42, y + 2, f"[{ts_s}] {a['title']}"[:95], size=8.0, bold=True, color=dark)
                    y -= 11
                    c.text(52, y + 2, str(a.get("body") or "")[:105], size=7.4, color=muted)
                    c.line(36, y - 3, 576, y - 3, (0.90, 0.92, 0.95), 0.4)
                    y -= 13

        # Page 2 Footer
        c.line(36, 44, 576, 44, border, 0.6)
        c.text(
            36, 30,
            f"Page 2  |  QuotaSync v{APP_VERSION}  |  Zero chat text recorded  |  github.com/{GITHUB_REPO}",
            size=7.8,
            color=muted,
        )

    target.write_bytes(c.build())
    return target


def list_saved_reports() -> list[dict[str, Any]]:
    d = reports_dir()
    out = []
    for p in sorted(d.glob("QuotaSync_*.pdf"), reverse=True):
        if not REPORT_NAME_RE.match(p.name):
            continue
        try:
            st = p.stat()
        except OSError:
            continue
        date_part = p.stem.replace("QuotaSync_", "")
        out.append({
            "date": date_part,
            "filename": p.name,
            "size_kb": round(st.st_size / 1024.0, 1),
            "mtime": st.st_mtime,
        })
    return out
