# Universal Agent Instructions (QuotaSync + Clash Studio / BaseLens)

This file applies to all AI coding sessions working across **QuotaSync** and **Clash Studio / BaseLens**. Keep context lean, verify before claiming done, and follow every hard constraint below.

---

## 1. Hard Safety & Environment Rules

- **NEVER touch, stop, or kill LDPlayer (`emulator-5554`) or FarmBot (`python.exe`).**
  - Clash Studio uses **only** the separate offline throttled Android emulator (`emulator-5558`).
- **Windows PowerShell 5.1 only:**
  - Do **not** use `&&` or `||` command chaining — use `;` and check `$LASTEXITCODE` or `$?`.
  - Do **not** assume POSIX utilities (`head`, `tail`, `rm -rf`, `grep`).
  - Keep `.ps1` scripts **ASCII-only** (no UTF-8 BOM or non-ASCII symbols).
- **Git Repo Separation:**
  - `d:\github\cocbot\QuotaSync` is its own standalone git repo (`https://github.com/zodiaczeen/QuotaSync`).
  - **Never** commit `QuotaSync` changes inside parent `d:\github\cocbot`. Always `Set-Location "d:\github\cocbot\QuotaSync"` first.
- **Token & Context Efficiency:**
  - Start a **fresh chat** per major task or run `/compact` when a chat gets long.
  - **Never** read binary weights, datasets, `dist/`, `build/`, `.venv/`, or extracted assets (see `ignore.md` and `.geminiignore`).
  - Batch independent file reads, searches, and edits in parallel.

---

## 2. Project 1 — QuotaSync (`d:\github\cocbot\QuotaSync`, `v1.3.0`)

**Purpose:** Local-first, standalone Windows `.exe` desktop monitor for sharing Google Antigravity Pro 5-hour and weekly quota across 2+ paired PCs via a secret Room Code (`AGY-XXXX-XXXX-XXXX`).

- **Privacy Invariant (Zero Chat Text):** Never read, store, or transmit `content` or `thinking` fields from `transcript.jsonl`. Only numeric token counts, timestamps, and model IDs are processed.
- **Encryption & Sync:** Pure-stdlib E2E encryption (`PBKDF2-HMAC-SHA256` + `SHA256-CTR` + `HMAC-SHA256`) over HTTPS (`ntfy.sh`).
  - Always keep `--collect-data certifi` in `build_exe.ps1` and `cafile=certifi.where()` in `crypto_sync.py` / `updater.py` (Python 3.11 default CA fails on `ntfy.sh`).
  - Always poll `ntfy.sh` with `since=all` (handles PC clock skew).
- **Key Files:**
  - `version.py` — single source of truth for `APP_VERSION` & `GITHUB_REPO` (`zodiaczeen/QuotaSync`).
  - `app.py` — launcher; uses **browser heartbeat + `pagehide` lifecycle** (never exit on `msedge.exe` `proc.poll()` because Edge relaunches with `--edge-skip-compat-layer-relaunch`).
  - `server.py` — local HTTP API + background `SyncEngine` (5-min GitHub update poll, 45s peer-version wake-up, 8s auto-update countdown, alert/pause evaluator).
  - `attribution.py` — SQLite (`%LOCALAPPDATA%\QuotaSync\quotasync.db`), 5-min cost-weighted buckets, retroactive offline reconciliation, LWW `pause_states`, deduplicated `alerts_log`.
  - `collector.py` — official `agy usage --json` + incremental multi-surface `~/.gemini/*/brain` scanner (`App / VS Code`, `CLI`, `IDE`).
  - `notifier.py` — non-blocking WinRT Windows toast notifications (with `NotifyIcon` balloon fallback; respects `QUOTASYNC_NO_TOAST=1` for tests).
  - `pdf_report.py` — pure-Python vector PDF daily reports saved under `%LOCALAPPDATA%\QuotaSync\reports`.
  - `updater.py` — GitHub Releases checker + `MZ`-validated self-swap PowerShell helper.
  - `ui/index.html` — single-file dark dashboard, History/PDF tab, Pair & Setup tab, Fair-Share Pause banner, and auto-update countdown banner.
- **Standard Commands:**
  - Unit tests: `& "D:\github\new ai attck\BaseLens\.venv\Scripts\python.exe" -m unittest -v "d:\github\cocbot\QuotaSync\test_quotasync.py"`
  - Build `.exe`: `powershell -ExecutionPolicy Bypass -File "d:\github\cocbot\QuotaSync\build_exe.ps1"`
  - Release: `powershell -ExecutionPolicy Bypass -File "d:\github\cocbot\QuotaSync\release_update.ps1" -Version X.Y.Z -Notes "..."`

---

## 3. Project 2 — Clash Studio & BaseLens (TH19 Scanner + Scout + Simulator)

**Purpose:** Converts real Clash of Clans TH19 screenshots/panoramas into exact 44×44 village layouts with a GoofyGoblins-style Scout Planner and real `19.32.4 libg.so` battle simulation.

- **Key Paths:**
  - BaseLens CV pipeline & models: `D:\github\new ai attck\BaseLens\`
  - Shared Python venv: `D:\github\new ai attck\BaseLens\.venv\Scripts\python.exe`
  - Clash Studio / Village Viewer: `D:\github\new ai attck\clash-battle-engine-main\tools\village-viewer\` (`http://127.0.0.1:8788/studio`)
  - Extracted `19.32.4` assets: `D:\github\new ai attck\sc2_tools\`
  - Real war test screenshots: `C:\Users\ayush\OneDrive\Pictures\Screenshots`
- **Production Models (gated on locked 11-base real war test set):**
  - `buildings.onnx` (`YOLO11m-1280`, `colab_v10_11m_1280`): Precision `98.84%`, Recall `95.52%`, F1 `97.15%`.
  - `walls_bldg_grid.onnx` (`GridNet-2ch v4`, `v4_colab_t4_wide`): Wall Recall `91.15%`, avg building tiles `660.3`.
- **Architecture Invariants:**
  - Keep circular wall-phase `- 0.5` correction unified in `vision.py` (never duplicate inline FFT in `practice_studio.py`).
  - Only **transpose (`tx ↔ ty`)** is physically valid isometric symmetry/TTA (never `rot90` or `hflip`).
  - Scout Mode pathing (`web/scout-math.js`, `web/scout-planner.js`) is calibrated 1:1 to `19.32.4 libg.so` (`wallBreakCost = 5.8` tiles for Lv19 walls).
  - Always evaluate snapping accuracy on projected `(x, y)` coordinates, not raw YOLO boxes.
- **Standard Commands:**
  - Launch Clash Studio: `powershell -ExecutionPolicy Bypass -File "D:\github\new ai attck\BaseLens\setup_and_launch_combat.ps1" -NoBrowser`
  - Scout math tests: `node "D:\github\new ai attck\clash-battle-engine-main\tools\village-viewer\web\test-scout-math.mjs"`
