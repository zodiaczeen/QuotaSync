# QuotaSync

Shared **Google Antigravity** quota & usage tracker for two Windows PCs (for example, a Google AI Pro family plan).

## Features
- **Live Shared Pool Tracking:** Reads official `agy usage --json` for **Gemini** and **Partner (Claude & GPT)** 5-hour & weekly pools.
- **Who Used What (End-to-End Encrypted Sync):** Both PCs pair with a secret **Room Code** (`AGY-XXXX-XXXX-XXXX`) and sync numeric cost-weighted token buckets over HTTPS (`PBKDF2-HMAC-SHA256` + `SHA256-CTR` + `HMAC-SHA256`).
- **Multi-Surface Coverage:** Automatically scans all `~/.gemini/*/brain` directories — covering **Antigravity App**, **Antigravity VS Code Extension**, **Antigravity IDE**, and **Antigravity CLI (`agy`)** without double-counting.
- **Auto Daily PDF Reports:** Saves a clean vector PDF report every day to `%LOCALAPPDATA%\QuotaSync\reports\QuotaSync_YYYY-MM-DD.pdf`.
- **In-App Auto-Updater:** Checks GitHub Releases (`zodiaczeen/QuotaSync`) and offers one-click **Update & Restart**.
- **Privacy-First:** Prompts, code, and replies are **never** read, stored, or transmitted — only timestamps, model IDs, and numeric token counts.

## Quick Start
1. Download `QuotaSync.exe` from the latest **Releases** page.
2. Run `QuotaSync.exe` on PC #1 and copy your generated **Room Code**.
3. Run `QuotaSync.exe` on PC #2, open **Pair & Setup**, enter a display name, paste the exact same **Room Code**, and click **Save & Sync**.

## Building & Releasing Updates
- Local build: `powershell -ExecutionPolicy Bypass -File build_exe.ps1`
- Publish new auto-updating release: `powershell -ExecutionPolicy Bypass -File release_update.ps1 -Version 1.2.0 -Notes "What changed"`
