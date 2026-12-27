# Universal Ignore Guide (QuotaSync + Clash Studio / BaseLens)

This document lists paths and file types that AI agents, searches, and contributors must **skip** to prevent context bloat, slow indexing, accidental binary reads, and secret leaks. The machine-readable companion is `.geminiignore`.

## 1. Python / Node Environments & Caches
- `.venv/`, `venv/`, `env/`
- `__pycache__/`, `*.pyc`, `*.pyo`, `.pytest_cache/`, `.mypy_cache/`
- `node_modules/`, `.cache/`

**Why:** Thousands of third-party files drown out source code and waste tokens.

## 2. Build Outputs & Installers
- `dist/`, `build/`, `Output/`, `*.spec`
- `*.exe`, `*.dll`, `*.so`, `*.apk`, `*.msi`

**Why:** Compiled binaries cannot be meaningfully read as text (only check existence/size/timestamp via PowerShell).

## 3. ML Weights, Datasets & Extracted Game Assets
- `*.onnx`, `*.pt`, `*.pth`, `*.ckpt`, `*.safetensors`, `*.engine`
- `*.zip`, `*.tar`, `*.tar.gz`, `*.7z`
- `synth_*/`, `retrain_*/`, `dataset*/`, `runs/`, `yolo_runs/`
- `sc2_tools/extracted*/`

**Why:** Multi-hundred-megabyte binaries and generated training data explode token usage and git history.

## 4. Runtime User Data, Databases, Logs & Media
- `*.db`, `*.db-wal`, `*.db-shm`, `*.sqlite`, `*.sqlite3`
- `*.log`, `*.jsonl` (including Antigravity transcripts)
- `browser_profile/`, `reports/`
- `*.png`, `*.jpg`, `*.jpeg`, `*.webp`, `*.mp4`, `*.mkv`, `*.pdf` (only read a specific image/PDF when explicitly asked)

**Why:** Ephemeral runtime state, large logs, and media bloat context.

## 5. Secrets & Credentials
- `.env`, `.env.*`
- `*token*`, `*secret*`, `*credential*`, `*.pem`, `*.key`
- `kaggle.json`, `client_secret*.json`

**Why:** Never read, print, commit, or transmit credentials or API keys.

## 6. Nested / Unrelated Subprojects
- Keep `d:\github\cocbot\QuotaSync` isolated as its own standalone git repo — never stage or commit its files inside parent `d:\github\cocbot`.
- Never touch running `FarmBot5` / LDPlayer (`emulator-5554`) files or processes when working on QuotaSync or Clash Studio.
