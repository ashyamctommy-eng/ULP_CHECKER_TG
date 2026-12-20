# oskiol ULP Filter Pro (`Dev:@Poriot_ke`)

A streaming Python CLI and Telegram MTProto worker for filtering large `.txt` ULP dumps, extracting `email:pass` / `user:pass` / `both` combos, grouping domains, deduplicating with SQLite, and delivering outputs with embedded attribution (`Dev:@Poriot_ke`).

---

## Features

- **Streaming Filter Engine (`ulp_filter.py`)**: Processes large `.txt` inputs line-by-line with atomic temp-file swaps (`os.replace`) and optional SQLite-backed case-insensitive deduplication (`DiskDeduplicator`).
- **Credential & Domain Accuracy**: Handles scheme-less hosts, preserves colons inside passwords, applies word-boundary keyword matching, and writes domain-grouped buckets to `grouped_<base_name>/`.
- **Embedded Credits**: Prepends UTC/stream/record headers and appends footers featuring `Dev:@Poriot_ke` (toggleable via `--no-credits` or the bot toggle).
- **MTProto Telegram Bot (`bot.py`)**: Downloads and uploads large `.txt` files and `.zip` archives via Telethon, exposes `/start`, `/help`, and `/stats`, attaches the banner URL on menu views, and persists sessions/queues in SQLite.
- **Retention & Concurrency Controls**: Background worker queue (`MAX_CONCURRENT_JOBS`) plus periodic pruning (`RETENTION_HOURS`) for expired jobs and uploads.

---

## Project Layout

```text
.
├── bot.py                        # Telethon MTProto bot with /start banner, /help, inline controls
├── ulp_filter.py                 # Core streaming CLI & library (FilterConfig, execute_filter)
├── test_bot_filter_mtproto.py    # pytest smoke tests for StateStore, retention, and menu
├── requirements.txt              # Python dependencies
├── Procfile                      # Railway worker entrypoint
├── railway.json                  # Railway deploy configuration
└── ULP/                          # Local input folder for CLI mode
