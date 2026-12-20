# oskiol ULP Filter Pro (`Dev:@Poriot_ke`)

Streaming Python CLI and Telethon MTProto Telegram bot for filtering large `.txt` ULP dumps with SQLite deduplication, domain grouping, and embedded `Dev:@Poriot_ke` credits.

## Quick Run
```bash
pip install telethon>=1.36.0
python ulp_filter.py          # CLI
python bot.py                 # MTProto bot (/start, /help, /stats)

Env Vars
BOT_TOKEN, API_ID, API_HASH, DATA_DIR=/data, DB_PATH=/data/bot_state.sqlite, ALLOWED_USER_IDS (optional: TELETHON_SESSION, RETENTION_HOURS, MAX_CONCURRENT_JOBS).
Railway Deploy
 * Add requirements.txt (telethon>=1.36.0) and Procfile (worker: python bot.py).
 * Attach a persistent Volume at /data (1 replica).
 * Set the env vars above and deploy.

