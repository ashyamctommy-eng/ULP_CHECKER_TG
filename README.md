<div align="center">

# oskiol ULP Filter Pro
**Streaming ULP credential filter & Telethon MTProto worker for 200 MB+ dumps**

[![Python](https://img.shields.io/badge/Python-3.10+-3776AB?style=for-the-badge&logo=python&logoColor=white)](#)
[![Transport](https://img.shields.io/badge/MTProto-Telethon-26A5E4?style=for-the-badge&logo=telegram&logoColor=white)](#)
[![Deploy](https://img.shields.io/badge/Deploy-Railway-0B0D0E?style=for-the-badge&logo=railway&logoColor=white)](#railway-deploy)
[![Credit](https://img.shields.io/badge/Credit-Dev%3A%40Poriot__ke-111827?style=for-the-badge)](#)

<img src="https://wsrv.nl/?fit=cover&h=200&output=jpg&q=88&url=https%3A//cdn.waifu.best/7754.jpg&w=200" width="120" height="120" alt="Bot Banner" />

</div>

<table>
  <tr>
    <td><b>Engine</b></td>
    <td><code>ulp_filter.py</code> — streaming line reader, word-boundary regex matching, SQLite dedupe, domain grouping (<code>grouped_*</code>), atomic <code>os.replace</code> writes</td>
  </tr>
  <tr>
    <td><b>Bot</b></td>
    <td><code>bot.py</code> — Telethon MTProto transfers, <code>/start</code> banner menu, <code>/help</code>, <code>/stats</code>, async worker queue, auto-zipped domain folders</td>
  </tr>
  <tr>
    <td><b>Deploy</b></td>
    <td><code>requirements.txt</code>, <code>Procfile</code>, <code>railway.json</code> — single-replica background worker with persistent volume</td>
  </tr>
</table>

```bash
pip install -r requirements.txt
python ulp_filter.py   # CLI mode
python bot.py          # MTProto Telegram bot

<details>
<summary><b>Environment Variables</b></summary>
| Key | Required | Default |
|---|---|---|
| BOT_TOKEN | Yes | @BotFather token |
| API_ID / API_HASH | Yes | Telegram MTProto API credentials |
| DATA_DIR | No | ./bot_data |
| DB_PATH | No | $DATA_DIR/bot_state.sqlite |
| ALLOWED_USER_IDS | No | Comma-separated allowlist |
| TELETHON_SESSION | No | Optional StringSession |
| MAX_FILE_BYTES | No | 536870912 (512 MB) |
| RETENTION_HOURS | No | 24 |
| MAX_CONCURRENT_JOBS | No | 2 |
| RAILWAY_RUN_UID | No | Optional volume UID override |
</details>
<details>
<summary><b>Railway Deploy</b></summary>
 * Keep requirements.txt (<code>telethon>=1.36.0</code>), Procfile (<code>worker: python bot.py</code>), and railway.json at repo root.
 * Attach a <b>Volume</b> at <code>/data</code> (<b>1 replica</b>).
 * Set <code>BOT_TOKEN</code>, <code>API_ID</code>, <code>API_HASH</code>, <code>DATA_DIR=/data</code>, <code>DB_PATH=/data/bot_state.sqlite</code>, then deploy.
</details>
> Attribution: Dev:@Poriot_ke
> 

