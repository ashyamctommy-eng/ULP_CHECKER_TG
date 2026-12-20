import asyncio
import logging
import os
import shutil
import sqlite3
import threading
import time
import uuid
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

from telethon import Button, TelegramClient, events
from telethon.errors import MessageNotModifiedError
from telethon.sessions import StringSession

try:
    from ulp_filter import FilterConfig, execute_filter
except ImportError as exc:  # pragma: no cover
    raise ImportError(
        "ulp_filter.py must be importable on PYTHONPATH alongside bot.py"
    ) from exc

CREDIT_HANDLE = "Dev:@Poriot_ke"
BANNER_URL = (
    "https://wsrv.nl/?fit=cover&h=200&output=jpg&q=88&"
    "url=https%3A//cdn.waifu.best/7754.jpg&w=200"
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ulp_mtproto_bot")

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
API_ID = int(os.getenv("API_ID", "0") or "0")
API_HASH = os.getenv("API_HASH", "").strip()
STRING_SESSION = os.getenv("TELETHON_SESSION", "").strip()

DATA_DIR = Path(os.getenv("DATA_DIR", Path(__file__).resolve().parent / "bot_data"))
DB_PATH = Path(os.getenv("DB_PATH", DATA_DIR / "bot_state.sqlite"))
MAX_FILE_BYTES = int(os.getenv("MAX_FILE_BYTES", str(512 * 1024 * 1024)))
RETENTION_HOURS = float(os.getenv("RETENTION_HOURS", "24"))
MAX_CONCURRENT_JOBS = int(os.getenv("MAX_CONCURRENT_JOBS", "2"))

ALLOWED_IDS: Set[int] = {
    int(x.strip()) for x in os.getenv("ALLOWED_USER_IDS", "").split(",") if x.strip().isdigit()
}


@dataclass
class SessionState:
    user_id: int
    keywords: List[str]
    awaiting_keywords: bool = False
    mode: str = "email"
    org: str = "separate_and_combined"
    output: str = "both"
    clean: bool = True
    group: bool = True
    dedupe: bool = True
    credits: bool = True
    busy: bool = False


class StateStore:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(str(path), check_same_thread=False, timeout=30.0)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                user_id INTEGER PRIMARY KEY,
                keywords TEXT NOT NULL DEFAULT '',
                mode TEXT NOT NULL DEFAULT 'email',
                org TEXT NOT NULL DEFAULT 'separate_and_combined',
                output_mode TEXT NOT NULL DEFAULT 'both',
                clean_flag INTEGER NOT NULL DEFAULT 1,
                group_flag INTEGER NOT NULL DEFAULT 1,
                dedupe_flag INTEGER NOT NULL DEFAULT 1,
                credits_flag INTEGER NOT NULL DEFAULT 1
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS queued_files (
                id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                orig_name TEXT NOT NULL,
                disk_path TEXT NOT NULL,
                size_bytes INTEGER NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        self.conn.execute(
            """
            CREATE TABLE IF NOT EXISTS jobs (
                job_id TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                status TEXT NOT NULL,
                created_at REAL NOT NULL,
                job_dir TEXT NOT NULL,
                summary TEXT NOT NULL DEFAULT ''
            )
            """
        )
        self.conn.commit()

    def get_session(self, user_id: int) -> SessionState:
        with self._lock:
            row = self.conn.execute(
                """
                SELECT keywords, mode, org, output_mode, clean_flag, group_flag, dedupe_flag, credits_flag
                FROM sessions WHERE user_id = ?
                """,
                (user_id,),
            ).fetchone()
            if not row:
                self.conn.execute("INSERT OR IGNORE INTO sessions (user_id) VALUES (?)", (user_id,))
                self.conn.commit()
                return SessionState(user_id=user_id, keywords=[])
            kws = [k for k in row[0].split(",") if k]
            return SessionState(
                user_id=user_id,
                keywords=kws,
                mode=row[1],
                org=row[2],
                output=row[3],
                clean=bool(row[4]),
                group=bool(row[5]),
                dedupe=bool(row[6]),
                credits=bool(row[7]),
            )

    def save_session(self, state: SessionState) -> None:
        with self._lock:
            self.conn.execute(
                """
                INSERT INTO sessions (user_id, keywords, mode, org, output_mode, clean_flag, group_flag, dedupe_flag, credits_flag)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    keywords=excluded.keywords,
                    mode=excluded.mode,
                    org=excluded.org,
                    output_mode=excluded.output_mode,
                    clean_flag=excluded.clean_flag,
                    group_flag=excluded.group_flag,
                    dedupe_flag=excluded.dedupe_flag,
                    credits_flag=excluded.credits_flag
                """,
                (
                    state.user_id,
                    ",".join(state.keywords),
                    state.mode,
                    state.org,
                    state.output,
                    int(state.clean),
                    int(state.group),
                    int(state.dedupe),
                    int(state.credits),
                ),
            )
            self.conn.commit()

    def add_file(self, user_id: int, orig_name: str, disk_path: Path, size_bytes: int) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO queued_files (id, user_id, orig_name, disk_path, size_bytes, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                (uuid.uuid4().hex, user_id, orig_name, str(disk_path), size_bytes, time.time()),
            )
            self.conn.commit()

    def list_files(self, user_id: int) -> List[Tuple[str, Path, int]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT id, orig_name, disk_path, size_bytes FROM queued_files WHERE user_id = ? ORDER BY created_at ASC",
                (user_id,),
            ).fetchall()
            valid: List[Tuple[str, Path, int]] = []
            stale_ids: List[str] = []
            for fid, name, p_str, sz in rows:
                p = Path(p_str)
                if p.exists():
                    valid.append((name, p, sz))
                else:
                    stale_ids.append(fid)
            if stale_ids:
                self.conn.executemany("DELETE FROM queued_files WHERE id = ?", [(i,) for i in stale_ids])
                self.conn.commit()
            return valid

    def clear_files(self, user_id: int) -> None:
        with self._lock:
            rows = self.conn.execute("SELECT disk_path FROM queued_files WHERE user_id = ?", (user_id,)).fetchall()
            for (p_str,) in rows:
                Path(p_str).unlink(missing_ok=True)
            self.conn.execute("DELETE FROM queued_files WHERE user_id = ?", (user_id,))
            self.conn.commit()

    def create_job(self, job_id: str, user_id: int, job_dir: Path) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO jobs (job_id, user_id, status, created_at, job_dir) VALUES (?, ?, 'queued', ?, ?)",
                (job_id, user_id, time.time(), str(job_dir)),
            )
            self.conn.commit()

    def update_job(self, job_id: str, status: str, summary: str = "") -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE jobs SET status = ?, summary = ? WHERE job_id = ?",
                (status, summary, job_id),
            )
            self.conn.commit()

    def prune_old_artifacts(self, max_age_hours: float) -> Tuple[int, int]:
        cutoff = time.time() - (max_age_hours * 3600.0)
        removed_jobs = 0
        removed_files = 0
        with self._lock:
            job_rows = self.conn.execute("SELECT job_id, job_dir FROM jobs WHERE created_at < ?", (cutoff,)).fetchall()
            for job_id, jdir in job_rows:
                p = Path(jdir)
                if p.exists():
                    shutil.rmtree(p, ignore_errors=True)
                self.conn.execute("DELETE FROM jobs WHERE job_id = ?", (job_id,))
                removed_jobs += 1

            file_rows = self.conn.execute(
                "SELECT id, disk_path FROM queued_files WHERE created_at < ?", (cutoff,)
            ).fetchall()
            for fid, p_str in file_rows:
                Path(p_str).unlink(missing_ok=True)
                self.conn.execute("DELETE FROM queued_files WHERE id = ?", (fid,))
                removed_files += 1
            self.conn.commit()
        return removed_jobs, removed_files


store = StateStore(DB_PATH)
BUSY_USERS: Set[int] = set()
JOB_QUEUE: asyncio.Queue = asyncio.Queue()


def is_authorized(user_id: Optional[int]) -> bool:
    return not ALLOWED_IDS or (user_id is not None and user_id in ALLOWED_IDS)


def format_size(num_bytes: int) -> str:
    if num_bytes >= 1024 * 1024:
        return f"{num_bytes / (1024 * 1024):.1f} MB"
    return f"{num_bytes / 1024:.1f} KB"


def build_help_text() -> Tuple[str, List[List[Any]]]:
    text = (
        f"**oskiol ULP Filter Pro — Help**\n"
        f"`{CREDIT_HANDLE}`\n\n"
        "1. **Upload:** Send one or more `.txt` ULP files (downloaded via MTProto).\n"
        "2. **Keywords:** Tap **Set Keywords** or send comma-separated domains/terms (e.g. `paypal.com, gmail`).\n"
        "3. **Mode:** `email` (`email:pass`), `user` (`user:pass`), or `both`.\n"
        "4. **Output:** `combo`, `ulp`, or `both` (`grouped_*` folders are zipped automatically).\n"
        "5. **Toggles:** **Clean** drops unreadable lines, **Group** splits domains, **Dedupe** runs SQLite dedup, **Credits** embeds attribution.\n"
        "6. **Commands:** `/start`, `/help`, `/stats`.\n"
        "7. **Scan:** Tap **▶ Run Scan** to queue the job."
    )
    buttons = [[Button.inline("← Back to Menu", b"back_menu")]]
    return text, buttons


def build_menu(state: SessionState) -> Tuple[str, List[List[Any]]]:
    files = store.list_files(state.user_id)
    total_bytes = sum(sz for _, _, sz in files)
    kw_text = ", ".join(state.keywords) if state.keywords else "(not set)"
    text = (
        f"**oskiol ULP Filter Pro — MTProto**\n"
        f"`{CREDIT_HANDLE}`\n\n"
        f"• Files queued: **{len(files)}** ({format_size(total_bytes)})\n"
        f"• Keywords: `{kw_text}`\n"
        f"• Mode: **{state.mode}** | Org: **{state.org}** | Out: **{state.output}**\n"
        f"• Clean: **{'ON' if state.clean else 'OFF'}** | Group: **{'ON' if state.group else 'OFF'}** | "
        f"Dedupe: **{'ON' if state.dedupe else 'OFF'}** | Credits: **{'ON' if state.credits else 'OFF'}**\n\n"
        "Send `.txt` ULP files up to MTProto limits, set keywords, then tap **Run Scan**."
    )
    buttons = [
        [Button.inline("Set Keywords", b"ask_kw"), Button.inline("Clear Files", b"clear_files")],
        [Button.inline(f"Mode: {state.mode}", b"cycle_mode"), Button.inline(f"Out: {state.output}", b"cycle_out")],
        [
            Button.inline(f"Clean: {'Y' if state.clean else 'N'}", b"toggle_clean"),
            Button.inline(f"Group: {'Y' if state.group else 'N'}", b"toggle_group"),
            Button.inline(f"Dedupe: {'Y' if state.dedupe else 'N'}", b"toggle_dedupe"),
        ],
        [
            Button.inline("Help", b"show_help"),
            Button.inline(f"Credits: {'Y' if state.credits else 'N'}", b"toggle_credits"),
            Button.inline("▶ Run Scan", b"run_scan"),
        ],
        [Button.url("Banner Preview", BANNER_URL)],
    ]
    return text, buttons


def zip_grouped_folder(grouped_dir: Path, zip_path: Path) -> Path:
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(grouped_dir.rglob("*")):
            if file_path.is_file():
                zf.write(file_path, arcname=file_path.relative_to(grouped_dir.parent))
    return zip_path


async def safe_send_banner(client: TelegramClient, chat_id: int, text: str, buttons: Any) -> Any:
    try:
        return await client.send_file(chat_id, file=BANNER_URL, caption=text, buttons=buttons)
    except Exception:
        logger.warning("Banner URL send failed; falling back to text menu")
        return await client.send_message(chat_id, text, buttons=buttons)


async def safe_edit_message(client: TelegramClient, chat_id: int, message_id: int, text: str, buttons: Any = None) -> None:
    try:
        await client.edit_message(chat_id, message_id, text, buttons=buttons)
    except MessageNotModifiedError:
        pass
    except Exception:
        pass


async def job_worker(client: TelegramClient, worker_id: int) -> None:
    logger.info("Worker %d started", worker_id)
    while True:
        chat_id, user_id, job_id, status_msg = await JOB_QUEUE.get()
        try:
            state = store.get_session(user_id)
            queued = store.list_files(user_id)
            file_paths = [p for _, p, _ in queued]
            job_dir = DATA_DIR / str(user_id) / "jobs" / job_id
            job_dir.mkdir(parents=True, exist_ok=True)
            store.create_job(job_id, user_id, job_dir)
            store.update_job(job_id, "running")

            cfg = FilterConfig(
                keywords=list(state.keywords),
                mode=state.mode,
                combo_organization=state.org,
                enable_clean=state.clean,
                group_by_domain=(state.mode in ("email", "both")) and state.group,
                enable_dedupe=state.dedupe,
                generate_combo=state.output in ("combo", "both"),
                generate_ulp=state.output in ("ulp", "both"),
                include_credits=state.credits,
                credit_handle=CREDIT_HANDLE,
                output_dir=job_dir,
            )

            loop = asyncio.get_running_loop()
            last_edit = 0.0

            def on_progress(done: int, total: int, name: str) -> None:
                nonlocal last_edit
                now = time.monotonic()
                if now - last_edit >= 2.0 or done == total:
                    last_edit = now
                    if not loop.is_closed():
                        asyncio.run_coroutine_threadsafe(
                            safe_edit_message(
                                client,
                                chat_id,
                                status_msg.id,
                                f"Scanning [{done}/{total}] `{name}`...\n{CREDIT_HANDLE}",
                            ),
                            loop,
                        )

            stats = await asyncio.to_thread(execute_filter, file_paths, cfg, on_progress)

            if stats.raw_ulp_lines == 0:
                store.update_job(job_id, "empty", "0 matches")
                await safe_edit_message(client, chat_id, status_msg.id, f"No matches found.\n{CREDIT_HANDLE}")
                continue

            summary = (
                f"Done (`{job_id}`)\n"
                f"Raw: **{stats.raw_ulp_lines}** | Unique ULP: **{stats.unique_ulp_lines}** | "
                f"Unique combos: **{stats.unique_combos}**\n{CREDIT_HANDLE}"
            )
            store.update_job(job_id, "completed", summary)
            await safe_edit_message(client, chat_id, status_msg.id, summary)

            sent_archives: Set[str] = set()
            for rel_path in stats.generated_files:
                target = job_dir / rel_path
                if rel_path.startswith("grouped_"):
                    group_root = job_dir / rel_path.split("/", 1)[0]
                    archive_path = job_dir / f"{group_root.name}.zip"
                    if str(archive_path) not in sent_archives and group_root.exists():
                        await asyncio.to_thread(zip_grouped_folder, group_root, archive_path)
                        sent_archives.add(str(archive_path))
                        await client.send_file(
                            chat_id,
                            file=str(archive_path),
                            caption=f"{archive_path.name} | {CREDIT_HANDLE}",
                        )
                    continue

                if target.is_file():
                    await client.send_file(
                        chat_id,
                        file=str(target),
                        caption=f"{target.name} | {CREDIT_HANDLE}",
                    )
        except Exception as exc:
            logger.exception("Job %s failed", job_id)
            store.update_job(job_id, "failed", str(exc))
            await safe_edit_message(client, chat_id, status_msg.id, f"Job `{job_id}` failed: {exc}")
        finally:
            BUSY_USERS.discard(user_id)
            JOB_QUEUE.task_done()


async def cleanup_loop() -> None:
    while True:
        await asyncio.sleep(3600)
        jobs_removed, files_removed = store.prune_old_artifacts(RETENTION_HOURS)
        if jobs_removed or files_removed:
            logger.info("Pruned %d expired jobs and %d expired uploads", jobs_removed, files_removed)


def main() -> None:
    if not BOT_TOKEN or not API_ID or not API_HASH:
        raise RuntimeError("BOT_TOKEN, API_ID, and API_HASH are required for MTProto mode")

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    session_arg: Any = StringSession(STRING_SESSION) if STRING_SESSION else str(DATA_DIR / "mtproto_bot")
    client = TelegramClient(session_arg, API_ID, API_HASH)

    awaiting_kw_users: Set[int] = set()

    @client.on(events.NewMessage(pattern=r"^/start$"))
    async def handle_start(event: events.NewMessage.Event) -> None:
        if not is_authorized(event.sender_id):
            return
        state = store.get_session(event.sender_id)
        text, buttons = build_menu(state)
        await safe_send_banner(client, event.chat_id, text, buttons)

    @client.on(events.NewMessage(pattern=r"^/help$"))
    async def handle_help(event: events.NewMessage.Event) -> None:
        if not is_authorized(event.sender_id):
            return
        text, buttons = build_help_text()
        await safe_send_banner(client, event.chat_id, text, buttons)

    @client.on(events.NewMessage(pattern=r"^/stats$"))
    async def handle_stats(event: events.NewMessage.Event) -> None:
        if not is_authorized(event.sender_id):
            return
        files = store.list_files(event.sender_id)
        total = sum(sz for _, _, sz in files)
        await event.respond(
            f"Queue: **{len(files)}** files (**{format_size(total)}**)\n"
            f"Active jobs: **{len(BUSY_USERS)}** | Queue depth: **{JOB_QUEUE.qsize()}**\n"
            f"{CREDIT_HANDLE}"
        )

    @client.on(events.NewMessage(func=lambda e: bool(e.document)))
    async def handle_document(event: events.NewMessage.Event) -> None:
        if not is_authorized(event.sender_id):
            return
        doc = event.document
        orig_name = "upload.txt"
        for attr in doc.attributes:
            file_name = getattr(attr, "file_name", None)
            if file_name:
                orig_name = file_name
                break
        if not orig_name.lower().endswith(".txt"):
            await event.respond("Only `.txt` ULP files are accepted.")
            return
        if doc.size > MAX_FILE_BYTES:
            await event.respond(f"File exceeds {format_size(MAX_FILE_BYTES)} cap.")
            return

        upload_dir = DATA_DIR / str(event.sender_id) / "uploads"
        upload_dir.mkdir(parents=True, exist_ok=True)
        dest = upload_dir / f"{uuid.uuid4().hex[:8]}_{Path(orig_name).name}"

        progress_msg = await event.respond(f"Downloading `{orig_name}` ({format_size(doc.size)}) via MTProto...")
        last_update = 0.0

        async def dl_progress(current: int, total: int) -> None:
            nonlocal last_update
            now = time.monotonic()
            if now - last_update >= 3.0 or current == total:
                last_update = now
                pct = int((current / total) * 100) if total else 0
                await safe_edit_message(client, event.chat_id, progress_msg.id, f"Downloading `{orig_name}`: **{pct}%**")

        await event.download_media(file=str(dest), progress_callback=dl_progress)
        store.add_file(event.sender_id, orig_name, dest, dest.stat().st_size)
        awaiting_kw_users.add(event.sender_id)

        state = store.get_session(event.sender_id)
        text, buttons = build_menu(state)
        await safe_edit_message(
            client,
            event.chat_id,
            progress_msg.id,
            f"Queued `{orig_name}` ({format_size(dest.stat().st_size)}). Send comma-separated keywords or use controls.\n\n{text}",
            buttons=buttons,
        )

    @client.on(events.NewMessage(func=lambda e: bool(e.raw_text) and not e.document and not e.raw_text.startswith("/")))
    async def handle_text(event: events.NewMessage.Event) -> None:
        if not is_authorized(event.sender_id):
            return
        kws = [k.strip() for k in event.raw_text.split(",") if k.strip()]
        if not kws:
            await event.respond("Provide at least one keyword.")
            return
        state = store.get_session(event.sender_id)
        state.keywords = kws
        store.save_session(state)
        awaiting_kw_users.discard(event.sender_id)
        text, buttons = build_menu(state)
        await safe_send_banner(client, event.chat_id, f"Keywords saved.\n\n{text}", buttons)

    @client.on(events.CallbackQuery)
    async def handle_callback(event: events.CallbackQuery.Event) -> None:
        sender_id = event.sender_id
        if not is_authorized(sender_id):
            return
        data = event.data.decode("utf-8", errors="ignore")
        state = store.get_session(sender_id)

        if data == "show_help":
            text, buttons = build_help_text()
            await event.answer("Help")
            await safe_edit_message(client, event.chat_id, event.message_id, text, buttons=buttons)
            return
        if data == "back_menu":
            text, buttons = build_menu(state)
            await event.answer("Menu")
            await safe_edit_message(client, event.chat_id, event.message_id, text, buttons=buttons)
            return
        if data == "ask_kw":
            awaiting_kw_users.add(sender_id)
            await event.answer("Send comma-separated keywords")
            await event.respond("Send comma-separated keywords (e.g. `paypal.com, gmail, netflix`).")
            return
        if data == "clear_files":
            store.clear_files(sender_id)
            await event.answer("Files cleared")
        elif data == "cycle_mode":
            order = ["email", "user", "both"]
            state.mode = order[(order.index(state.mode) + 1) % len(order)]
            store.save_session(state)
            await event.answer(f"Mode: {state.mode}")
        elif data == "cycle_out":
            order = ["combo", "ulp", "both"]
            state.output = order[(order.index(state.output) + 1) % len(order)]
            store.save_session(state)
            await event.answer(f"Output: {state.output}")
        elif data == "toggle_clean":
            state.clean = not state.clean
            store.save_session(state)
            await event.answer(f"Clean: {state.clean}")
        elif data == "toggle_group":
            state.group = not state.group
            store.save_session(state)
            await event.answer(f"Group: {state.group}")
        elif data == "toggle_dedupe":
            state.dedupe = not state.dedupe
            store.save_session(state)
            await event.answer(f"Dedupe: {state.dedupe}")
        elif data == "toggle_credits":
            state.credits = not state.credits
            store.save_session(state)
            await event.answer(f"Credits: {state.credits}")
        elif data == "run_scan":
            if sender_id in BUSY_USERS:
                await event.answer("Scan already running", alert=True)
                return
            if not store.list_files(sender_id):
                await event.answer("Upload a .txt file first", alert=True)
                return
            if not state.keywords:
                await event.answer("Set keywords first", alert=True)
                return
            BUSY_USERS.add(sender_id)
            job_id = uuid.uuid4().hex[:10]
            status_msg = await event.respond(f"Queued scan `{job_id}`...\n{CREDIT_HANDLE}")
            await JOB_QUEUE.put((event.chat_id, sender_id, job_id, status_msg))
            await event.answer("Scan queued")
            return

        text, buttons = build_menu(state)
        await safe_edit_message(client, event.chat_id, event.message_id, text, buttons=buttons)

    async def runner() -> None:
        await client.start(bot_token=BOT_TOKEN)
        workers = [asyncio.create_task(job_worker(client, i)) for i in range(MAX_CONCURRENT_JOBS)]
        cleaner = asyncio.create_task(cleanup_loop())
        logger.info("MTProto ULP bot running (%s)", CREDIT_HANDLE)
        try:
            await client.run_until_disconnected()
        finally:
            for w in workers:
                w.cancel()
            cleaner.cancel()

    asyncio.run(runner())


if __name__ == "__main__":
    main()
