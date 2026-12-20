import os
import re
import sqlite3
import tempfile
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

CREDIT_HANDLE = "Dev:@Poriot_ke"

EMAIL_RE = re.compile(r"([A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,})")
URL_SCHEME_RE = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]*://")


@dataclass
class FilterConfig:
    keywords: List[str] = field(default_factory=list)
    mode: str = "email"  # "email" | "user" | "both"
    combo_organization: str = "separate_and_combined"  # "separate_and_combined" | "single" | "per_keyword"
    enable_clean: bool = True
    group_by_domain: bool = True
    enable_dedupe: bool = True
    generate_combo: bool = True
    generate_ulp: bool = True
    include_credits: bool = True
    credit_handle: str = CREDIT_HANDLE
    output_dir: Path = field(default_factory=lambda: Path("output"))


@dataclass
class FilterStats:
    raw_ulp_lines: int = 0
    unique_ulp_lines: int = 0
    unique_combos: int = 0
    generated_files: List[str] = field(default_factory=list)


class DiskDeduplicator:
    def __init__(self, db_path: Path) -> None:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self.conn = sqlite3.connect(str(db_path), check_same_thread=False, timeout=30.0)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY)")
        self.conn.commit()

    def seen_or_add(self, key: str) -> bool:
        norm = key.strip().lower()
        if not norm:
            return True
        with self._lock:
            cur = self.conn.execute("INSERT OR IGNORE INTO seen (key) VALUES (?)", (norm,))
            return cur.rowcount == 0

    def commit(self) -> None:
        with self._lock:
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()


class AtomicTextWriter:
    def __init__(self, final_path: Path, include_credits: bool, credit_handle: str, label: str) -> None:
        self.final_path = final_path
        self.include_credits = include_credits
        self.credit_handle = credit_handle
        self.label = label
        self.final_path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(prefix=f".{final_path.name}.", suffix=".tmp", dir=str(final_path.parent))
        os.close(fd)
        self.tmp_path = Path(tmp_name)
        self._fh = self.tmp_path.open("w", encoding="utf-8", errors="replace", newline="\n")
        self.line_count = 0
        self._closed = False

        if self.include_credits:
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
            self._fh.write(f"# oskiol ULP Filter Pro | {self.credit_handle} | {self.label} | {ts}\n")

    def write_line(self, line: str) -> None:
        if self._closed:
            return
        self._fh.write(line.rstrip("\r\n") + "\n")
        self.line_count += 1

    def finalize(self, keep_if_empty: bool = False) -> Optional[Path]:
        if self._closed:
            return self.final_path if self.final_path.exists() else None
        if self.include_credits:
            self._fh.write(f"# End of {self.label} ({self.line_count} records) | {self.credit_handle}\n")
        self._fh.flush()
        os.fsync(self._fh.fileno())
        self._fh.close()
        self._closed = True

        if self.line_count == 0 and not keep_if_empty:
            self.tmp_path.unlink(missing_ok=True)
            return None

        os.replace(self.tmp_path, self.final_path)
        return self.final_path

    def abort(self) -> None:
        if not self._closed:
            self._fh.close()
            self._closed = True
        self.tmp_path.unlink(missing_ok=True)


def _compile_keyword_patterns(keywords: Iterable[str]) -> List[Tuple[str, re.Pattern]]:
    patterns: List[Tuple[str, re.Pattern]] = []
    for raw in keywords:
        kw = raw.strip()
        if not kw:
            continue
        escaped = re.escape(kw.lower())
        pat = re.compile(rf"(?<![a-z0-9]){escaped}(?![a-z0-9])", re.IGNORECASE)
        patterns.append((kw, pat))
    return patterns


def _parse_ulp_line(line: str, enable_clean: bool) -> Optional[Tuple[str, str, str, str]]:
    text = line.strip()
    if not text or text.startswith("#"):
        return None

    # Split from the right on the last colon so passwords containing colons stay intact.
    if ":" not in text:
        return None
    left, password = text.rsplit(":", 1)
    if enable_clean and (not left or not password or any(ch.isspace() for ch in password)):
        return None

    email_match = EMAIL_RE.search(left)
    if email_match:
        identity = email_match.group(1).lower()
        domain = identity.split("@", 1)[1]
        return ("email", identity, domain, password)

    # URL:user or host:user before password
    if "://" in left or "/" in left:
        candidate = left if URL_SCHEME_RE.match(left) else f"http://{left}"
        host_part = candidate.split("://", 1)[1].split("/", 1)[0]
        if "@" in host_part:
            creds_part, host_only = host_part.rsplit("@", 1)
            user = creds_part.split(":", 1)[0]
            domain = host_only.split(":", 1)[0].lower()
            if user and domain:
                return ("user", user, domain, password)
        domain = host_part.split(":", 1)[0].lower()
        return ("user", domain, domain, password)

    if enable_clean and any(ch.isspace() for ch in left):
        return None
    return ("user", left, "", password)


def _match_keywords(haystack: str, patterns: List[Tuple[str, re.Pattern]]) -> List[str]:
    if not patterns:
        return ["all"]
    return [kw for kw, pat in patterns if pat.search(haystack)]


def _sanitize_label(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "_", name.strip().lower()).strip("._")
    return cleaned or "default"


def execute_filter(
    file_paths: List[Path],
    config: FilterConfig,
    on_progress: Optional[Callable[[int, int, str], None]] = None,
) -> FilterStats:
    out_dir = Path(config.output_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    patterns = _compile_keyword_patterns(config.keywords)
    dedupe_db = out_dir / f".dedupe_{uuid.uuid4().hex[:8]}.sqlite"
    deduper = DiskDeduplicator(dedupe_db) if config.enable_dedupe else None

    stats = FilterStats()
    writers: Dict[str, AtomicTextWriter] = {}
    domain_writers: Dict[Tuple[str, str], AtomicTextWriter] = {}

    def get_writer(key: str, rel_name: str, label: str) -> AtomicTextWriter:
        if key not in writers:
            writers[key] = AtomicTextWriter(
                out_dir / rel_name,
                include_credits=config.include_credits,
                credit_handle=config.credit_handle,
                label=label,
            )
        return writers[key]

    def get_domain_writer(base_name: str, domain: str) -> AtomicTextWriter:
        safe_dom = _sanitize_label(domain or "unknown")
        key = (base_name, safe_dom)
        if key not in domain_writers:
            group_dir = out_dir / f"grouped_{base_name}"
            domain_writers[key] = AtomicTextWriter(
                group_dir / f"{safe_dom}.txt",
                include_credits=config.include_credits,
                credit_handle=config.credit_handle,
                label=f"domain:{safe_dom}",
            )
        return domain_writers[key]

    total = len(file_paths)
    try:
        for idx, src in enumerate(file_paths, start=1):
            src_path = Path(src)
            if not src_path.is_file():
                continue
            base_name = _sanitize_label(src_path.stem)

            with src_path.open("r", encoding="utf-8", errors="replace") as fh:
                for raw_line in fh:
                    parsed = _parse_ulp_line(raw_line, config.enable_clean)
                    if not parsed:
                        continue
                    kind, identity, domain, password = parsed
                    if config.mode == "email" and kind != "email":
                        continue
                    if config.mode == "user" and kind == "email":
                        continue

                    haystack = f"{raw_line} {domain}"
                    matched_kws = _match_keywords(haystack, patterns)
                    if not matched_kws:
                        continue

                    stats.raw_ulp_lines += 1
                    combo = f"{identity}:{password}"
                    ulp_line = raw_line.strip()

                    is_dup_ulp = deduper.seen_or_add(f"ulp:{ulp_line}") if deduper else False
                    if not is_dup_ulp:
                        stats.unique_ulp_lines += 1

                    is_dup_combo = deduper.seen_or_add(f"combo:{combo}") if deduper else False
                    if not is_dup_combo:
                        stats.unique_combos += 1

                    if config.generate_ulp and not is_dup_ulp:
                        if config.combo_organization == "single":
                            get_writer("ulp_all", "ulp_filtered.txt", "ulp_filtered").write_line(ulp_line)
                        else:
                            get_writer(f"ulp_{base_name}", f"ulp_{base_name}.txt", f"ulp_{base_name}").write_line(ulp_line)

                    if config.generate_combo and not is_dup_combo:
                        if config.combo_organization == "single":
                            get_writer("combo_all", "combo_filtered.txt", "combo_filtered").write_line(combo)
                        elif config.combo_organization == "per_keyword":
                            for kw in matched_kws:
                                skw = _sanitize_label(kw)
                                get_writer(f"combo_kw_{skw}", f"combo_{skw}.txt", f"combo_{skw}").write_line(combo)
                        else:
                            get_writer(f"combo_{base_name}", f"combo_{base_name}.txt", f"combo_{base_name}").write_line(combo)
                            get_writer("combo_combined", "combo_combined.txt", "combo_combined").write_line(combo)

                    if config.group_by_domain and domain and not is_dup_combo:
                        get_domain_writer(base_name, domain).write_line(combo)

            if deduper:
                deduper.commit()
            if on_progress:
                on_progress(idx, total, src_path.name)

        for key, writer in writers.items():
            final = writer.finalize(keep_if_empty=False)
            if final:
                stats.generated_files.append(str(final.relative_to(out_dir)))

        for (_, _), writer in domain_writers.items():
            final = writer.finalize(keep_if_empty=False)
            if final:
                stats.generated_files.append(str(final.relative_to(out_dir)))

        return stats
    except Exception:
        for writer in writers.values():
            writer.abort()
        for writer in domain_writers.values():
            writer.abort()
        raise
    finally:
        if deduper:
            deduper.close()
        for suffix in ("", "-wal", "-shm"):
            p = Path(f"{dedupe_db}{suffix}")
            p.unlink(missing_ok=True)


def _prompt_cli() -> FilterConfig:
    print(f"oskiol ULP Filter Pro — {CREDIT_HANDLE}")
    raw_kw = input("Keywords (comma-separated, blank for all): ").strip()
    keywords = [k.strip() for k in raw_kw.split(",") if k.strip()]
    mode = (input("Mode [email/user/both] (default email): ").strip() or "email").lower()
    out_dir = Path(input("Output dir (default ./output): ").strip() or "./output")
    return FilterConfig(keywords=keywords, mode=mode, output_dir=out_dir)


def main() -> None:
    cfg = _prompt_cli()
    ulp_dir = Path("ULP")
    files = sorted(ulp_dir.glob("*.txt")) if ulp_dir.is_dir() else []
    if not files:
        print("No .txt files found in ./ULP")
        return
    t0 = time.monotonic()
    stats = execute_filter(files, cfg)
    elapsed = time.monotonic() - t0
    print(
        f"Done in {elapsed:.1f}s | raw={stats.raw_ulp_lines} "
        f"unique_ulp={stats.unique_ulp_lines} unique_combos={stats.unique_combos} "
        f"files={len(stats.generated_files)} | {CREDIT_HANDLE}"
    )


if __name__ == "__main__":
    main()
