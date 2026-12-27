import atexit
import contextlib
import os
import sys
import csv
import json
import queue
import sqlite3
import threading
import logging
import datetime
import shutil
import weakref
import zlib
from typing import Dict, Any, Optional, Tuple, List, Set

try:
    import fcntl
except ImportError:
    fcntl = None

try:
    csv.field_size_limit(min(sys.maxsize, 2147483647))
except Exception:
    pass

IST_TZ = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

def get_now_ist() -> datetime.datetime:
    """Returns the current datetime in Indian Standard Time (IST, UTC+5:30)."""
    return datetime.datetime.now(IST_TZ)

def _to_ist(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> datetime.datetime:
    """Converts a datetime (or current wall time) to IST (UTC+5:30)."""
    dt = current_dt or now_dt
    if dt is None:
        return get_now_ist()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=IST_TZ)
    return dt.astimezone(IST_TZ)

def is_5am_ist_cutoff(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST (UTC+5:30) is within the daily midnight cutoff window (00:00:00 - 00:04:59 IST).
    Ingestion / sheet cleanup refreshes domains at 12:00 AM IST, so any pipeline running in this window must halt.
    """
    dt = _to_ist(current_dt, now_dt)
    return dt.hour == 0 and dt.minute < 5

is_cutoff_window = is_5am_ist_cutoff

def is_tc_gen_cutoff_window(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST is >= 22:45:00 (or inside 00:00-00:04:59 cutoff).
    After 22:45 IST, no NEW Tech Crawler jobs are submitted so late jobs are not orphaned in
    PROCESSING at midnight; existing TC polling, Waterfall fallback, NIM, and Gemini continue.
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 0 and dt.minute < 5:
        return True
    return (dt.hour == 22 and dt.minute >= 45) or dt.hour == 23


def is_pre_cutoff_window(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST (UTC+5:30) is >= 23:00:00 (11:00 PM IST) or inside 00:00-00:04:59 cutoff.
    At 11:00 PM IST all scraping halts so in-flight rows can finish predictions before 11:30 PM.
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 0 and dt.minute < 5:
        return True
    return dt.hour == 23


def is_nim_drain_cutoff_window(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST is >= 23:30:00 (11:30 PM IST) or inside 00:00-00:04:59 cutoff.
    At 11:30 PM IST all predictions (NIM & Gemini) stop.
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 0 and dt.minute < 5:
        return True
    return dt.hour == 23 and dt.minute >= 30


def is_tracxn_write_cutoff_window(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST is >= 23:45:00 (11:45 PM IST) or inside 00:00-00:04:59 cutoff.
    At 11:45 PM IST all Tracxn API calls stop so everything settles by 12:00 AM for an accurate MIS.
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 0 and dt.minute < 5:
        return True
    return dt.hour == 23 and dt.minute >= 45


def is_drain_resume_cutoff_window(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST is >= 23:40:00 (11:40 PM IST) or inside 00:00-00:04:59 cutoff.
    Between 23:00 and 23:39:59 IST, crash Smart Auto-Resume is allowed in drain-only mode
    (scraping stays blocked >=23:00, NIM stops >=23:30, Tracxn writes stop >=23:45).
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 0 and dt.minute < 5:
        return True
    return dt.hour == 23 and dt.minute >= 40

def is_before_4am_ist(current_dt: Optional[datetime.datetime] = None, now_dt: Optional[datetime.datetime] = None) -> bool:
    """
    Returns True if current time in IST (UTC+5:30) is outside the nightly wind-down / midnight cutoff window.
    Between 23:00:00 and 00:04:59 IST, pipeline retries of previously failed phases are halted
    in preparation for the 12:00 AM daily refresh window.
    """
    dt = _to_ist(current_dt, now_dt)
    if dt.hour == 23 or (dt.hour == 0 and dt.minute < 5):
        return False
    return True

is_before_cutoff_retry = is_before_4am_ist


def is_nim_dead_domain(raw_data: str) -> bool:
    """
    Returns True if scraped raw data represents a dead/unreachable domain or 404/DNS error.
    Such domains cannot produce a valid company summary and are marked non-retryable ('NO_CONTENT').
    """
    if not raw_data or not str(raw_data).strip():
        return True
    s = str(raw_data).strip().lower()
    dead_signals = [
        "website is not working",
        "dns_probe_finished_nxdomain",
        "404 not found",
        "err_name_not_resolved",
        "domain has expired",
        "domain expired",
        "domain is parked",
        "this domain is parked",
        "buy this domain",
        "buy it now",
        "this site can't be reached",
        "page not found",
        "server ip address could not be found"
    ]
    for d in dead_signals:
        if d in s and len(s) < 500:
            return True
    return False

def get_ist_timestamp() -> str:
    """Returns formatted IST timestamp for logging and sheet cells."""
    return get_now_ist().strftime("%d/%b/%Y %H:%M:%S")

def get_cycle_date_ist(current_dt: Optional[datetime.datetime] = None) -> str:
    """
    Returns the daily processing cycle date string (YYYY-MM-DD) in IST.
    Daily clear & refresh happens at 12:00 AM IST (00:00 IST), so each calendar day
    from 00:00:00 to 23:59:59 IST belongs directly to its IST calendar date.
    """
    dt = _to_ist(current_dt)
    return dt.strftime("%Y-%m-%d")

def safe_str(val: Any) -> str:
    """Safely converts any value to string, stripping whitespace."""
    if val is None:
        return ""
    return str(val).strip()

def _normalize_cache_domain(domain: Any) -> str:
    if not domain:
        return ""
    d = str(domain).strip().lower()
    if d.startswith("http://"):
        d = d[7:]
    elif d.startswith("https://"):
        d = d[8:]
    d = d.strip("/")
    if d.startswith("www."):
        d = d[4:]
    return d


def _resolve_sqlite_cache_path(path_or_dir: str) -> str:
    """Resolves either a directory (`runtime/sheet1`), CSV path, or `.sqlite3` path to its SQLite WAL file."""
    p = os.path.abspath(path_or_dir)
    if os.path.isdir(p):
        return os.path.join(p, "discovery_cache.sqlite3")
    if p.endswith(".sqlite3"):
        return p
    base, _ext = os.path.splitext(p)
    return base + ".sqlite3"


def _decompress_sqlite_blob(val: Any) -> str:
    if val is None:
        return ""
    if isinstance(val, (bytes, bytearray, memoryview)):
        try:
            return zlib.decompress(bytes(val)).decode("utf-8", errors="replace")
        except Exception:
            try:
                return bytes(val).decode("utf-8", errors="replace")
            except Exception:
                return ""
    return str(val)


def read_single_cache_record(base_dir_or_cache_path: str, domain: str) -> Optional[Dict[str, str]]:
    """O(1) cross-process point lookup from SQLite WAL (`<0.2ms`) with legacy CSV fallback."""
    norm_d = _normalize_cache_domain(domain)
    if not norm_d or not base_dir_or_cache_path:
        return None
    db_path = _resolve_sqlite_cache_path(base_dir_or_cache_path)
    if os.path.exists(db_path) and os.path.getsize(db_path) > 0:
        conn = None
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=15.0)
            row = conn.execute(
                "SELECT meta_json, raw_blob, html_blob FROM records WHERE domain = ?",
                (norm_d,),
            ).fetchone()
            if row is not None:
                meta = json.loads(row[0]) if row[0] else {}
                out = {k: str(v or "") for k, v in meta.items()}
                out["domain"] = norm_d
                if row[1]:
                    out["scrappingBeautySoup"] = _decompress_sqlite_blob(row[1])
                if row[2]:
                    out["tc_raw_html"] = _decompress_sqlite_blob(row[2])
                return out
            return None
        except Exception as e:
            logging.debug(f"SQLite single-record read fallback for {norm_d} ({db_path}): {e}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    # Legacy CSV fallback
    csv_path = (
        os.path.join(base_dir_or_cache_path, "discovery_cache.csv")
        if os.path.isdir(base_dir_or_cache_path)
        else base_dir_or_cache_path
    )
    if not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return None
    found: Optional[Dict[str, str]] = None
    try:
        with open(csv_path, "r", encoding="utf-8", errors="ignore", newline="") as f:
            for row in csv.DictReader(f):
                if _normalize_cache_domain(row.get("domain", "")) == norm_d:
                    if found is None:
                        found = dict(row)
                    else:
                        for k, v in row.items():
                            if k and v is not None and str(v).strip() != "":
                                found[k] = v
    except Exception as e:
        logging.debug(f"Legacy CSV single-record read error for {norm_d}: {e}")
    return found


def load_sqlite_cache_map(base_dir_or_cache_path: str, include_raw: bool = False) -> Dict[str, Dict[str, str]]:
    """Fast cross-process metadata reader for SQLite WAL cache (`<15ms` for 7,500 rows, <10MB RAM)."""
    if not base_dir_or_cache_path:
        return {}
    db_path = _resolve_sqlite_cache_path(base_dir_or_cache_path)
    if not os.path.exists(db_path) or os.path.getsize(db_path) == 0:
        return {}
    out: Dict[str, Dict[str, str]] = {}
    conn = None
    try:
        conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=30.0)
        sql = (
            "SELECT domain, meta_json, raw_blob, html_blob FROM records"
            if include_raw
            else "SELECT domain, meta_json FROM records"
        )
        for row in conn.execute(sql):
            dom = _normalize_cache_domain(row[0])
            if not dom:
                continue
            meta = json.loads(row[1]) if row[1] else {}
            rec = {k: str(v or "") for k, v in meta.items()}
            rec["domain"] = dom
            if include_raw:
                if row[2]:
                    rec["scrappingBeautySoup"] = _decompress_sqlite_blob(row[2])
                if row[3]:
                    rec["tc_raw_html"] = _decompress_sqlite_blob(row[3])
            out[dom] = rec
    except Exception as e:
        logging.warning(f"SQLite cache map read failed ({db_path}): {e}")
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return out


def iter_cached_domains(base_dir_or_cache_path: str) -> Set[str]:
    """Returns all normalized domains in a sheet's SQLite WAL cache (with legacy CSV fallback)."""
    found: Set[str] = set()
    if not base_dir_or_cache_path:
        return found
    db_path = _resolve_sqlite_cache_path(base_dir_or_cache_path)
    if os.path.exists(db_path) and os.path.getsize(db_path) > 0:
        conn = None
        try:
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=15.0)
            for (dom,) in conn.execute("SELECT domain FROM records"):
                nd = _normalize_cache_domain(dom)
                if nd and "." in nd:
                    found.add(nd)
        except Exception as e:
            logging.debug(f"SQLite domain listing failed ({db_path}): {e}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
    csv_path = (
        os.path.join(base_dir_or_cache_path, "discovery_cache.csv")
        if os.path.isdir(base_dir_or_cache_path)
        else base_dir_or_cache_path
    )
    if os.path.exists(csv_path) and os.path.getsize(csv_path) > 0:
        try:
            with open(csv_path, "r", encoding="utf-8", errors="ignore") as f:
                for row in csv.reader(f):
                    if row and row[0].strip():
                        nd = _normalize_cache_domain(row[0])
                        if nd and "." in nd and nd != "domain":
                            found.add(nd)
        except Exception:
            pass
    return found


class LocalSheetCache:
    """
    SQLite WAL-backed local sheet cache for FWD Engine pipelines.
    Eliminates 15-60s SATA CSV compaction freezes and 300-500MB RAM pins on 2-core desktops:
      - Lightweight metadata kept in-memory (~4MB for 7,500 rows) for O(1) checks.
      - Heavy raw HTML/text blobs stored zlib-compressed in dedicated SQLite BLOB columns
        (read on-demand via O(1) PK seek, evicted once domain reaches terminal/published state,
        preserved when `summary_status == "FAILED"` for Tier 1 NIM recovery).
      - Automatically imports any existing legacy `discovery_cache.csv` on first open.
      - Exports full CSV archive (`discovery_cache_YYYY-MM-DD.csv`) safely at midnight rotation.
    """
    CSV_FIELDS = [
        "domain", "domain_profile_id", "enginePickedTime", "engineClearedTime", "engineClearedStatus", "engineTimeTaken",
        "tc_job_id", "tc_job_gen_time", "tc_completed_time", "tc_status", "tc_final_url",
        "tc_s3_html", "tc_s3_markdown", "tc_http_status", "tc_signals", "tc_url",
        "tc_error_code", "tc_error_reason", "scraping_type", "scrappingBeautySoup", "tc_raw_html",
        "summary_status", "output_data_summery",
        "output_data_if", "output_data_if_name", "output_data_if_id",
        "output_data_if_validation", "output_data_feed",
        "final_feed_name", "final_feed_id", "feed_verification", "final_pub_funnel_name", "final_pub_funnel_id",
        "cf_if_status", "cf_if_time", "if_pf_status", "if_pf_time",
        "tag_status_if", "tag_status_pf", "discovery_bq", "gsheet_synced", "updated_at",
        "col_ak_input", "sr_sd", "sr_ld", "combined_hashtags", "eligible_cpt",
        "cdp_company_name", "cdp_fy", "cdp_logo", "cdp_address",
        "cdp_linkedin", "cdp_social_media", "cdp_email", "cdp_phone", "cdp_contact_details",
        "cdp_published_status", "tdp_id", "ss_handoff", "curation_type",
        "manual_team", "manual_reason", "curation_sheet", "cdp_sheet", "source"
    ]

    _HEAVY_BLOB_FIELDS = ("scrappingBeautySoup", "tc_raw_html")
    _BLOB_COMPRESS_MIN_CHARS = 512

    def __init__(self, csv_path: Optional[str] = None, cache_dir: Optional[str] = None, filename: str = ".local_cache.csv"):
        if csv_path:
            self.csv_path = csv_path
        elif cache_dir:
            self.csv_path = os.path.join(cache_dir, filename)
        else:
            self.csv_path = os.path.join(os.getcwd(), filename)
        self.sqlite_path = _resolve_sqlite_cache_path(self.csv_path)

        # In-memory lightweight metadata ONLY (never pins 49KB raw HTML/text in RAM!)
        self._cache: Dict[str, Dict[str, str]] = {}
        self._blob_flags: Dict[str, Tuple[bool, bool]] = {}
        # Read-your-own-writes buffer for un-flushed blobs: domain -> (seq, raw_bytes_or_none, html_bytes_or_none)
        self._pending_blobs: Dict[str, Tuple[int, Optional[bytes], Optional[bytes]]] = {}
        self._write_seq: int = 0
        self._lock = threading.Lock()
        self._appended_count: int = 0
        self._compaction_threshold: int = int(os.getenv("CACHE_COMPACT_THRESHOLD", "1000"))
        self._write_queue: "queue.Queue[Tuple[str, Any]]" = queue.Queue()
        self._writer_closed: bool = False
        self._rotating: bool = False
        self._local_ro = threading.local()

        self._init_sqlite_schema()
        self._writer_thread = threading.Thread(
            target=self._writer_loop,
            name=f"LocalCacheWALWriter-{os.path.basename(os.path.dirname(os.path.abspath(self.sqlite_path)))}",
            daemon=True,
        )
        self._writer_thread.start()
        _self_ref = weakref.ref(self)
        def _weak_atexit_flush():
            inst = _self_ref()
            if inst is not None:
                inst._atexit_flush()
        atexit.register(_weak_atexit_flush)
        self.load()

    def _open_rw_conn(self) -> sqlite3.Connection:
        os.makedirs(os.path.dirname(os.path.abspath(self.sqlite_path)), exist_ok=True)
        conn = sqlite3.connect(self.sqlite_path, timeout=30.0, isolation_level=None)
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=30000;")
        conn.execute("PRAGMA temp_store=MEMORY;")
        return conn

    def _init_sqlite_schema(self) -> None:
        conn = self._open_rw_conn()
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS records (
                    domain TEXT PRIMARY KEY,
                    meta_json TEXT NOT NULL,
                    raw_blob BLOB,
                    html_blob BLOB,
                    updated_at TEXT NOT NULL
                )
                """
            )
        finally:
            conn.close()

    def _get_ro_conn(self) -> sqlite3.Connection:
        conn = getattr(self._local_ro, "conn", None)
        if conn is None or getattr(self._local_ro, "path", None) != self.sqlite_path:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass
            conn = sqlite3.connect(self.sqlite_path, timeout=30.0)
            conn.execute("PRAGMA busy_timeout=30000;")
            conn.execute("PRAGMA query_only=ON;")
            self._local_ro.conn = conn
            self._local_ro.path = self.sqlite_path
        return conn

    def _atexit_flush(self) -> None:
        try:
            if not self._writer_closed:
                self.flush(timeout=15.0)
        except Exception:
            pass

    @staticmethod
    def _compress_blob_bytes(val: Any) -> Optional[bytes]:
        if val is None or val == "":
            return None
        if isinstance(val, (bytes, bytearray)):
            return bytes(val)
        s = str(val)
        if not s:
            return None
        return zlib.compress(s.encode("utf-8", errors="replace"), level=3)

    def _upsert_batch_sync(self, conn: sqlite3.Connection, batch: List[Tuple[int, str, str, Optional[bytes], Optional[bytes], str]]) -> None:
        if not batch:
            return
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                """
                INSERT OR REPLACE INTO records (domain, meta_json, raw_blob, html_blob, updated_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                [(dom, meta_j, raw_b, html_b, upd) for (_seq, dom, meta_j, raw_b, html_b, upd) in batch],
            )
            conn.execute("COMMIT")
        except Exception as e:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            logging.warning(f"SQLite WAL batch upsert error ({self.sqlite_path}): {e}")
            return

        with self._lock:
            for seq, dom, _meta_j, _raw_b, _html_b, _upd in batch:
                pend = self._pending_blobs.get(dom)
                if pend is not None and pend[0] == seq:
                    self._pending_blobs.pop(dom, None)

    def _writer_loop(self) -> None:
        """Single background writer thread owning the RW SQLite WAL connection (zero lock contention)."""
        conn = self._open_rw_conn()
        try:
            while True:
                try:
                    op, payload = self._write_queue.get()
                except Exception:
                    break
                try:
                    if op == "upsert":
                        batch = [payload]
                        # Coalesce consecutive queued upserts into one fast WAL transaction
                        while len(batch) < 100:
                            try:
                                next_op, next_payload = self._write_queue.get_nowait()
                            except queue.Empty:
                                break
                            if next_op == "upsert":
                                batch.append(next_payload)
                                self._write_queue.task_done()
                            else:
                                # Flush current batch before executing control op
                                self._upsert_batch_sync(conn, batch)
                                batch = []
                                if next_op == "clear_db":
                                    conn.execute("BEGIN IMMEDIATE")
                                    conn.execute("DELETE FROM records")
                                    conn.execute("COMMIT")
                                    try:
                                        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                                    except Exception:
                                        pass
                                    next_payload.set()
                                    self._write_queue.task_done()
                                elif next_op == "barrier":
                                    next_payload.set()
                                    self._write_queue.task_done()
                                elif next_op == "stop":
                                    if next_payload is not None:
                                        next_payload.set()
                                    self._write_queue.task_done()
                                    return
                                break
                        if batch:
                            self._upsert_batch_sync(conn, batch)
                    elif op == "clear_db":
                        conn.execute("BEGIN IMMEDIATE")
                        conn.execute("DELETE FROM records")
                        conn.execute("COMMIT")
                        try:
                            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                        except Exception:
                            pass
                        payload.set()
                    elif op == "barrier":
                        payload.set()
                    elif op == "stop":
                        if payload is not None:
                            payload.set()
                        break
                except Exception as exc:
                    logging.debug(f"LocalSheetCache WAL writer error ({op}): {exc}")
                finally:
                    try:
                        self._write_queue.task_done()
                    except Exception:
                        pass
        finally:
            try:
                conn.close()
            except Exception:
                pass

    def flush(self, timeout: float = 30.0) -> bool:
        """Waits until all queued SQLite WAL transactions are committed to disk."""
        if self._writer_closed or not self._writer_thread.is_alive():
            return True
        ev = threading.Event()
        self._write_queue.put(("barrier", ev))
        return ev.wait(timeout=max(0.1, float(timeout)))

    def close(self, timeout: float = 30.0) -> None:
        """Flushes pending WAL writes and closes the background writer & reader connections cleanly."""
        if self._writer_closed:
            return
        self._writer_closed = True
        ev = threading.Event()
        try:
            self._write_queue.put(("stop", ev))
            flushed = ev.wait(timeout=max(0.1, float(timeout)))
            if not flushed:
                logging.warning(f"⚠️ LocalSheetCache.close({self.sqlite_path}) timed out after {timeout}s waiting for flush.")
            if self._writer_thread.is_alive():
                self._writer_thread.join(timeout=3.0)
        except Exception:
            pass
        ro_conn = getattr(self._local_ro, "conn", None)
        if ro_conn is not None:
            try:
                ro_conn.close()
            except Exception:
                pass
            self._local_ro.conn = None

    def _normalize(self, domain: str) -> str:
        return _normalize_cache_domain(domain)

    @staticmethod
    def _compress_blob(val: Any) -> Any:
        if isinstance(val, (bytes, bytearray)):
            return bytes(val)
        s = str(val or "")
        if len(s) >= LocalSheetCache._BLOB_COMPRESS_MIN_CHARS:
            return zlib.compress(s.encode("utf-8", errors="replace"), level=3)
        return s

    @staticmethod
    def _decompress_blob(val: Any) -> str:
        return _decompress_sqlite_blob(val)

    @staticmethod
    def _should_evict_heavy_blobs(rec: Dict[str, Any]) -> bool:
        """Evict 49KB+ raw HTML/Markdown once downstream stages no longer need them."""
        sum_st = str(rec.get("summary_status") or "").strip().upper()
        if sum_st in ("NO_CONTENT", "FAILED_NO_CONTENT"):
            return True
        if sum_st == "FAILED":
            # Preserve compressed raw text in SQLite so Tier 1 NIM recovery can retry SD/LD without re-scraping
            return False
        has_summary = sum_st == "SUCCESS" or len(str(rec.get("sr_ld") or rec.get("output_data_summery") or "").strip()) > 10
        has_terminal_or_done = bool(
            str(rec.get("cdp_published_status") or "").strip()
            or str(rec.get("manual_team") or "").strip()
            or str(rec.get("feed_verification") or "").strip()
            or (
                str(rec.get("cdp_company_name") or "").strip()
                and str(rec.get("output_data_if") or rec.get("if_num") or "").strip()
                and str(rec.get("output_data_feed") or rec.get("feed_num") or "").strip()
            )
        )
        return has_summary and has_terminal_or_done

    def _split_meta_and_blobs(self, rec: Dict[str, Any]) -> Tuple[Dict[str, str], Optional[bytes], Optional[bytes]]:
        evict = self._should_evict_heavy_blobs(rec)
        meta: Dict[str, str] = {}
        raw_b: Optional[bytes] = None
        html_b: Optional[bytes] = None
        for k, v in rec.items():
            if v is None or v == "":
                continue
            if k == "scrappingBeautySoup":
                if not evict:
                    raw_b = self._compress_blob_bytes(v)
            elif k == "tc_raw_html":
                if not evict:
                    html_b = self._compress_blob_bytes(v)
            else:
                meta[k] = str(v)
        return meta, raw_b, html_b

    def _import_legacy_csv_if_needed(self) -> int:
        """One-time zero-loss import from legacy `discovery_cache.csv` into empty SQLite WAL DB."""
        if not self.csv_path or self.csv_path == self.sqlite_path:
            return 0
        if not os.path.exists(self.csv_path) or os.path.getsize(self.csv_path) == 0:
            return 0

        conn = self._open_rw_conn()
        try:
            existing_cnt = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
            if existing_cnt > 0:
                return 0
            merged_rows: Dict[str, Dict[str, str]] = {}
            with open(self.csv_path, mode="r", encoding="utf-8", newline="", errors="ignore") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    row.pop(None, None)
                    nd = self._normalize(row.get("domain", ""))
                    if not nd:
                        continue
                    cur = merged_rows.setdefault(nd, {"domain": nd})
                    for k in self.CSV_FIELDS:
                        val = row.get(k, "")
                        if val is not None and val != "":
                            cur[k] = str(val)[:49500]
                    cur["domain"] = nd

            if not merged_rows:
                return 0

            now_ts = get_ist_timestamp()
            params = []
            for nd, rec in merged_rows.items():
                meta, raw_b, html_b = self._split_meta_and_blobs(rec)
                params.append((nd, json.dumps(meta, separators=(",", ":")), raw_b, html_b, meta.get("updated_at") or now_ts))

            conn.execute("BEGIN IMMEDIATE")
            conn.executemany(
                "INSERT OR REPLACE INTO records (domain, meta_json, raw_blob, html_blob, updated_at) VALUES (?, ?, ?, ?, ?)",
                params,
            )
            conn.execute("COMMIT")
            logging.info(f"📦 Auto-imported {len(params)} legacy CSV records into SQLite WAL cache: {self.sqlite_path}")
            try:
                os.replace(self.csv_path, f"{self.csv_path}.migrated_bak")
            except OSError:
                pass
            return len(params)
        except Exception as e:
            try:
                conn.execute("ROLLBACK")
            except Exception:
                pass
            logging.warning(f"Legacy CSV -> SQLite WAL auto-import error ({self.csv_path}): {e}")
            return 0
        finally:
            conn.close()

    def load(self):
        """Auto-imports any legacy CSV once, then loads lightweight metadata into RAM (never heavy blobs)."""
        self._import_legacy_csv_if_needed()
        with self._lock:
            self._cache.clear()
            self._blob_flags.clear()
            try:
                ro = self._get_ro_conn()
                count = 0
                for dom, meta_j, has_raw, has_html in ro.execute(
                    "SELECT domain, meta_json, (raw_blob IS NOT NULL), (html_blob IS NOT NULL) FROM records"
                ):
                    nd = self._normalize(dom)
                    if not nd:
                        continue
                    meta = json.loads(meta_j) if meta_j else {}
                    meta["domain"] = nd
                    self._cache[nd] = meta
                    self._blob_flags[nd] = (bool(has_raw), bool(has_html))
                    count += 1
                if count:
                    logging.info(f"Loaded {count} lightweight cached domain records from SQLite WAL: {self.sqlite_path}")
            except Exception as e:
                logging.warning(f"Could not load SQLite WAL cache from {self.sqlite_path}: {e}")

    def _fetch_blobs_for_domain(self, norm_d: str) -> Tuple[Optional[bytes], Optional[bytes]]:
        with self._lock:
            pend = self._pending_blobs.get(norm_d)
            if pend is not None:
                return pend[1], pend[2]
            flags = self._blob_flags.get(norm_d, (False, False))
        if not flags[0] and not flags[1]:
            return None, None
        try:
            ro = self._get_ro_conn()
            row = ro.execute(
                "SELECT raw_blob, html_blob FROM records WHERE domain = ?",
                (norm_d,),
            ).fetchone()
            if row is not None:
                return row[0], row[1]
        except Exception as e:
            logging.debug(f"SQLite blob read error for {norm_d}: {e}")
        return None, None

    def get(self, domain: str) -> Optional[Dict[str, str]]:
        norm_d = self._normalize(domain)
        with self._lock:
            meta = self._cache.get(norm_d)
            if meta is None:
                return None
            out = dict(meta)
            flags = self._blob_flags.get(norm_d, (False, False))
            has_pending = norm_d in self._pending_blobs
        if flags[0] or flags[1] or has_pending:
            raw_b, html_b = self._fetch_blobs_for_domain(norm_d)
            if raw_b:
                out["scrappingBeautySoup"] = _decompress_sqlite_blob(raw_b)
            if html_b:
                out["tc_raw_html"] = _decompress_sqlite_blob(html_b)
        return out

    def get_record(self, domain: str) -> Optional[Dict[str, str]]:
        """Alias for get(domain) for compatibility."""
        return self.get(domain)

    def update(self, domain: str, record: Dict[str, Any]):
        """Alias for save_record for compatibility."""
        return self.save_record(domain, record)

    def compact(self, force: bool = False, sync: bool = False) -> None:
        """No-op for SQLite WAL (O(1) PK upserts never fragment); flushes WAL when sync=True."""
        if sync:
            self.flush(timeout=30.0)

    def save_record(self, domain: str, record: Dict[str, Any]):
        """
        Updates lightweight metadata in RAM in <0.1ms and enqueues O(1) SQLite WAL upsert
        (with zlib-compressed raw/HTML blobs stored strictly in SQLite, never pinned in RAM).
        """
        norm_d = self._normalize(domain)
        if not norm_d:
            return

        # Fetch existing blobs only if caller didn't supply new ones AND record may still retain them
        incoming_has_raw = "scrappingBeautySoup" in record and record.get("scrappingBeautySoup") not in (None, "")
        incoming_has_html = "tc_raw_html" in record and record.get("tc_raw_html") not in (None, "")
        existing_raw_b: Optional[bytes] = None
        existing_html_b: Optional[bytes] = None
        if not (incoming_has_raw and incoming_has_html):
            with self._lock:
                flags = self._blob_flags.get(norm_d, (False, False))
                has_pend = norm_d in self._pending_blobs
            if flags[0] or flags[1] or has_pend:
                existing_raw_b, existing_html_b = self._fetch_blobs_for_domain(norm_d)

        with self._lock:
            merged: Dict[str, Any] = dict(self._cache.get(norm_d) or {})
            for k, v in record.items():
                if v is not None and str(v).strip() != "":
                    merged[k] = str(v)[:49500]
            merged["domain"] = norm_d

            evict = self._should_evict_heavy_blobs(merged)
            meta: Dict[str, str] = {}
            raw_b: Optional[bytes] = None
            html_b: Optional[bytes] = None

            for k, v in merged.items():
                if v is None or v == "":
                    continue
                if k == "scrappingBeautySoup":
                    if not evict:
                        raw_b = self._compress_blob_bytes(v)
                elif k == "tc_raw_html":
                    if not evict:
                        html_b = self._compress_blob_bytes(v)
                else:
                    meta[k] = str(v)

            if not evict:
                if raw_b is None and existing_raw_b is not None:
                    raw_b = existing_raw_b
                if html_b is None and existing_html_b is not None:
                    html_b = existing_html_b

            meta["domain"] = norm_d
            upd_ts = meta.get("updated_at") or get_ist_timestamp()
            meta_j = json.dumps(meta, separators=(",", ":"))

            self._write_seq += 1
            seq = self._write_seq
            self._cache[norm_d] = meta
            self._blob_flags[norm_d] = (raw_b is not None, html_b is not None)
            if raw_b is not None or html_b is not None:
                self._pending_blobs[norm_d] = (seq, raw_b, html_b)
            else:
                self._pending_blobs.pop(norm_d, None)

        item = (seq, norm_d, meta_j, raw_b, html_b, upd_ts)
        if self._writer_closed or not self._writer_thread.is_alive():
            conn = self._open_rw_conn()
            try:
                self._upsert_batch_sync(conn, [item])
            finally:
                conn.close()
        else:
            self._write_queue.put(("upsert", item))

    @staticmethod
    def _csv_has_data_rows(path: str) -> bool:
        """Returns True only if `path` exists and has at least 1 non-empty data row beyond header."""
        if not path or not os.path.exists(path):
            return False
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                header = f.readline()
                if not header:
                    return False
                for line in f:
                    if line.strip():
                        return True
        except Exception:
            return False
        return False

    @staticmethod
    def has_data_rows(path: str) -> bool:
        """Returns True if either the SQLite WAL cache or legacy CSV at `path` contains >= 1 record."""
        if not path:
            return False
        sqlite_p = _resolve_sqlite_cache_path(path)
        if os.path.exists(sqlite_p) and os.path.getsize(sqlite_p) > 0:
            try:
                conn = sqlite3.connect(f"file:{sqlite_p}?mode=ro", uri=True, timeout=5.0)
                try:
                    row = conn.execute("SELECT 1 FROM records LIMIT 1").fetchone()
                    if row is not None:
                        return True
                finally:
                    conn.close()
            except Exception:
                pass
        return LocalSheetCache._csv_has_data_rows(path)

    def rotate_daily_cache(self, archive_dir: str, current_dt: Optional[datetime.datetime] = None) -> Optional[str]:
        """
        Safely exports SQLite WAL records to `archive_dir/discovery_cache_YYYY-MM-DD.csv`
        and clears the active SQLite WAL table for the new day.
        Worst-case guarantees:
          1. Drains background writer queue completely (60s timeout) before exporting/clearing.
          2. Only writes archive when DB actually has >= 1 record (never overwrites non-empty archive with 0 rows).
          3. NEVER overwrites an existing non-empty archive file (uses timestamped suffix instead).
        """
        if current_dt is None:
            current_dt = get_now_ist()
        elif current_dt.tzinfo is None:
            current_dt = current_dt.replace(tzinfo=IST_TZ)
        else:
            current_dt = current_dt.astimezone(IST_TZ)

        os.makedirs(archive_dir, exist_ok=True)
        date_str = current_dt.strftime("%Y-%m-%d")
        archive_filename = f"discovery_cache_{date_str}.csv"
        default_archive_filepath = os.path.join(archive_dir, archive_filename)
        archive_filepath: Optional[str] = None

        with self._lock:
            self._rotating = True
        try:
            flushed = self.flush(timeout=60.0)
            if not flushed:
                raise RuntimeError(
                    f"LocalSheetCache.rotate_daily_cache aborted: flush timed out after 60s for {self.sqlite_path}"
                )

            ro = self._get_ro_conn()
            row_count = ro.execute("SELECT COUNT(*) FROM records").fetchone()[0]
            if row_count > 0:
                dest_path = default_archive_filepath
                if self._csv_has_data_rows(dest_path):
                    ts_suffix = current_dt.strftime("%H%M%S")
                    dest_path = os.path.join(archive_dir, f"discovery_cache_{date_str}_{ts_suffix}.csv")
                    logging.warning(
                        f"🛡️ Existing non-empty archive preserved at {default_archive_filepath}; "
                        f"archiving supplemental cache to {dest_path}."
                    )
                tmp_path = f"{dest_path}.tmp.{os.getpid()}"
                try:
                    with open(tmp_path, mode="w", encoding="utf-8", newline="") as f:
                        writer = csv.DictWriter(f, fieldnames=self.CSV_FIELDS)
                        writer.writeheader()
                        for dom, meta_j, raw_b, html_b in ro.execute(
                            "SELECT domain, meta_json, raw_blob, html_blob FROM records"
                        ):
                            meta = json.loads(meta_j) if meta_j else {}
                            rec = {k: str(meta.get(k, "") or "") for k in self.CSV_FIELDS}
                            rec["domain"] = dom
                            if raw_b:
                                rec["scrappingBeautySoup"] = _decompress_sqlite_blob(raw_b)
                            if html_b:
                                rec["tc_raw_html"] = _decompress_sqlite_blob(html_b)
                            writer.writerow(rec)
                    os.replace(tmp_path, dest_path)
                    logging.info(f"📦 Exported {row_count} SQLite WAL cache rows to {dest_path}")
                    archive_filepath = dest_path
                except Exception as e:
                    logging.warning(f"Could not archive SQLite WAL cache to {dest_path}: {e}")
                    try:
                        if os.path.exists(tmp_path):
                            os.remove(tmp_path)
                    except OSError:
                        pass
            else:
                logging.info(
                    f"ℹ️ Skipping daily cache archive overwrite for {self.sqlite_path} (0 records)."
                )

            # Clear SQLite table on writer thread (or directly if writer stopped)
            if not self._writer_closed and self._writer_thread.is_alive():
                clear_ev = threading.Event()
                self._write_queue.put(("clear_db", clear_ev))
                clear_ev.wait(timeout=60.0)
            else:
                conn = self._open_rw_conn()
                try:
                    conn.execute("BEGIN IMMEDIATE")
                    conn.execute("DELETE FROM records")
                    conn.execute("COMMIT")
                    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                finally:
                    conn.close()

            with self._lock:
                self._cache.clear()
                self._blob_flags.clear()
                self._pending_blobs.clear()
                self._appended_count = 0
            logging.info(f"✨ Fresh daily SQLite WAL discovery cache initialized at {self.sqlite_path}")
        finally:
            with self._lock:
                self._rotating = False

        return archive_filepath

    def is_fully_completed(self, domain: str) -> bool:
        rec = self.get(domain)
        if not rec:
            return False
        has_summary = bool(rec.get("sr_ld") or rec.get("sr_sd") or rec.get("output_data_summery"))
        has_if = bool(rec.get("output_data_if"))
        valid_statuses = {
            "DONE", "YES", "TRUE", "MOVED", "MOVED_OUT",
            "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE", "SUCCESS", "SKIPPED"
        }
        cf_if_s = str(rec.get("cf_if_status", "")).strip().upper()
        if_pf_s = str(rec.get("if_pf_status", "")).strip().upper()
        cf_if_t = str(rec.get("cf_if_time", "")).strip()
        if_pf_t = str(rec.get("if_pf_time", "")).strip()

        has_tracxn_movement = (
            cf_if_s in valid_statuses or
            if_pf_s in valid_statuses or
            (len(cf_if_t) >= 8 and (":" in cf_if_t or "/" in cf_if_t)) or
            (len(if_pf_t) >= 8 and (":" in if_pf_t or "/" in if_pf_t))
        )
        return has_summary and has_if and has_tracxn_movement

    def hydrate_row_from_cache(self, domain: str, row: List[Any]) -> Tuple[List[Any], bool]:
        """
        Merges existing sheet row with cached CSV data strictly adhering to the 57-column master schema.
        Returns (hydrated_row, can_direct_write).
        can_direct_write is True if all pipeline steps are present in CSV
        and Google Sheets was never updated (missing engineClearedTime/summary).
        """
        rec = self.get(domain)
        if not rec:
            return row, False

        # Operations 62-col (A..BJ, idx 0..61) hydration from discovery cache
        from fwd_engine.core.schema_constants import (
            COL_ADDRESS, COL_CDP_SHEET, COL_CF_IF_TIME, COL_COMPANY_NAME, COL_CRAWLING_STATUS,
            COL_CURATION_SHEET, COL_CURATION_TYPE, COL_EMAIL, COL_ENGINE_CLEARED_TIME,
            COL_ENGINE_PICKED_TIME, COL_ERROR_CODE, COL_ERROR_REASON, COL_FEED_ID,
            COL_FEED_NAME, COL_FEED_NUM, COL_FEED_VERIFICATION, COL_FY,
            COL_HASHTAGS_ADDED, COL_IF_ID, COL_IF_NAME, COL_IF_NUM, COL_IF_PF_TIME, COL_LD,
            COL_LINKEDIN, COL_LOGO, COL_MANUAL_WORK, COL_PHONE,
            COL_PUBLISHED_STATUS, COL_PUBLISH_FUNNEL_ID, COL_PUBLISH_FUNNEL_NAME,
            COL_RAW_DATA, COL_SD, COL_SOCIAL_MEDIA, COL_TC_COMPLETED_TIME, COL_TC_FINAL_URL,
            COL_TC_HTTP_STATUS, COL_TC_JOB_GEN_TIME, COL_TC_JOB_ID, COL_TC_S3_HTML,
            COL_TC_S3_MARKDOWN, COL_TC_SIGNALS, COL_TC_STATUS, COL_TC_URL,
            COL_WRITE_API_PF_STATUS, COL_WRITE_API_STATUS, TOTAL_SCHEMA_COLUMNS,
        )
        hydrated = list(row)
        if len(hydrated) < TOTAL_SCHEMA_COLUMNS:
            hydrated.extend([""] * (TOTAL_SCHEMA_COLUMNS - len(hydrated)))
        hydrated = hydrated[:TOTAL_SCHEMA_COLUMNS]

        fill_map = (
            (COL_ENGINE_PICKED_TIME, "enginePickedTime"),
            (COL_ENGINE_CLEARED_TIME, "engineClearedTime"),
            (COL_CRAWLING_STATUS, "engineClearedStatus"),
            (COL_TC_JOB_ID, "tc_job_id"),
            (COL_TC_JOB_GEN_TIME, "tc_job_gen_time"),
            (COL_TC_STATUS, "tc_status"),
            (COL_TC_FINAL_URL, "tc_final_url"),
            (COL_TC_S3_HTML, "tc_s3_html"),
            (COL_TC_S3_MARKDOWN, "tc_s3_markdown"),
            (COL_TC_HTTP_STATUS, "tc_http_status"),
            (COL_TC_SIGNALS, "tc_signals"),
            (COL_TC_COMPLETED_TIME, "tc_completed_time"),
            (COL_TC_URL, "tc_url"),
            (COL_ERROR_CODE, "tc_error_code"),
            (COL_ERROR_REASON, "tc_error_reason"),
            (COL_SD, "sr_sd"),
            (COL_LD, "sr_ld"),
            (COL_IF_NUM, "output_data_if"),
            (COL_IF_NAME, "output_data_if_name"),
            (COL_IF_ID, "output_data_if_id"),
            (COL_FEED_NUM, "output_data_feed"),
            (COL_FEED_NAME, "final_feed_name"),
            (COL_FEED_ID, "final_feed_id"),
            (COL_FEED_VERIFICATION, "feed_verification"),
            (COL_PUBLISH_FUNNEL_NAME, "final_pub_funnel_name"),
            (COL_PUBLISH_FUNNEL_ID, "final_pub_funnel_id"),
            (COL_WRITE_API_STATUS, "cf_if_status"),
            (COL_CF_IF_TIME, "cf_if_time"),
            (COL_WRITE_API_PF_STATUS, "if_pf_status"),
            (COL_IF_PF_TIME, "if_pf_time"),
            (COL_HASHTAGS_ADDED, "combined_hashtags"),
            (COL_COMPANY_NAME, "cdp_company_name"),
            (COL_FY, "cdp_fy"),
            (COL_LOGO, "cdp_logo"),
            (COL_ADDRESS, "cdp_address"),
            (COL_LINKEDIN, "cdp_linkedin"),
            (COL_SOCIAL_MEDIA, "cdp_social_media"),
            (COL_EMAIL, "cdp_email"),
            (COL_PHONE, "cdp_phone"),
            (COL_PUBLISHED_STATUS, "cdp_published_status"),
            (COL_CURATION_TYPE, "curation_type"),
            (COL_MANUAL_WORK, "manual_team"),
            (COL_CURATION_SHEET, "curation_sheet"),
            (COL_CDP_SHEET, "cdp_sheet"),
        )
        for col_i, key in fill_map:
            if not hydrated[col_i] and rec.get(key):
                hydrated[col_i] = rec[key]
        if not hydrated[COL_RAW_DATA] and rec.get("scrappingBeautySoup"):
            hydrated[COL_RAW_DATA] = "Raw Data Appended - csv only"

        # Can directly write if fully completed in CSV but missing in sheet
        can_direct_write = self.is_fully_completed(domain) and (
            not str(row[COL_ENGINE_CLEARED_TIME] if len(row) > COL_ENGINE_CLEARED_TIME else "").strip()
            or not str(row[COL_SD] if len(row) > COL_SD else "").strip()
        )
        return hydrated, can_direct_write


    @staticmethod
    def build_full_write_row(
        domain: str,
        hydrated_row: List[Any],
        is_cf_sheet: bool = True,
        record: Optional[Dict[str, Any]] = None,
        cache_instance: Optional[Any] = None
    ) -> List[Any]:
        """
        Legacy compatibility method redirected strictly to build_57col_write_row.
        Returns the exact 57-column row.
        """
        return LocalSheetCache.build_57col_write_row(domain, hydrated_row, record=record, cache_instance=cache_instance)


    @staticmethod
    def build_57col_write_row(
        domain: str,
        hydrated_row: List[Any],
        record: Optional[Dict[str, Any]] = None,
        cache_instance: Optional[Any] = None
    ) -> List[Any]:
        """Builds a 62-column (A..BJ, idx 0..61) Operations row from hydrated sheet + cache."""
        from fwd_engine.core.schema_constants import (
            COL_ADDRESS, COL_CDP_SHEET, COL_CF_IF_TIME, COL_COMPANY_NAME, COL_CRAWLING_STATUS,
            COL_CURATION_SHEET, COL_CURATION_TYPE, COL_EMAIL, COL_ENGINE_CLEARED_TIME,
            COL_ENGINE_PICKED_TIME, COL_ERROR_CODE, COL_ERROR_REASON, COL_FEED_ID,
            COL_FEED_NAME, COL_FEED_NUM, COL_FEED_VERIFICATION, COL_FY,
            COL_HASHTAGS_ADDED, COL_IF_ID, COL_IF_NAME, COL_IF_NUM, COL_IF_PF_TIME, COL_LD,
            COL_LINKEDIN, COL_LOGO, COL_MANUAL_WORK, COL_PHONE,
            COL_PUBLISHED_STATUS, COL_PUBLISH_FUNNEL_ID, COL_PUBLISH_FUNNEL_NAME,
            COL_RAW_DATA, COL_SD, COL_SOCIAL_MEDIA, COL_TC_COMPLETED_TIME, COL_TC_FINAL_URL,
            COL_TC_HTTP_STATUS, COL_TC_JOB_GEN_TIME, COL_TC_JOB_ID, COL_TC_S3_HTML,
            COL_TC_S3_MARKDOWN, COL_TC_SIGNALS, COL_TC_STATUS, COL_TC_URL,
            COL_WRITE_API_PF_STATUS, COL_WRITE_API_STATUS, TOTAL_SCHEMA_COLUMNS,
        )
        rec = record or (cache_instance.get(domain) if cache_instance else {}) or {}

        in_row = list(hydrated_row)
        if len(in_row) < TOTAL_SCHEMA_COLUMNS:
            in_row = in_row + [""] * (TOTAL_SCHEMA_COLUMNS - len(in_row))

        row_out = [""] * TOTAL_SCHEMA_COLUMNS
        # 1. Input Metadata (Cols A..Q / idx 0..16)
        for i in range(17):
            row_out[i] = in_row[i]

        # 2. Cols R..BJ (idx 17..61)
        write_map = (
            (COL_ENGINE_PICKED_TIME, "enginePickedTime"),
            (COL_ENGINE_CLEARED_TIME, "engineClearedTime"),
            (COL_CRAWLING_STATUS, "engineClearedStatus"),
            (COL_TC_JOB_ID, "tc_job_id"),
            (COL_TC_JOB_GEN_TIME, "tc_job_gen_time"),
            (COL_TC_STATUS, "tc_status"),
            (COL_TC_FINAL_URL, "tc_final_url"),
            (COL_TC_S3_HTML, "tc_s3_html"),
            (COL_TC_S3_MARKDOWN, "tc_s3_markdown"),
            (COL_TC_HTTP_STATUS, "tc_http_status"),
            (COL_TC_SIGNALS, "tc_signals"),
            (COL_TC_COMPLETED_TIME, "tc_completed_time"),
            (COL_TC_URL, "tc_url"),
            (COL_ERROR_CODE, "tc_error_code"),
            (COL_ERROR_REASON, "tc_error_reason"),
            (COL_SD, "sr_sd"),
            (COL_LD, "sr_ld"),
            (COL_IF_NUM, "output_data_if"),
            (COL_IF_NAME, "output_data_if_name"),
            (COL_IF_ID, "output_data_if_id"),
            (COL_FEED_NUM, "output_data_feed"),
            (COL_FEED_NAME, "final_feed_name"),
            (COL_FEED_ID, "final_feed_id"),
            (COL_FEED_VERIFICATION, "feed_verification"),
            (COL_PUBLISH_FUNNEL_NAME, "final_pub_funnel_name"),
            (COL_PUBLISH_FUNNEL_ID, "final_pub_funnel_id"),
            (COL_WRITE_API_STATUS, "cf_if_status"),
            (COL_CF_IF_TIME, "cf_if_time"),
            (COL_WRITE_API_PF_STATUS, "if_pf_status"),
            (COL_IF_PF_TIME, "if_pf_time"),
            (COL_HASHTAGS_ADDED, "combined_hashtags"),
            (COL_COMPANY_NAME, "cdp_company_name"),
            (COL_FY, "cdp_fy"),
            (COL_LOGO, "cdp_logo"),
            (COL_ADDRESS, "cdp_address"),
            (COL_LINKEDIN, "cdp_linkedin"),
            (COL_SOCIAL_MEDIA, "cdp_social_media"),
            (COL_EMAIL, "cdp_email"),
            (COL_PHONE, "cdp_phone"),
            (COL_PUBLISHED_STATUS, "cdp_published_status"),
            (COL_CURATION_TYPE, "curation_type"),
            (COL_MANUAL_WORK, "manual_team"),
            (COL_CURATION_SHEET, "curation_sheet"),
            (COL_CDP_SHEET, "cdp_sheet"),
        )
        for col_i, key in write_map:
            row_out[col_i] = rec.get(key) or in_row[col_i] or ""
        row_out[COL_RAW_DATA] = "Raw Data Appended - csv only" if rec.get("scrappingBeautySoup") else (in_row[COL_RAW_DATA] or "")

        return row_out[:TOTAL_SCHEMA_COLUMNS]


def is_pid_alive(pid: Optional[int]) -> bool:
    """Checks if a process ID is currently running (rejects POSIX zombie/<defunct> processes)."""
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    try:
        import psutil
        proc = psutil.Process(pid)
        if str(proc.status() or "").lower() == "zombie":
            return False
    except Exception:
        pass
    return True


class ExecutionTracker:
    """
    Manages persistent execution state in .execution_state.json across runs.
    Tracks start_row, mode, sheet_id, PID, timestamps, and termination reasons.
    Enables autonomous smart resumption when a run was interrupted externally
    (desktop shutdowns, power cuts, OOM killer, kill -9) while respecting user cancellations
    and daily 11:30 PM IST cutoffs.
    """
    MAX_AUTO_RETRIES = 5

    def __init__(self, state_file_path: str):
        self.state_file_path = state_file_path
        self._lock = threading.RLock()
        self._lock_file_path = f"{os.path.splitext(state_file_path)[0]}.lock"

    @contextlib.contextmanager
    def _cross_process_lock(self):
        """Serializes state read-modify-write across uvicorn and main.py via fcntl.flock."""
        with self._lock:
            lock_f = None
            try:
                os.makedirs(os.path.dirname(os.path.abspath(self._lock_file_path)), exist_ok=True)
                lock_f = open(self._lock_file_path, "a+")
                if fcntl is not None:
                    fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX)
            except Exception:
                lock_f = None
            try:
                yield
            finally:
                if lock_f is not None:
                    try:
                        if fcntl is not None:
                            fcntl.flock(lock_f.fileno(), fcntl.LOCK_UN)
                    except Exception:
                        pass
                    try:
                        lock_f.close()
                    except Exception:
                        pass

    def _read_state_unlocked(self) -> Optional[Dict[str, Any]]:
        if not os.path.exists(self.state_file_path):
            return None
        try:
            with open(self.state_file_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return None

    def get_state(self) -> Optional[Dict[str, Any]]:
        with self._cross_process_lock():
            return self._read_state_unlocked()

    def _save_state(self, state: Dict[str, Any]):
        tmp = f"{self.state_file_path}.tmp.{os.getpid()}.{threading.get_ident()}"
        try:
            os.makedirs(os.path.dirname(os.path.abspath(self.state_file_path)), exist_ok=True)
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2)
            os.replace(tmp, self.state_file_path)
        except Exception as e:
            logging.warning(f"Error saving execution state to {self.state_file_path}: {e}")

    def record_start(
        self,
        sheet: str,
        sheet_id: str,
        start_row: int,
        mode: str,
        pid: int,
        run_id: Optional[str] = None,
        current_dt: Optional[datetime.datetime] = None
    ) -> Dict[str, Any]:
        with self._cross_process_lock():
            if current_dt is None:
                current_dt = get_now_ist()
            elif current_dt.tzinfo is None:
                current_dt = current_dt.replace(tzinfo=IST_TZ)
            else:
                current_dt = current_dt.astimezone(IST_TZ)

            now_str = current_dt.strftime("%Y-%m-%d %H:%M:%S")
            date_str = get_cycle_date_ist(current_dt)
            existing = self._read_state_unlocked() or {}
            # Reset retry_count automatically when starting a brand-new cycle date
            retry_count = existing.get("retry_count", 0) if existing.get("date_ist") == date_str else 0

            if not run_id:
                run_id = f"{sheet}_{current_dt.strftime('%Y%m%d_%H%M%S')}"

            state = {
                "run_id": run_id,
                "sheet": sheet,
                "sheet_id": sheet_id,
                "start_row": start_row,
                "mode": mode,
                "active_pid": pid,
                "status": "running",
                "termination_reason": None,
                "start_time_ist": now_str,
                "last_heartbeat_ist": now_str,
                "date_ist": date_str,
                "retry_count": retry_count
            }
            self._save_state(state)
            return state

    def update_heartbeat(self):
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            # Never overwrite terminal states (user_cancelled / completed / cutoff_5am / interrupted)
            if (
                state
                and state.get("status") == "running"
                and state.get("termination_reason") not in ("user_cancelled", "completed", "cutoff_5am", "external_termination")
            ):
                state["last_heartbeat_ist"] = get_now_ist().strftime("%Y-%m-%d %H:%M:%S")
                self._save_state(state)

    def record_completion(self):
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            if state:
                state["status"] = "completed"
                state["termination_reason"] = "completed"
                state["active_pid"] = None
                state["retry_count"] = 0
                state["last_heartbeat_ist"] = get_now_ist().strftime("%Y-%m-%d %H:%M:%S")
                self._save_state(state)

    def record_user_stop(self):
        with self._cross_process_lock():
            now_dt = get_now_ist()
            state = self._read_state_unlocked() or {
                "date_ist": get_cycle_date_ist(now_dt),
                "start_time_ist": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
            }
            state["status"] = "stopped"
            state["termination_reason"] = "user_cancelled"
            state["active_pid"] = None
            state["retry_count"] = 0
            state["last_heartbeat_ist"] = now_dt.strftime("%Y-%m-%d %H:%M:%S")
            self._save_state(state)

    def record_5am_cutoff(self):
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            if state:
                state["status"] = "stopped"
                state["termination_reason"] = "cutoff_5am"
                state["active_pid"] = None
                state["retry_count"] = 0
                state["last_heartbeat_ist"] = get_now_ist().strftime("%Y-%m-%d %H:%M:%S")
                self._save_state(state)

    def record_external_failure(self, exit_code: int):
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            if state:
                # Never downgrade an explicit user_cancelled stop into an external crash!
                if state.get("termination_reason") == "user_cancelled":
                    return
                state["status"] = "interrupted"
                state["termination_reason"] = "external_termination"
                state["exit_code"] = exit_code
                state["active_pid"] = None
                state["last_heartbeat_ist"] = get_now_ist().strftime("%Y-%m-%d %H:%M:%S")
                self._save_state(state)

    def increment_retry_count(self) -> int:
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            if state:
                cnt = state.get("retry_count", 0) + 1
                state["retry_count"] = cnt
                self._save_state(state)
                return cnt
            return 0

    def reset_retry_count(self):
        with self._cross_process_lock():
            state = self._read_state_unlocked()
            if state:
                state["retry_count"] = 0
                self._save_state(state)

    def should_auto_resume(self, current_dt: Optional[datetime.datetime] = None) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """
        Determines if the previous execution was terminated externally (desktop shutdown, OOM, crash)
        and should be autonomously smart-resumed.
        Returns (True, state_dict) if:
          1. Previous run was marked 'running' or 'interrupted'.
          2. Previous PID is no longer alive in the operating system.
          3. Termination reason is NOT user_cancelled, NOT cutoff_5am, and NOT completed.
          4. Run belongs to the current daily cycle (today in IST, after 5am refresh).
          5. Not currently within the 5:00 - 5:05 AM IST daily refresh window.
          6. Consecutive retry count < MAX_AUTO_RETRIES.
        """
        state = self.get_state()
        if not state:
            return False, None

        if current_dt is None:
            current_dt = get_now_ist()
        elif current_dt.tzinfo is None:
            current_dt = current_dt.replace(tzinfo=IST_TZ)
        else:
            current_dt = current_dt.astimezone(IST_TZ)

        # 1. User stopped, completed, or 5am cutoff -> NEVER resume
        term_reason = state.get("termination_reason")
        if term_reason in ("user_cancelled", "cutoff_5am", "completed"):
            return False, None

        status = state.get("status")
        if status == "completed":
            return False, None

        # 2. Daily cycle check: If run was from a previous date, sheet was wiped at 11:30 PM cutoff
        run_date_ist = state.get("date_ist")
        today_cycle_ist = get_cycle_date_ist(current_dt)
        if run_date_ist != today_cycle_ist:
            return False, None

        # 3. 23:40 - 00:05 IST blackout window: allow drain-only crash resume up to 23:40 IST
        # (scraping stays blocked >=23:00, NIM stops >=23:30, Tracxn writes stop >=23:45)
        if is_drain_resume_cutoff_window(current_dt) or is_5am_ist_cutoff(current_dt):
            return False, None

        # 4. Max auto-retries cap to prevent tight crash loops
        retry_count = state.get("retry_count", 0)
        if retry_count >= self.MAX_AUTO_RETRIES:
            return False, None

        # 5. Check if process is still running
        pid = state.get("active_pid")
        if pid and is_pid_alive(pid):
            # Process is still actively running in OS!
            return False, None

        # Process was marked running/interrupted but PID is dead, and not stopped by user:
        # This was an external/infra termination!
        return True, state
