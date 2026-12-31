import os
import sys
import csv
import contextvars
import threading
try:
    import fcntl
except ImportError:
    fcntl = None
csv.field_size_limit(min(sys.maxsize, 2147483647))
from typing import List, Dict, Tuple, Optional, Any

_FORCE_EXPLICIT_TRACXN_TOKEN: contextvars.ContextVar[bool] = contextvars.ContextVar("_FORCE_EXPLICIT_TRACXN_TOKEN", default=False)
_EXPLICIT_API_MAX_RETRIES: contextvars.ContextVar[Optional[int]] = contextvars.ContextVar("_EXPLICIT_API_MAX_RETRIES", default=None)

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
_ROOT_DIR = os.path.dirname(_BASE_DIR)
if _ROOT_DIR not in sys.path:
    sys.path.insert(0, _ROOT_DIR)
if _BASE_DIR not in sys.path:
    sys.path.insert(0, _BASE_DIR)

from fwd_engine.core.config import create_sheet_settings
from fwd_engine.core.paths import ROOT_DIR as _CANONICAL_ROOT_DIR, get_sheet_dir as _get_canonical_sheet_dir

try:
    _init_snum = int(os.getenv("FWD_SHEET_NUM") or os.getenv("ACTIVE_SHEET_NUM") or "1")
    settings = create_sheet_settings(_init_snum, base_dir=_get_canonical_sheet_dir(_init_snum))
except Exception:
    settings = None
from fwd_engine.core.key_manager import TracxnKeyManager, NIMKeyManager, get_sharded_nim_keys, get_all_nim_keys
from fwd_engine.scraping.tech_crawler import TechCrawlerClient, is_valid_s3_url, extract_tc_error_details
from fwd_engine.scraping.waterfall_scraper import WaterfallScraper
from fwd_engine.core.local_cache import LocalSheetCache, ExecutionTracker, is_5am_ist_cutoff, is_pre_cutoff_window, is_before_4am_ist, get_now_ist, get_ist_timestamp, safe_str, is_nim_dead_domain
from fwd_engine.scraping.backlog_manager import BacklogManager
from fwd_engine.ingestion.tracxn_client import TracxnClient
from fwd_engine.core.system_health import trim_memory, SystemHealthMonitor
from fwd_engine.reporting.gsheet_circuit_breaker import GSheetCircuitBreaker, is_doc_too_large_error, is_csv_only_mode, set_csv_only_mode
from fwd_engine.reporting.bulk_sync import bulk_sync_cache_to_sheet
from fwd_engine.scraping.raw_data_cleaner import clean_tc_markdown
from fwd_engine.core.local_cache import (
    is_tc_gen_cutoff_window,
    is_nim_drain_cutoff_window,
    is_drain_resume_cutoff_window,
    is_tracxn_write_cutoff_window,
)
from fwd_engine.core.system_hygiene import build_rotating_file_handler
from fwd_engine.scraping.waterfall_scraper import batch_dns_prefilter, close_all_browser_pools
from fwd_engine.scraping.website_classifier import classify_website, TERMINAL_SKIP_STATUSES
from fwd_engine.enrichment.cdp_integration import classify_manual_team_with_reason, is_cdp_ready_for_publish, publish_cdp_to_tracxn_async, run_cdp_for_domain_async
from fwd_engine.enrichment.cpt_extractor import compute_cdp_needs_manual, execute_cpt_write_api, extract_company_data_points
from fwd_engine.reporting.daily_lifecycle import is_waterfall_only_today
from fwd_engine.enrichment.cdp_source_tracker import init_cdp_source_tracker, record_cdp_sources
from fwd_engine.ai.external_api_tracker import init_external_api_tracker
from fwd_engine.ai.gemini_call_tracker import init_gemini_call_tracker, record_gemini_call
from fwd_engine.core.sheet_registry import get_main_sheet_id, get_main_sheet_ids, get_sheet_id, get_sheet_str
from fwd_engine.enrichment.redirecting_exporter import (
    enqueue_redirecting_domain,
    flush_redirecting_buffer,
    push_redirecting_domains_to_sheet,
    resolve_or_create_primary_domain,
)
from fwd_engine.enrichment.ss_handoff import push_published_domains_to_ss
from fwd_engine.core.schema_constants import (
    COL_ADDRESS,
    COL_CDP_SHEET,
    COL_CF_IF_TIME,
    COL_COMPANY_NAME,
    COL_CRAWLING_STATUS,
    COL_CURATION_SHEET,
    COL_CURATION_TYPE,
    COL_DOMAIN,
    COL_DOMAIN_PROFILE_ID,
    COL_EMAIL,
    COL_ENGINE_CLEARED_TIME,
    COL_ENGINE_PICKED_TIME,
    COL_ERROR_CODE,
    COL_ERROR_REASON,
    COL_FEED_ID,
    COL_FEED_NAME,
    COL_FEED_NUM,
    COL_FEED_VERIFICATION,
    COL_FY,
    COL_HASHTAGS_ADDED,
    COL_IF_ID,
    COL_IF_NAME,
    COL_IF_NUM,
    COL_IF_PF_TIME,
    COL_LD,
    COL_LINKEDIN,
    COL_LOGO,
    COL_MANUAL_WORK,
    COL_PHONE,
    COL_PUBLISHED_STATUS,
    COL_PUBLISH_FUNNEL_ID,
    COL_PUBLISH_FUNNEL_NAME,
    COL_RAW_DATA,
    COL_SCRAPING_CLEAR_TIME,
    COL_SCRAPING_PICK_TIME,
    COL_SCRAPING_STATUS,
    COL_SCRAPING_TYPE,
    COL_SD,
    COL_SOCIAL_MEDIA,
    COL_SOURCE,
    COL_TC_DONE_TIMESTAMP,
    COL_TC_DONE_URL,
    COL_TC_FINAL_URL,
    COL_TC_HTTP_STATUS,
    COL_TC_JOB_ID,
    COL_TC_S3_HTML,
    COL_TC_S3_MARKDOWN,
    COL_TC_SIGNALS,
    COL_TC_STATUS,
    COL_TC_TIMESTAMP,
    COL_WRITE_API_PF_STATUS,
    COL_WRITE_API_STATUS,
    TOTAL_SCHEMA_COLUMNS,
    auto_upgrade_csv_to_62col,
    convert_legacy_row_to_62col,
    ensure_operations_49col_schema,
    ensure_operations_62col_schema,
    is_p0_payload,
)
from fwd_engine.enrichment.sr_integration import (
    OP_SCHEMA_COL_COUNT,
    OP_IDX_SD,
    OP_IDX_LD,
    OP_IDX_IF_NUM,
    OP_IDX_IF_NAME,
    OP_IDX_IF_ID,
    OP_IDX_FEED_NUM,
    OP_IDX_PUB_FUNNEL_NAME,
    OP_IDX_CF_IF_STATUS,
    OP_IDX_IF_PF_STATUS,
    OP_IDX_HASHTAGS_ADDED,
    OP_IDX_ELIGIBLE_CPT,
    prep_summary_input,
    is_valid_sd_ld,
    generate_sr_sd_ld_async,
    merge_sr_and_discovery_hashtags,
    is_operations_row_eligible_for_cpt,
    sync_sr_profile_descriptions_async,
    load_consolidated_prompts,
)


from fwd_engine.reporting.sheet_io import (
    get_column_letter,
    get_valid_dates,
    get_service_account_credentials,
    get_gspread_client_General,
    get_gspread_client,
    get_backup_service_account_credentials,
    get_gspread_client_General_Backup,
    get_gspread_client_backup,
    is_pipeline_sheet,
    open_sheet_with_fallback,
    persist_local_sheet_csv,
    _format_sheet_cell,
)
from fwd_engine.ai.prompt_loader import (
    sanitize_summary_output,
    Utility_Replace_Response,
    _if_name_variants,
    _parse_sr_prompts_rows,
    _build_funnel_prompt_maps_from_centralised,
    classify_terminal_if_action,
    _lookup_feed_mapping_row,
    parse_feed_check_verdict,
)
from fwd_engine.ai.llm_clients import (
    GeminiCacheError,
    get_nim_ssl_context,
    get_cached_nim_summary,
    store_cached_nim_summary,
    Create_Daily_Cache_Non_ASYNC,
    Create_Daily_Cache,
    Delete_Cache,
    Delete_All_Caches,
    get_gemini_cache_validity_hours,
    ensure_valid_gemini_cache,
    run_feed_check_verification_async,
)
from fwd_engine.enrichment.tracxn_actions import (
    _EXPLICIT_API_MAX_RETRIES,
    _FORCE_EXPLICIT_TRACXN_TOKEN,
    configure_tracxn_actions,
    get_api_result,
    get_api_result_async,
    _is_tracxn_write_apis_enabled,
    Domain_HashTag,
    Domain_HashTag_async,
    _get_all_available_tracxn_tokens,
    ensure_domain_hashtags_with_retry,
    sync_post_movement_hashtags_async,
    Domain_HashTag_Remove_async,
    _resolve_tracxn_sync_token,
    _resolve_tracxn_async_token,
    WriteAPI_Domain_Funnel,
    WriteAPI_Domain_Funnel_async,
    Change_Domain_Funnel_Status,
    Change_Domain_Funnel_Status_async,
    Change_Domain_Funnel_Moved_Out,
    Change_Domain_Funnel_Moved_Out_async,
    Domain_Snoozed,
    Domain_Snoozed_async,
    Domain_ESCALATED_With_Tab_async,
    Domain_MARKED_FOR_LATER_With_Tab_async,
    Domain_MARKED_IRRELEVANT,
    Domain_MARKED_IRRELEVANT_async,
    Domain_Funnel_Assign,
    Domain_Funnel_Assign_async,
)


def build_non_p0_unable_to_publish_reason(
    cdp_res: Optional[Dict[str, Any]] = None,
    feed_check: str = "",
    both_movements_done: bool = False,
) -> str:
    """
    Builds a clear 30-day snooze reason for Non-P0 domains where automation was attempted
    but publishing could not complete due to missing data points or classification failure.
    """
    cdp = cdp_res if isinstance(cdp_res, dict) else {}
    missing_parts: List[str] = []
    if str(feed_check or "").strip().lower().startswith("no"):
        missing_parts.append("Feed Check rejected")
    elif not both_movements_done:
        missing_parts.append("Discovery classification/movement incomplete")

    from fwd_engine.enrichment.cdp_rules import missing_publish_cdp
    missing_parts.extend(missing_publish_cdp(cdp))

    detail = ", ".join(missing_parts) if missing_parts else "required publish data points missing"
    return f"Automation attempted (Non-P0) - unable to publish (missing: {detail}) - snoozed for 30 days"


def is_valid_company_name(val: Any) -> bool:
    """Returns True when Company Name is non-empty and not a sentinel/invalid token."""
    s = str(val or "").strip().upper()
    return s not in {"", "-", "NOT FOUND", "MISMATCH", "NO_DATA", "PARKED_LLM", "N/A", "NONE", "NULL"}


def classify_scrape_snooze(
    tc_status: str = "",
    tc_error_code: str = "",
    tc_error_reason: str = "",
    raw_text: str = "",
) -> Tuple[str, str]:
    """
    Applies Operations end-criteria snooze durations and exact reasons (for non-P0 domains):
      - Redirecting domains -> untouched (no snooze, exported to Redirecting Sheet)
      - Parked domains -> 90 days
      - Not working websites (DNS/HTTP error/dead) -> 90 days
      - Unable to scrape websites (waterfall/crawler failures) -> 30 days
    Returns (snooze_days, exact_reason) or ("", "").
    """
    st = str(tc_status or "").strip().upper()
    code = str(tc_error_code or "").strip().upper()
    reason = str(tc_error_reason or "").strip()
    raw_up = str(raw_text or "").strip()
    combined = f"{st} {code} {reason}".upper()

    if st == "REDIRECTION" or "REDIRECT" in st:
        return "", ""
    if "PARKED" in combined or st == "PARKED_DOMAIN":
        return "90", reason or "Parked domain - website is parked"
    if any(k in combined for k in ("FAILED_DNS", "DNS", "NXDOMAIN", "ERR_NAME_NOT_RESOLVED", "NOT WORKING", "HTTP 4", "HTTP 5", "DEAD")) or code in ("400", "403", "404", "410", "500", "502", "503", "522", "523"):
        detail = reason or code or st
        return "90", f"Website not working - {detail}"
    if st in ("FAILED", "FAILED_SCRAPE", "NO_CONTENT") or (not raw_up and st != "SUCCESS"):
        detail = reason or st or "scraping failed"
        return "30", f"Unable to scrape website - {detail}"
    return "", ""


import asyncio
import aiohttp
import gspread_asyncio
from oauth2client.service_account import ServiceAccountCredentials
from bs4 import BeautifulSoup
import logging
import hashlib
import threading
import re
import ssl
import time
from typing import List, Dict, Tuple, Optional
import json
from datetime import date, timedelta
import gspread
import concurrent.futures
import requests
from multiprocessing import Pool, TimeoutError
import os


try:
    import certifi
    os.environ.setdefault("SSL_CERT_FILE", certifi.where())
    os.environ.setdefault("REQUESTS_CA_BUNDLE", certifi.where())
except ImportError:
    certifi = None
import datetime
try:
    import zoneinfo
    IST = zoneinfo.ZoneInfo("Asia/Kolkata")
except Exception:
    import pytz
    IST = pytz.timezone("Asia/Kolkata")
import itertools

# from datetime import datetime  # Correct way
from datetime import date
from datetime import date, timedelta
from pprint import pprint


max_threads = os.cpu_count()

CURRENT_SHEET_NUM = 1
_SHEET_DIR = _get_canonical_sheet_dir(1, root_dir=_ROOT_DIR)
BASE_DIR = _SHEET_DIR
LOGS_DIR = os.path.join(BASE_DIR, 'Logs')
PROGRESS_FILE = os.path.join(BASE_DIR, '.progress.json')
STOP_FILE = os.path.join(BASE_DIR, '.stop_requested')
ACTIVE_FILE = os.path.join(BASE_DIR, '.active_state.json')
EXEC_STATE_FILE = os.path.join(BASE_DIR, ".execution_state.json")
EXEC_TRACKER = ExecutionTracker(EXEC_STATE_FILE)


class _LazyLocalCacheProxy:
    """Delays LocalSheetCache disk read & writer thread until first use so importing pipeline_engine never double-loads Sheet1."""

    def __init__(self, path_fn):
        self._path_fn = path_fn
        self._inst: Optional[LocalSheetCache] = None
        self._lock = threading.Lock()

    def _ensure(self) -> LocalSheetCache:
        if self._inst is None:
            with self._lock:
                if self._inst is None:
                    self._inst = LocalSheetCache(self._path_fn())
        return self._inst

    def is_initialized(self) -> bool:
        return self._inst is not None

    def close(self) -> None:
        if self._inst is not None:
            self._inst.close()
            self._inst = None

    def __getattr__(self, name: str):
        return getattr(self._ensure(), name)


LOCAL_CACHE: Any = _LazyLocalCacheProxy(lambda: os.path.join(BASE_DIR, "discovery_cache.csv"))
GSHEET_CIRCUIT_BREAKER = GSheetCircuitBreaker(name="Sheet1")
PENDING_SYNC_FILE = os.path.join(BASE_DIR, "pending_gsheet_sync.csv")
_PROGRESS_LOCK = threading.Lock()
def _resolve_health_threshold(kind: str, fallback: str) -> float:
    from fwd_engine.core.key_manager import resolve_host_identity
    ident = resolve_host_identity()
    host_suffix = "5321" if ident == "Desktop-5321" else ("5080" if ident == "Desktop-5080" else "")
    if host_suffix:
        host_val = os.getenv(f"SYSTEM_HEALTH_{kind}_THRESHOLD_{host_suffix}", "").strip()
        if host_val:
            return float(host_val)
    return float(os.getenv(f"SYSTEM_HEALTH_{kind}_THRESHOLD", fallback))


SYSTEM_HEALTH = SystemHealthMonitor(
    cpu_threshold=_resolve_health_threshold("CPU", "95.0"),
    mem_threshold=_resolve_health_threshold("MEM", "88.0"),
    cache_ttl=1.0
)

from fwd_engine.core.key_manager import (
    get_sheet_tracxn_tokens,
    get_sheet_nim_keys,
    get_sheet_all_nim_keys,
    sync_sheet_key_managers,
)

_LAST_KEY_SYNC_TS: float = 0.0

def _maybe_sync_sibling_keys(force: bool = False) -> None:
    """Periodically sync this sheet's Tracxn & NIM key pools with same-desktop sibling state (every 20s)."""
    global _LAST_KEY_SYNC_TS
    now = time.time()
    if not force and (now - _LAST_KEY_SYNC_TS) < 20.0:
        return
    _LAST_KEY_SYNC_TS = now
    try:
        s_num = int(CURRENT_SHEET_NUM)
        sync_sheet_key_managers(
            sheet_num=s_num,
            tracxn_km=globals().get("TRACXN_KEY_MANAGER"),
            nim_stage_managers={
                "SD_LD": globals().get("NIM_SD_LD_KEY_MANAGER"),
                "IF": globals().get("NIM_IF_KEY_MANAGER"),
                "FEED": globals().get("NIM_FEED_KEY_MANAGER"),
            },
            combined_nim_km=globals().get("NIM_KEY_MANAGER"),
            root_dir=_ROOT_DIR,
        )
    except Exception as e:
        logging.debug(f"Sibling key sync notice: {e}")


def configure_engine(sheet_num: int = 1, sheet_dir: str = None, sheet_id: str = None) -> Dict[str, Any]:
    """
    Dynamically configures the pipeline engine for a specific sheet (Sheet 1..4).
    Switches local cache, circuit breaker, isolated per-sheet Tracxn & NIM keys (with idle sibling borrowing),
    logs, and progress files.
    """
    global CURRENT_SHEET_NUM, _SHEET_DIR, BASE_DIR, LOGS_DIR, PROGRESS_FILE, STOP_FILE, ACTIVE_FILE
    global EXEC_STATE_FILE, EXEC_TRACKER, LOCAL_CACHE, GSHEET_CIRCUIT_BREAKER, PENDING_SYNC_FILE
    global CF_SHEET_ID, MAX_WORKERS, NIM_HARDCODED_KEYS, NIM_KEY_MANAGER, TOKEN_ROTATOR
    global NIM_SD_LD_KEY_MANAGER, NIM_IF_KEY_MANAGER, NIM_FEED_KEY_MANAGER
    global TRACXN_KEY_MANAGER, TRACXN_CLIENT, Tracxn_API_Token, _ENGINE_LOG_HANDLER

    CURRENT_SHEET_NUM = sheet_num
    os.environ["ACTIVE_SHEET_NUM"] = str(sheet_num)
    _SHEET_DIR = sheet_dir or _get_canonical_sheet_dir(sheet_num, ensure_exists=True)
    BASE_DIR = _SHEET_DIR
    LOGS_DIR = os.path.join(BASE_DIR, 'Logs')
    PROGRESS_FILE = os.path.join(BASE_DIR, '.progress.json')
    STOP_FILE = os.path.join(BASE_DIR, '.stop_requested')
    ACTIVE_FILE = os.path.join(BASE_DIR, '.active_state.json')
    EXEC_STATE_FILE = os.path.join(BASE_DIR, ".execution_state.json")
    EXEC_TRACKER = ExecutionTracker(EXEC_STATE_FILE)
    if sheet_id:
        CF_SHEET_ID = sheet_id
    elif settings is not None and hasattr(settings, f"CF_SHEET_ID_SHEET{sheet_num}"):
        CF_SHEET_ID = getattr(settings, f"CF_SHEET_ID_SHEET{sheet_num}")
    else:
        CF_SHEET_ID = get_main_sheet_id(sheet_num)

    # Idempotent cleanup: close any prior live cache / recovery watcher before opening target sheet
    prev_cache = globals().get("LOCAL_CACHE")
    if prev_cache is not None:
        try:
            if isinstance(prev_cache, _LazyLocalCacheProxy):
                if prev_cache.is_initialized():
                    prev_cache.close()
            elif hasattr(prev_cache, "close"):
                prev_cache.close()
        except Exception:
            pass
    prev_cb = globals().get("GSHEET_CIRCUIT_BREAKER")
    if prev_cb is not None and hasattr(prev_cb, "stop_recovery_watcher"):
        try:
            prev_cb.stop_recovery_watcher()
        except Exception:
            pass

    LOCAL_CACHE = LocalSheetCache(os.path.join(BASE_DIR, "discovery_cache.csv"))
    GSHEET_CIRCUIT_BREAKER = GSheetCircuitBreaker(name=f"Sheet{sheet_num}", sheet_dir=_SHEET_DIR, sheet_id=CF_SHEET_ID)
    PENDING_SYNC_FILE = os.path.join(BASE_DIR, "pending_gsheet_sync.csv")
    os.makedirs(LOGS_DIR, exist_ok=True)
    try:
        root_logger = logging.getLogger()
        if _ENGINE_LOG_HANDLER is not None:
            try:
                root_logger.removeHandler(_ENGINE_LOG_HANDLER)
                _ENGINE_LOG_HANDLER.close()
            except Exception:
                pass
            _ENGINE_LOG_HANDLER = None
        _ENGINE_LOG_HANDLER = build_rotating_file_handler(os.path.join(LOGS_DIR, 'discovery.log'))
        root_logger.addHandler(_ENGINE_LOG_HANDLER)
    except Exception:
        pass

    host_env = "MAX_WORKERS_5080" if sheet_num <= 2 else "MAX_WORKERS_5321"
    MAX_WORKERS = int(os.getenv(f"MAX_WORKERS_SHEET{sheet_num}", os.getenv(host_env, getattr(settings, "MAX_WORKERS", 10))))

    # Strict per-sheet Tracxn token pool (+ same-desktop idle sibling borrowing)
    TRACXN_KEY_MANAGER = TracxnKeyManager(sheet_num=sheet_num, root_dir=_ROOT_DIR)
    TRACXN_CLIENT = TracxnClient(token_rotator=TRACXN_KEY_MANAGER)
    if TRACXN_KEY_MANAGER.tokens:
        Tracxn_API_Token = TRACXN_KEY_MANAGER.tokens[0]
    configure_tracxn_actions(key_manager=TRACXN_KEY_MANAGER, client=TRACXN_CLIENT, api_token=Tracxn_API_Token, stop_file=STOP_FILE, sheet_num=sheet_num)

    # Strict per-sheet NVIDIA NIM stage pools (+ same-desktop idle sibling borrowing)
    sheet_all_nim = get_sheet_all_nim_keys(sheet_num, include_idle_sibling=True, root_dir=_ROOT_DIR)
    if not sheet_all_nim:
        nim_source = settings.NIM_API_KEYS if (settings and getattr(settings, "NIM_API_KEYS", None)) else None
        sheet_all_nim = get_sharded_nim_keys(sheet_num, total_sheets=4, keys=nim_source)
    NIM_HARDCODED_KEYS = list(sheet_all_nim)
    NIM_KEY_MANAGER = NIMKeyManager(list(NIM_HARDCODED_KEYS))
    TOKEN_ROTATOR = NIM_KEY_MANAGER

    def _build_stage_nim_manager(stage: str) -> NIMKeyManager:
        stage_keys = get_sheet_nim_keys(stage, sheet_num=sheet_num, include_idle_sibling=True, root_dir=_ROOT_DIR)
        if stage_keys:
            return NIMKeyManager(list(stage_keys))
        return NIM_KEY_MANAGER

    NIM_SD_LD_KEY_MANAGER = _build_stage_nim_manager("SD_LD")
    NIM_IF_KEY_MANAGER = _build_stage_nim_manager("IF")
    NIM_FEED_KEY_MANAGER = _build_stage_nim_manager("FEED")

    logging.info(
        f"🔑 [Sheet{sheet_num}] Isolated key pools initialized: "
        f"Tracxn={len(TRACXN_KEY_MANAGER.tokens)} | "
        f"NIM SD/LD={len(NIM_SD_LD_KEY_MANAGER.keys)}, IF={len(NIM_IF_KEY_MANAGER.keys)}, "
        f"Feed={len(NIM_FEED_KEY_MANAGER.keys)}, TotalNIM={len(NIM_KEY_MANAGER.keys)}"
    )
    init_gemini_call_tracker(_SHEET_DIR)
    init_cdp_source_tracker(_SHEET_DIR)
    init_external_api_tracker(_SHEET_DIR)

    return {
        "sheet_num": sheet_num,
        "sheet_dir": _SHEET_DIR,
        "logs_dir": LOGS_DIR,
        "circuit_breaker_name": GSHEET_CIRCUIT_BREAKER.name,
        "nim_keys": list(NIM_HARDCODED_KEYS),
        "tracxn_tokens": list(TRACXN_KEY_MANAGER.tokens),
        "sheet_id": CF_SHEET_ID,
        "max_workers": MAX_WORKERS,
    }

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Linux-specific: proactively raise file descriptor limit for high-concurrency async I/O
def _optimize_file_descriptor_limit(target_limit: int = 65536) -> int:
    """Programmatically optimize the OS file descriptor limit (RLIMIT_NOFILE).
    Critical on Linux to prevent EMFILE errors under high concurrency."""
    try:
        import resource
        soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        hard_limit = hard if hard > 0 else target_limit
        for limit in [min(target_limit, hard_limit), 32768, 10240, 4096, 2048]:
            try:
                resource.setrlimit(resource.RLIMIT_NOFILE, (limit, hard))
                logging.info(f"File descriptor limit set to {limit} (was {soft})")
                return limit
            except Exception:
                continue
        return soft
    except Exception:
        return 256

_optimize_file_descriptor_limit()
try:
    if hasattr(os, "nice"):
        os.nice(10)
except Exception:
    pass

discovery_log_path = os.path.join(LOGS_DIR, 'discovery.log')
_ENGINE_LOG_HANDLER = None
_LAST_PROGRESS_WRITE_TS: float = 0.0

from fwd_engine.reporting.dashboard_metrics import is_row_eligible_for_next_dept

def update_progress_file(current: int, total: int, success: int, fail: int, phase: str = "", stage_details: str = "", pending_tc: int = 0, mode: str = "", scraped_count: int = None, nim_count: int = None, gemini_count: int = None, tracxn_count: int = None, tc_success: int = None, active_workers: int = None, nim_workers: int = None, downstream_workers: int = None, fully_completed: int = None, pf_completed: int = None, eligible_completed: int = None, force: bool = False):
    global _LAST_PROGRESS_WRITE_TS
    now_ts = time.monotonic()
    is_terminal_phase = str(phase or "").strip().lower() in ("completed", "failed", "stopped", "cutoff paused")
    if not force and not is_terminal_phase and (total <= 0 or (current or 0) < total) and (now_ts - _LAST_PROGRESS_WRITE_TS) < 2.0:
        return
    _LAST_PROGRESS_WRITE_TS = now_ts
    with _PROGRESS_LOCK:
        prev_prog = {}
        if os.path.exists(PROGRESS_FILE):
            try:
                with open(PROGRESS_FILE, 'r') as f:
                    prev_prog = json.load(f)
            except Exception:
                pass

        # Preserve monotonic counters across minor row shifts (e.g. redirect row insert/delete or 0-total transitional updates);
        # only reset prev_prog when total changes dramatically (>10% and >50 rows), indicating a fresh batch.
        prev_total = int(prev_prog.get('total') or 0)
        cur_total = int(total or 0)
        if prev_total > 0 and cur_total > 0 and abs(prev_total - cur_total) > max(50, int(prev_total * 0.1)):
            prev_prog = {}

        live_tc_success = tc_success if tc_success is not None else max(prev_prog.get('tc_success', 0), success if success is not None else 0)
        live_scraped_count = scraped_count if scraped_count is not None else max(prev_prog.get('scraped_count', 0), live_tc_success)
        live_nim_count = nim_count if nim_count is not None else prev_prog.get('nim_count', 0)
        live_gemini_count = gemini_count if gemini_count is not None else prev_prog.get('gemini_count', 0)

        # If phase is a scanning/polling/recovery check, 'current' is the cursor of scanned rows, NOT completed movements!
        is_scan_phase = any(k in (phase or "") for k in ("Review", "Ingestion", "Checking", "Waiting", "Polling", "Recovery"))
        if is_scan_phase:
            live_tracxn_count = tracxn_count if tracxn_count is not None else prev_prog.get('tracxn_count', 0)
        else:
            live_tracxn_count = tracxn_count if tracxn_count is not None else max(prev_prog.get('tracxn_count', 0), current if current is not None else 0)

        # Cascading waterfall enforcement: Tracxn <= Gemini <= NIM
        if live_nim_count > 0:
            live_gemini_count = min(live_gemini_count, live_nim_count)
            live_tracxn_count = min(live_tracxn_count, live_gemini_count)

        live_fully_completed = fully_completed if fully_completed is not None else (tracxn_count if tracxn_count is not None else prev_prog.get('fully_completed', live_tracxn_count))
        live_pf_completed = pf_completed if pf_completed is not None else prev_prog.get('pf_completed', 0)
        live_eligible_completed = eligible_completed if eligible_completed is not None else prev_prog.get('eligible_completed', 0)

        live_active_workers = active_workers if active_workers is not None else prev_prog.get('active_workers', 48)
        live_nim_workers = nim_workers if nim_workers is not None else prev_prog.get('nim_workers', 16)
        live_downstream_workers = downstream_workers if downstream_workers is not None else prev_prog.get('downstream_workers', 32)

        _maybe_sync_sibling_keys()
        prog_data = {
            'current': live_fully_completed,
            'total': cur_total if cur_total > 0 else prev_total,
            'success': live_tc_success,
            'fail': fail,
            'phase': phase,
            'stage_details': stage_details,
            'pending_tc': pending_tc,
            'mode': mode,
            'scraped_count': live_scraped_count,
            'tc_success': live_tc_success,
            'nim_count': live_nim_count,
            'gemini_count': live_gemini_count,
            'tracxn_count': live_tracxn_count,
            'fully_completed': live_fully_completed,
            'pf_completed': live_pf_completed,
            'eligible_completed': live_eligible_completed,
            'active_tc_keys': TRACXN_KEY_MANAGER.get_active_tokens_count() if 'TRACXN_KEY_MANAGER' in globals() else prev_prog.get('active_tc_keys', 11),
            'total_tc_keys': len(getattr(TRACXN_KEY_MANAGER, 'tokens', [])) if 'TRACXN_KEY_MANAGER' in globals() else prev_prog.get('total_tc_keys', 13),
            'active_nim_keys': NIM_KEY_MANAGER.get_active_keys_count() if ('NIM_KEY_MANAGER' in globals() and hasattr(NIM_KEY_MANAGER, 'get_active_keys_count')) else (len(getattr(NIM_KEY_MANAGER, 'keys', [])) if 'NIM_KEY_MANAGER' in globals() else prev_prog.get('active_nim_keys', 8)),
            'total_nim_keys': len(getattr(NIM_KEY_MANAGER, 'keys', [])) if 'NIM_KEY_MANAGER' in globals() else prev_prog.get('total_nim_keys', 8),
            'active_workers': live_active_workers,
            'nim_workers': live_nim_workers,
            'downstream_workers': live_downstream_workers
        }
        tmp_path = f"{PROGRESS_FILE}.tmp.{os.getpid()}"
        try:
            with open(tmp_path, 'w') as pf:
                json.dump(prog_data, pf)
            os.replace(tmp_path, PROGRESS_FILE)
        except Exception:
            try:
                with open(PROGRESS_FILE, 'w') as pf:
                    json.dump(prog_data, pf)
            except Exception:
                pass

    try:
        EXEC_TRACKER.update_heartbeat()
    except Exception:
        pass

import signal

def _handle_user_signal(signum, frame):
    is_explicit_stop = (signum == signal.SIGINT) or os.path.exists(STOP_FILE)
    if is_explicit_stop:
        logging.info(f"Signal {signum} received by main process (explicit stop). Recording user stop...")
        try:
            EXEC_TRACKER.record_user_stop()
        except Exception:
            pass
    else:
        logging.info(
            f"Signal {signum} (SIGTERM) received without .stop_requested (planned service restart/shutdown); "
            "preserving active state for Smart Auto-Resume."
        )
    sys.exit(130 if signum == signal.SIGINT else 143)

try:
    signal.signal(signal.SIGINT, _handle_user_signal)
    signal.signal(signal.SIGTERM, _handle_user_signal)
except Exception:
    pass

def is_row_tracxn_movement_completed(row: list) -> bool:
    """
    Returns True ONLY if all required Tracxn movements for the domain are fully executed:
    1. If a feed is present (Col AR / idx 43): BOTH CF movement (Col AX) AND PF movement (Col AZ) must be completed.
    2. If a terminal IF is present (Col AL / idx 37): CF movement (Col AX) must be completed.
    3. Excludes scraper/dead domain terminal exits (strictly measures confirmed Tracxn platform movements).
    """
    if not row or not row[0] or not str(row[0]).strip():
        return False

    valid_statuses = {
        "DONE", "YES", "TRUE", "MOVED", "MOVED_OUT",
        "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"
    }

    def _is_valid_timestamp(s: str) -> bool:
        s = str(s).strip()
        if len(s) >= 8 and (":" in s or "/" in s or "-" in s) and s.upper() not in valid_statuses and not s.startswith("http"):
            return True
        return False

    cf_done = len(row) > OP_IDX_CF_IF_STATUS and str(row[OP_IDX_CF_IF_STATUS]).strip().upper() in valid_statuses
    pf_done = len(row) > OP_IDX_IF_PF_STATUS and str(row[OP_IDX_IF_PF_STATUS]).strip().upper() in valid_statuses

    feed_val = str(row[OP_IDX_FEED_NUM]).strip() if len(row) > OP_IDX_FEED_NUM else ""
    if_val = str(row[OP_IDX_IF_NUM]).strip().upper() if len(row) > OP_IDX_IF_NUM else ""

    # If domain has a feed number, both CF->IF and IF->PF must be completed
    if feed_val:
        return cf_done and pf_done

    # Terminal IF classification (irrelevance, escalation, snooze): CF->IF is sufficient
    if any(term in if_val for term in ("22", "23", "IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED")):
        return cf_done

    if cf_done and pf_done:
        return True

    return False


def is_row_fully_completed(row: list) -> bool:
    """
    Returns True if full end-to-end processing INCLUDING Tracxn movement is completed.
    Strictly enforced for 57-column master schema (Cols A-BE).
    """
    if not row or not row[0] or not str(row[0]).strip():
        return False

    valid_statuses = {
        "DONE", "YES", "TRUE", "MOVED", "MOVED_OUT",
        "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"
    }

    # Non-retryable terminal exit: Scraper failed after both Tech Crawler and Waterfall Scraper were attempted
    dom_k = str(row[0]).strip().lower()
    c_rec = LOCAL_CACHE.get_record(dom_k) if 'LOCAL_CACHE' in globals() else None
    c_rec = c_rec if isinstance(c_rec, dict) else {}

    crawl_st = str((row[COL_CRAWLING_STATUS] if len(row) > COL_CRAWLING_STATUS else "") or c_rec.get("engineClearedStatus") or "").strip().upper()
    if crawl_st in TERMINAL_SKIP_STATUSES:
        return True

    if len(row) > COL_SCRAPING_STATUS and str(row[COL_SCRAPING_STATUS]).strip().upper() == "FAILED":
        signals = str(c_rec.get("tc_signals") or (row[COL_TC_SIGNALS] if len(row) > COL_TC_SIGNALS else "") or "").strip().upper()
        if "WATERFALL_FAILED" in signals:
            return True

    # NO_CONTENT / FAILED_NO_CONTENT is terminal in Pass 1 / resume passes even after heavy-blob eviction
    # (Tier 2 priority recovery explicitly opts in via force_rescrape=True after Tier 1 finishes).
    sum_st = str(c_rec.get("summary_status") or "").strip().upper()
    if sum_st in ("NO_CONTENT", "FAILED_NO_CONTENT"):
        return True

    pub_st = str((row[COL_PUBLISHED_STATUS] if len(row) > COL_PUBLISHED_STATUS else "") or c_rec.get("cdp_published_status") or "").strip().upper()
    if pub_st in ("PUBLISHED", "ALREADY_PUBLISHED", "REJECTED", "SNOOZED") or "SKIPPED" in pub_st:
        return True

    cf_st_chk = str((row[OP_IDX_CF_IF_STATUS] if len(row) > OP_IDX_CF_IF_STATUS else "") or c_rec.get("cf_if_status") or "").strip().upper()
    if cf_st_chk in ("SKIPPED_UNASSIGNABLE", "SNOOZED", "MARKED_IRRELEVANT", "ESCALATED") or "SKIPPED" in cf_st_chk:
        return True

    feed_verif_chk = str((row[COL_FEED_VERIFICATION] if len(row) > COL_FEED_VERIFICATION else "") or c_rec.get("feed_verification") or "").strip().lower()
    if feed_verif_chk.startswith("no"):
        return True

    feed_num_raw_chk = str((row[COL_FEED_NUM] if len(row) > COL_FEED_NUM else "") or c_rec.get("output_data_feed") or c_rec.get("feed_num") or "").strip().upper()
    feed_name_raw_chk = str((row[COL_FEED_NAME] if len(row) > COL_FEED_NAME else "") or c_rec.get("final_feed_name") or c_rec.get("feed_name") or "").strip().upper()
    _terminal_feeds_chk = {"NONE OF THE ABOVE", "NOT APPLICABLE", "N/A", "NA", "NO MATCHING FEED", "NO RELEVANT FEED", "UNCLASSIFIED"}
    if feed_num_raw_chk in _terminal_feeds_chk or feed_name_raw_chk in _terminal_feeds_chk:
        return True

    # If SD and LD are present and Industry or Feed prediction is missing/failed on a non-terminal row,
    # keep incomplete so Tier 1 NIM recovery reattempts until Industry & Feed are generated.
    sr_sd_chk = str((row[COL_SD] if len(row) > COL_SD else "") or c_rec.get("sr_sd") or "").strip()
    sr_ld_chk = str((row[COL_LD] if len(row) > COL_LD else "") or c_rec.get("sr_ld") or "").strip()
    if_num_chk = str((row[COL_IF_NUM] if len(row) > COL_IF_NUM else "") or c_rec.get("output_data_if") or c_rec.get("if_num") or "").strip().upper()
    feed_num_chk = str((row[COL_FEED_NUM] if len(row) > COL_FEED_NUM else "") or c_rec.get("output_data_feed") or c_rec.get("feed_num") or "").strip().upper()
    if (
        cf_st_chk not in ("MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER")
        and is_valid_sd_ld(sr_sd_chk, sr_ld_chk)
        and if_num_chk in ("", "FAILED", "ERROR", "NONE", "NAN", "NULL")
    ):
        return False
    if (
        cf_st_chk not in ("MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER")
        and is_valid_sd_ld(sr_sd_chk, sr_ld_chk)
        and if_num_chk not in ("", "FAILED", "ERROR", "NONE", "NAN", "NULL", "22", "23", "MARKED_IRRELEVANT", "ESCALATED")
        and feed_num_chk in ("", "FAILED", "ERROR", "NONE", "NAN", "NULL")
    ):
        return False

    # If movements are DONE but domain is not yet published AND now qualifies under CDP rules
    # (valid Company Name), reopen it so the engine publishes & hands off to SS.
    if not pub_st and len(row) > COL_LINKEDIN:
        cdp_snapshot = {
            "company_name": str(row[COL_COMPANY_NAME] or "").strip(),
            "logo": str(row[COL_LOGO] or "").strip() if len(row) > COL_LOGO else "",
            "fy": str(row[COL_FY] or "").strip(),
            "address": str(row[COL_ADDRESS] or "").strip(),
            "linkedin": str(row[COL_LINKEDIN] or "").strip(),
        }
        if is_cdp_ready_for_publish(
            str(row[COL_IF_NUM] or "").strip() if len(row) > COL_IF_NUM else "",
            str(row[COL_FEED_NUM] or "").strip() if len(row) > COL_FEED_NUM else "",
            str(row[COL_SD] or "").strip() if len(row) > COL_SD else "",
            str(row[COL_LD] or "").strip() if len(row) > COL_LD else "",
            str(row[COL_PUBLISH_FUNNEL_NAME] or "").strip() if len(row) > COL_PUBLISH_FUNNEL_NAME else "",
            str(row[COL_WRITE_API_STATUS] or "").strip() if len(row) > COL_WRITE_API_STATUS else "",
            str(row[COL_WRITE_API_PF_STATUS] or "").strip() if len(row) > COL_WRITE_API_PF_STATUS else "",
            str(row[COL_HASHTAGS_ADDED] or "").strip() if len(row) > COL_HASHTAGS_ADDED else "",
            "Yes",
            cdp_snapshot,
        ):
            return False

    return is_row_tracxn_movement_completed(row)


def is_row_hashtags_missing(row: list) -> bool:
    """Returns True if Tracxn movements succeeded (Cols AF/AG == DONE) yet Col AH Hashtags Added is empty."""
    if not row or not row[0] or not str(row[0]).strip():
        return False

    cf_st = str(row[COL_WRITE_API_STATUS]).strip().upper() if len(row) > COL_WRITE_API_STATUS else ""
    pf_st = str(row[COL_WRITE_API_PF_STATUS]).strip().upper() if len(row) > COL_WRITE_API_PF_STATUS else ""
    tags_combined = str(row[COL_HASHTAGS_ADDED]).strip() if len(row) > COL_HASHTAGS_ADDED else ""
    if cf_st == "DONE" and pf_st == "DONE" and not tags_combined:
        return True
    return False


def is_eligible_for_tc_30min_recheck(row: list, active_waterfall_in_flight: Optional[set] = None) -> bool:
    """Candidate check for 30-Minute Tech Crawler Recheck using local cache + 49-col sheet."""
    if not row or not row[0] or not str(row[0]).strip():
        return False
    domain = str(row[0]).strip().lower()
    if active_waterfall_in_flight and domain in active_waterfall_in_flight:
        return False

    c_rec = LOCAL_CACHE.get_record(domain) if 'LOCAL_CACHE' in globals() else None
    tc_job_id = str((c_rec or {}).get("tc_job_id") or "").strip()
    if not tc_job_id:
        return False

    err_c = str(row[COL_ERROR_CODE]).strip() if len(row) > COL_ERROR_CODE else ""
    err_r = str(row[COL_ERROR_REASON]).strip() if len(row) > COL_ERROR_REASON else ""
    if "extract_tc_error_details" in err_r:
        err_c = ""
        err_r = ""
    if err_c or err_r:
        return False

    signals = str((c_rec or {}).get("tc_signals") or "").strip().upper()
    if "WATERFALL" in signals:
        return False

    raw_data = str((c_rec or {}).get("scrappingBeautySoup") or "").strip()
    if len(raw_data) >= 50 and raw_data != "['Website is not working.']":
        return False

    return True


# **************************************************************************************************************************
# *************************************** Configuration *************************************************
# **************************************************************************************************************************

# Global variables
geminiCalls = 0
MAIN_PROMPTS = []  # Fixed the issue by initializing as an empty list

MAX_PROMPT_SIZE = 40000
SLICE_SIZE = 40000

# Request headers
mainheaders = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36',
    'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,image/apng,*/*;q=0.8',
    'Accept-Language': 'en-US,en;q=0.9',
}


# Google Sheets Configuration
CF_SHEET_ID = settings.CF_SHEET_ID
if "--sheet_id" in sys.argv:
    try:
        _idx = sys.argv.index("--sheet_id")
        if _idx + 1 < len(sys.argv):
            CF_SHEET_ID = sys.argv[_idx + 1]
    except Exception:
        pass
CF_EXTRACTING_SHEET_NAME = get_sheet_str("CF_EXTRACTING_SHEET_NAME")
IF_EXTRACTING_SHEET_NAME = get_sheet_str("IF_EXTRACTING_SHEET_NAME")

CREDENTIALS_FILE = settings.CREDENTIALS_FILE
MAX_WORKERS = int(os.getenv("MAX_WORKERS_SHEET1", os.getenv("MAX_WORKERS_5080", getattr(settings, "MAX_WORKERS", 10))))
BATCH_SIZE = settings.BATCH_SIZE  # Default 100 rows per batch
_WORKSHEET_CACHE = {}
Config_Sheet_ID = settings.Config_Sheet_ID

To_Review_TAG_NAME = "bu_llm_domainformanualreview" #"domainformanualreview"
Wrong_Validated_IF_Tag_Name = "bu_llm_domainwrong_if_validation" #"domainwrong_if_validation"
Wrong_Validated_Feed_Tag_Name = "bu_llm_domainwrong_feed_validation" #"domainwrong_feed_validation"
Discovery_Processing_TAG_NAME = "bu_llm_discovery_processing"
COMMENT = "This is a Write API Movement by Gemini"
Wrong_Validation_COMMENT = "This is a Write API Movement by Gemini(Marked for Manager review)"

GEMINI_TOKEN = settings.GEMINI_TOKEN
Tracxn_API_Token = settings.Tracxn_API_Token

TRACXN_KEY_MANAGER = TracxnKeyManager()
TRACXN_CLIENT = TracxnClient(token_rotator=TRACXN_KEY_MANAGER)
configure_tracxn_actions(key_manager=TRACXN_KEY_MANAGER, client=TRACXN_CLIENT, api_token=Tracxn_API_Token, stop_file=STOP_FILE)
BACKLOG_MANAGER = BacklogManager()

from fwd_engine.core.llm_config import (
    get_central_funnel_id,
    get_gemini_default_model,
    get_nvidia_endpoint,
    get_nvidia_feed_model,
    get_nvidia_if_model,
    get_nvidia_sd_ld_model,
)

Nvidia_SD_LD_Model = (get_nvidia_sd_ld_model() or (getattr(settings, "Nvidia_Base_Model", "") if settings else "")).strip()
Nvidia_Base_Model = Nvidia_SD_LD_Model
Nvidia_IF_Model = (get_nvidia_if_model() or (getattr(settings, "Nvidia_IF_Model", "") if settings else "") or Nvidia_SD_LD_Model).strip()
Nvidia_Feed_Model = (get_nvidia_feed_model() or (getattr(settings, "Nvidia_Feed_Model", "") if settings else "") or Nvidia_SD_LD_Model).strip()
Nvidia_Endpoint = get_nvidia_endpoint()

# Dedicated sharded NIM API keys for Sheet 1 (sharded across 4 sheets fleet-wide = zero key collision)
NIM_HARDCODED_KEYS = get_sharded_nim_keys(1, total_sheets=4, keys=settings.NIM_API_KEYS if settings else None)
NIM_KEY_MANAGER = NIMKeyManager(list(NIM_HARDCODED_KEYS))
TOKEN_ROTATOR = NIM_KEY_MANAGER

def _init_stage_nim_manager(env_var: str, sheet_num: int = 1) -> NIMKeyManager:
    raw_val = os.getenv(env_var, "").strip().strip('"').strip("'")
    pool = [k.strip() for k in raw_val.split(",") if k.strip() and not k.strip().startswith("<")]
    if pool:
        return NIMKeyManager(list(get_sharded_nim_keys(sheet_num, total_sheets=4, keys=pool)))
    return NIM_KEY_MANAGER

NIM_SD_LD_KEY_MANAGER = _init_stage_nim_manager("NIM_SD_LD_API_KEYS", 1)
NIM_IF_KEY_MANAGER = _init_stage_nim_manager("NIM_IF_API_KEYS", 1)
NIM_FEED_KEY_MANAGER = _init_stage_nim_manager("NIM_FEED_API_KEYS", 1)

# Error strings to check
CHECK_STRINGS = ["403 Forbidden", "Not Acceptable", "Coming Soon", "Javascript Enable", "Enable JavaScript", "Error 403", "Page Not Found"]
CHECK_EXACT = "Website is not working."

# Decoupled concurrency semaphores:
# Fast HTTP/DNS Waterfall concurrency (default 40); heavy browsers (Playwright/Camoufox)
# are independently bounded inside common/waterfall_scraper.py (4 each) to protect host CPU/RAM.
_WATERFALL_SEMAPHORE: Optional[asyncio.Semaphore] = None
_WATERFALL_SEMAPHORE_LOCK = threading.Lock()

def get_waterfall_semaphore() -> asyncio.Semaphore:
    global _WATERFALL_SEMAPHORE
    if _WATERFALL_SEMAPHORE is None:
        with _WATERFALL_SEMAPHORE_LOCK:
            if _WATERFALL_SEMAPHORE is None:
                limit = max(1, int(os.getenv("MAX_HTTP_SCRAPERS", os.getenv("MAX_WATERFALL_SCRAPERS", "40"))))
                _WATERFALL_SEMAPHORE = asyncio.Semaphore(limit)
    return _WATERFALL_SEMAPHORE



def calculate_dynamic_downstream_workers(num_nim_workers: int, queue_size: int = 0, max_allowed: int = 50) -> int:
    """
    Dynamically sizes Gemini downstream consumer workers to match or exceed NIM production.
    - Each NIM summary takes ~2s while Gemini downstream takes ~4s (IF + Feed calls).
    - Concurrency must be at least 2x NIM workers to match throughput.
    - If a backlog is detected (queue_size > 20), burst to max_allowed to drain rapidly.
    """
    if queue_size > 20:
        return max_allowed
    target = max(num_nim_workers * 2, 30)
    return min(max_allowed, target)


# valid_dates list kept for backward compatibility; dynamically refreshed via get_valid_dates()
valid_dates = get_valid_dates()

def safe_str(val):
    """Utility helper to safely handle None values when doing string operations."""
    return str(val) if val is not None else ""

# ********************************** Google Sheet Configuration *******************************************************************




# Async Google Sheets Client







async def read_sheet_data(client, SHEET_ID, sheet_name, start_row=3, start_col=1):
    logging.info(f"Opening sheet {SHEET_ID} [{sheet_name}] to load rows starting from row {start_row}...")

    # Fast-path: If CSV-only mode is active, load directly from local_sheet.csv (or promote from next_day_pre_crawl.csv)
    if _SHEET_DIR and is_csv_only_mode(_SHEET_DIR):
        local_sheet_csv = os.path.join(_SHEET_DIR, "local_sheet.csv")
        precrawl_csv = os.path.join(_SHEET_DIR, "next_day_pre_crawl.csv")

        target_csv = None
        if os.path.exists(local_sheet_csv) and os.path.getsize(local_sheet_csv) > 0:
            target_csv = local_sheet_csv
        elif os.path.exists(precrawl_csv) and os.path.getsize(precrawl_csv) > 0:
            try:
                import shutil
                shutil.copy2(precrawl_csv, local_sheet_csv)
                target_csv = local_sheet_csv
                logging.info(f"📂 [CSV-Only Mode] Promoted {precrawl_csv} to {local_sheet_csv}")
            except Exception as pe:
                logging.warning(f"Could not promote {precrawl_csv} to local_sheet.csv: {pe}")
                target_csv = precrawl_csv

        if target_csv and os.path.exists(target_csv):
            import csv
            logging.info(f"📂 [CSV-Only Mode] Active for {_SHEET_DIR}. Loading input rows directly from {target_csv}...")
            auto_upgrade_csv_to_62col(target_csv)
            with open(target_csv, "r", encoding="utf-8", errors="replace") as f:
                rows = list(csv.reader(f))
            padded_rows = []
            for r in rows:
                if r and any(c.strip() for c in r):
                    padded_rows.append(convert_legacy_row_to_62col(r))
            offset = max(0, start_row - 3)
            sliced = padded_rows[offset:]
            logging.info(f"📂 [CSV-Only Mode] Loaded {len(padded_rows)} total rows from {target_csv}. Sliced {len(sliced)} rows starting from row {start_row}.")
            return sliced
    is_pipe = is_pipeline_sheet(SHEET_ID)
    primary_mgr = await get_gspread_client()
    backup_mgr = await get_gspread_client_backup()

    if is_pipe:
        mgr_order = [m for m in (primary_mgr, backup_mgr) if m is not None]
    else:
        mgr_order = [m for m in (backup_mgr, primary_mgr) if m is not None]

    # Check if local state strongly expects non-empty rows (prevents transient empty GSheet glitches from faking 0 rows)
    expected_non_empty = False
    try:
        lc_obj = globals().get("LOCAL_CACHE")
        if lc_obj is not None and not isinstance(lc_obj, _LazyLocalCacheProxy) and len(getattr(lc_obj, "_cache", {}) or {}) > 0:
            expected_non_empty = True
        elif os.path.exists(PROGRESS_FILE):
            with open(PROGRESS_FILE, "r", encoding="utf-8") as pf_chk:
                p_prev = json.load(pf_chk)
                if int(p_prev.get("total", 0) or 0) > 0:
                    expected_non_empty = True
    except Exception:
        pass

    last_err: Optional[Exception] = None
    data: List[List[Any]] = []
    max_attempts = 5
    for attempt in range(1, max_attempts + 1):
        mgr = mgr_order[(attempt - 1) % len(mgr_order)] if mgr_order else None
        if mgr is None:
            raise ValueError(f"Unable to open sheet {SHEET_ID}: No async gspread credentials available.")
        try:
            gc = await mgr.authorize()
            sheet = await gc.open_by_key(SHEET_ID)
            worksheet = await sheet.worksheet(sheet_name)
            try:
                await ensure_operations_62col_schema(worksheet)
            except Exception as mig_err:
                logging.warning(f"⚠️ Auto 62-col schema migration check warning for [{sheet_name}]: {mig_err}")
            logging.info(f"Downloading rows from worksheet [{sheet_name}] (attempt {attempt}/{max_attempts})...")
            if hasattr(worksheet, "get_values"):
                data = await worksheet.get_values()
            else:
                data = await worksheet.get_all_values()
            sliced_probe = data[max(0, start_row - 1):] if data else []
            if not sliced_probe and expected_non_empty and attempt < 3:
                wait_s = min(16.0, 2.0 ** attempt)
                logging.warning(
                    f"⚠️ [read_sheet_data] Got 0 data rows for [{sheet_name}] despite non-empty local state "
                    f"(attempt {attempt}/{max_attempts}); retrying in {wait_s:.0f}s..."
                )
                await asyncio.sleep(wait_s)
                continue
            last_err = None
            break
        except Exception as e:
            last_err = e
            if attempt < max_attempts:
                wait_s = min(20.0, 2.0 ** attempt)
                logging.warning(
                    f"⚠️ [read_sheet_data] Attempt {attempt}/{max_attempts} failed for {SHEET_ID} [{sheet_name}] ({e}); "
                    f"retrying with next SA in {wait_s:.0f}s..."
                )
                await asyncio.sleep(wait_s)
            else:
                raise

    if last_err is not None:
        raise last_err

    raw_total = len(data) if data else 0
    sliced_data = data[max(0, start_row - 1):] if data else []
    logging.info(f"Retrieved {raw_total} total rows from [{sheet_name}]. Sliced {len(sliced_data)} rows starting from row {start_row}.")
    if not sliced_data and raw_total > 0:
        logging.warning(f"⚠️ start_row={start_row} is beyond the total rows ({raw_total}) in worksheet [{sheet_name}]! No domains to process.")
    return sliced_data






async def write_sheet_data(client, SHEET_ID, sheet_name, data, start_row, start_col=13):
    if not data or not data[0]:
        return

    if GSHEET_CIRCUIT_BREAKER.should_skip_gsheet():
        return

    cleaned_data = [[_format_sheet_cell(val) for val in row] for row in data]
    data = cleaned_data

    cache_key = (str(SHEET_ID).strip(), str(sheet_name).strip())
    worksheet = _WORKSHEET_CACHE.get(cache_key)

    async def _resolve_managers():
        is_pipe = is_pipeline_sheet(SHEET_ID)
        primary_mgr = await get_gspread_client()
        backup_mgr = await get_gspread_client_backup()
        if is_pipe:
            return primary_mgr, backup_mgr
        return (backup_mgr or primary_mgr), (primary_mgr if backup_mgr else None)

    if worksheet is None:
        first_mgr, second_mgr = await _resolve_managers()
        sheet = None
        if first_mgr:
            try:
                gc = await first_mgr.authorize()
                sheet = await gc.open_by_key(SHEET_ID)
            except Exception as e:
                if second_mgr:
                    logging.warning(f"First async client failed for sheet {SHEET_ID} ({e}). Retrying with fallback...")
                    gc = await second_mgr.authorize()
                    sheet = await gc.open_by_key(SHEET_ID)
                else:
                    raise
        elif second_mgr:
            gc = await second_mgr.authorize()
            sheet = await gc.open_by_key(SHEET_ID)

        worksheet = await sheet.worksheet(sheet_name)
        _WORKSHEET_CACHE[cache_key] = worksheet

    cell_range = f"{get_column_letter(start_col)}{start_row}:{get_column_letter(start_col + len(data[0]) - 1)}{start_row + len(data) - 1}"
    try:
        try:
            await worksheet.update(values=data, range_name=cell_range, value_input_option='USER_ENTERED')
        except TypeError:
            await worksheet.update(cell_range, data, value_input_option='USER_ENTERED')
        GSHEET_CIRCUIT_BREAKER.record_write_success()
    except Exception as update_err:
        if GSHEET_CIRCUIT_BREAKER.handle_error(update_err):
            return

        logging.warning(f"Worksheet update failed ({update_err}). Invalidating cache and retrying...")
        _WORKSHEET_CACHE.pop(cache_key, None)
        first_mgr, second_mgr = await _resolve_managers()
        sheet = None
        gc = await (second_mgr or first_mgr).authorize() if second_mgr else await first_mgr.authorize()
        sheet = await gc.open_by_key(SHEET_ID)
        worksheet = await sheet.worksheet(sheet_name)
        _WORKSHEET_CACHE[cache_key] = worksheet
        try:
            try:
                await worksheet.update(values=data, range_name=cell_range, value_input_option='USER_ENTERED')
            except TypeError:
                await worksheet.update(cell_range, data, value_input_option='USER_ENTERED')
            GSHEET_CIRCUIT_BREAKER.record_write_success()
        except Exception as retry_err:
            if GSHEET_CIRCUIT_BREAKER.handle_error(retry_err):
                return
            raise


async def batch_write_sheet_ranges(client, SHEET_ID, sheet_name, ranges, max_ranges_per_call=500):
    """
    Write multiple non-contiguous ranges to a Google Sheet in a single worksheet.batch_update()
    API call (chunked at max_ranges_per_call), replacing dozens of sequential worksheet.update()
    calls per flush that otherwise trigger Google Sheets 429 rate-limit storms.

    Args:
        ranges: Iterable of (start_row, start_col, data_2d) tuples (1-based row & col).
    Returns:
        True on success (or empty payload), False if skipped due to circuit breaker.
    """
    payload = []
    for item in (ranges or []):
        start_row, start_col, data = item
        if not data:
            continue
        norm_rows = [row if isinstance(row, list) else [row] for row in data]
        if not norm_rows or not norm_rows[0]:
            continue
        cleaned_data = [[_format_sheet_cell(val) for val in row] for row in norm_rows]
        max_cols = max(len(r) for r in cleaned_data)
        if max_cols <= 0:
            continue
        for r in cleaned_data:
            if len(r) < max_cols:
                r.extend([""] * (max_cols - len(r)))
        cell_range = (
            f"{get_column_letter(start_col)}{start_row}:"
            f"{get_column_letter(start_col + max_cols - 1)}{start_row + len(cleaned_data) - 1}"
        )
        payload.append({"range": cell_range, "values": cleaned_data})

    if not payload:
        return True

    if GSHEET_CIRCUIT_BREAKER.should_skip_gsheet():
        return False

    cache_key = (str(SHEET_ID).strip(), str(sheet_name).strip())
    worksheet = _WORKSHEET_CACHE.get(cache_key)

    first_mgr = None
    second_mgr = None

    async def _resolve_managers():
        nonlocal first_mgr, second_mgr
        if first_mgr is not None or second_mgr is not None:
            return
        is_pipe = is_pipeline_sheet(SHEET_ID)
        primary_mgr = await get_gspread_client()
        backup_mgr = await get_gspread_client_backup()
        if is_pipe:
            first_mgr, second_mgr = primary_mgr, backup_mgr
        else:
            first_mgr, second_mgr = (backup_mgr or primary_mgr), (primary_mgr if backup_mgr else None)

    if worksheet is None:
        await _resolve_managers()
        sheet = None
        if first_mgr:
            try:
                gc = await first_mgr.authorize()
                sheet = await gc.open_by_key(SHEET_ID)
            except Exception as e:
                if second_mgr:
                    logging.warning(f"First async client failed for sheet {SHEET_ID} ({e}). Retrying with fallback...")
                    gc = await second_mgr.authorize()
                    sheet = await gc.open_by_key(SHEET_ID)
                else:
                    raise
        elif second_mgr:
            gc = await second_mgr.authorize()
            sheet = await gc.open_by_key(SHEET_ID)

        worksheet = await sheet.worksheet(sheet_name)
        _WORKSHEET_CACHE[cache_key] = worksheet

    async def _send_chunks(ws):
        for i in range(0, len(payload), max_ranges_per_call):
            chunk = [dict(item) for item in payload[i : i + max_ranges_per_call]]
            await ws.batch_update(chunk, value_input_option="USER_ENTERED")

    try:
        await _send_chunks(worksheet)
        GSHEET_CIRCUIT_BREAKER.record_write_success()
        return True
    except Exception as update_err:
        if GSHEET_CIRCUIT_BREAKER.handle_error(update_err):
            return False

        logging.warning(f"Worksheet batch_update failed ({update_err}). Invalidating cache and retrying...")
        _WORKSHEET_CACHE.pop(cache_key, None)
        await _resolve_managers()
        mgr_to_use = second_mgr or first_mgr
        if mgr_to_use is None:
            raise
        gc = await mgr_to_use.authorize()
        sheet = await gc.open_by_key(SHEET_ID)
        worksheet = await sheet.worksheet(sheet_name)
        _WORKSHEET_CACHE[cache_key] = worksheet
        try:
            await _send_chunks(worksheet)
            GSHEET_CIRCUIT_BREAKER.record_write_success()
            return True
        except Exception as retry_err:
            if GSHEET_CIRCUIT_BREAKER.handle_error(retry_err):
                return False
            raise


# ****************************** Data Cleaning ************************************************************************

async def fetch_page(session, url, retries=3, delay=2):
    for attempt in range(retries):
        try:
            # logging.info(f"Fetching URL: {url} (Attempt {attempt + 1}/{retries})")
            async with session.get(url, timeout=10, allow_redirects=True, headers=mainheaders) as response:
                logging.info(f"Response status: {response.status} for URL: {url}")
                raw_bytes = await response.read()
                encoding = response.get_encoding() or "utf-8"
                html = raw_bytes.decode(encoding, errors="ignore")
                return html, response.status
        except Exception as e:
            if attempt < retries - 1:
                await asyncio.sleep(delay)
            else:
                return "", 500
    return "", 500

async def scrape_with_bs(session, url):
    html, status_code = await fetch_page(session, url)
    if html:
        cleaned = clean_html(html)
        return cleaned, status_code
    return "", status_code

def clean_html(html):
    if not html:
        return ""
    try:
        soup = BeautifulSoup(html, "html.parser")
        for s in soup(["script", "style", "noscript", "svg", "header", "footer"]):
            s.decompose()
        text = soup.get_text(separator=" ", strip=True)
        text = re.sub(r"\s+", " ", text)
        return text.strip()
    except Exception:
        return ""

def clean_date(d):
    """Normalize various date formats into YYYY-MM-DD."""
    if not d:
        return ""
    if isinstance(d, (datetime.date, datetime.datetime)):
        return d.strftime("%Y-%m-%d")
    s = str(d).strip()
    for fmt in ("%Y-%m-%d", "%d/%b/%Y", "%d/%b/%Y %H:%M:%S", "%Y/%m/%d", "%d-%m-%Y"):
        try:
            return datetime.datetime.strptime(s, fmt).strftime("%Y-%m-%d")
        except Exception:
            pass
    m = re.search(r"\d{4}-\d{2}-\d{2}", s)
    if m:
        return m.group(0)
    return s

def Mark_Error_Domains(Raw_Data):
    """Check if scraped content represents an error or failed domain."""
    if not Raw_Data:
        return True
    raw_str = safe_str(Raw_Data).strip()
    if not raw_str or raw_str == CHECK_EXACT:
        return True
    for cs in CHECK_STRINGS:
        if cs.lower() in raw_str.lower():
            return True
    return False


# NIMKeyManager is imported from common (fwd_engine.core.key_manager.NIMKeyManager)
# with automatic preflight validation, dynamic permanent sleep, and token rotation.
TokenRotator = NIMKeyManager

#********************************** Getting NVDIA Tokens ************************************

def Return_NIM_Config_Details(client=None):
    """Retrieve NIM model name and API tokens directly from environment settings, skipping sheet fetch."""
    global _RUN_CACHE
    if _RUN_CACHE.get("nim_config"):
        return _RUN_CACHE["nim_config"]

    tokens = [["", "", "", "", k] for k in NIM_HARDCODED_KEYS]
    result_map = {
        "NIM_Model_To_Pick": settings.Nvidia_Base_Model,
        "tokenArray": tokens
    }
    _RUN_CACHE["nim_config"] = result_map
    return result_map

#*************************************** Output Sanitization (from Runner.py) *************************************


_nim_use_unverified_ssl = False

# Exact Content SHA-256 Deduplication Cache for identical/parked pages
_NIM_CONTENT_HASH_CACHE: Dict[str, str] = {}
_NIM_CACHE_LOCK = threading.Lock()



async def Nvidia_API_ASYNC(
    promptMsg,
    token_rotator: NIMKeyManager = None,
    max_attempts: int = None,
    session: aiohttp.ClientSession = None,
    model: Optional[str] = None,
    is_classification: bool = False,
    max_tokens: Optional[int] = None,
    enable_thinking: Optional[bool] = None,
    temperature: Optional[float] = None,
    system_instruction: Optional[str] = None,
):
    global _nim_use_unverified_ssl
    if is_nim_drain_cutoff_window() or is_5am_ist_cutoff():
        logging.info("⏰ [23:30 IST Prediction Cutoff] Skipping outbound NVIDIA NIM API call.")
        return ""
    if token_rotator is None and 'NIM_KEY_MANAGER' in globals() and NIM_KEY_MANAGER is not None:
        token_rotator = NIM_KEY_MANAGER
    eff_model = (model or Nvidia_Base_Model or get_nvidia_sd_ld_model()).strip()
    eff_endpoint = (Nvidia_Endpoint or get_nvidia_endpoint()).strip()
    if not eff_model or not eff_endpoint:
        logging.error("NVIDIA model or NVIDIA_ENDPOINT missing in .env; aborting NIM request (fail-closed).")
        return ""
    if max_attempts is None:
        tt = getattr(token_rotator, "total_tokens", None)
        max_attempts = min(4, int(tt)) if isinstance(tt, (int, float)) and int(tt) > 0 else 4

    messages = []
    if system_instruction and str(system_instruction).strip():
        messages.append({"role": "system", "content": str(system_instruction)})
    messages.append({"role": "user", "content": str(promptMsg)})
    payload = {
        "model": eff_model,
        "messages": messages,
        "max_tokens": max_tokens if max_tokens is not None else 600,
        "temperature": temperature if temperature is not None else 0.0,
        "stream": False
    }
    if enable_thinking is not None:
        payload["chat_template_kwargs"] = {"thinking": bool(enable_thinking)}

    # Store the original user content for context-truncation retries
    original_user_content = str(promptMsg)

    ssl_ctx = False if _nim_use_unverified_ssl else get_nim_ssl_context()
    timeout = aiohttp.ClientTimeout(total=75.0, sock_connect=10.0, sock_read=65.0)

    attempt = 0
    while attempt < max_attempts and (token_rotator is None or token_rotator.keys):
        attempt += 1
        api_key = None

        try:
            # Get key with in-flight concurrency isolation and cooldown awareness
            if token_rotator:
                api_key, wait_time = await token_rotator.get_next_key_async()
                if wait_time > 0:
                    logging.info(f"NIM keys cooling down / in-flight. Throttling {wait_time:.1f}s (attempt {attempt})...")
                    await asyncio.sleep(min(wait_time, 15.0))
            else:
                api_key = NIM_HARDCODED_KEYS[0] if NIM_HARDCODED_KEYS else ""

            if not api_key or not str(api_key).strip():
                logging.warning(f"NIM API key unavailable/timed out on attempt {attempt}/{max_attempts}; skipping empty Bearer request.")
                await asyncio.sleep(min(2.0, 0.5 * attempt))
                continue

            headers = {
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
                "Accept": "application/json"
            }

            close_sess = False
            active_sess = session
            if active_sess is None:
                active_sess = aiohttp.ClientSession()
                close_sess = True
            try:
                async with active_sess.post(eff_endpoint, headers=headers, json=payload, timeout=timeout, ssl=ssl_ctx) as resp:

                    # 200 OK
                    if resp.status == 200:
                        data = await resp.json()
                        choices = data.get("choices", [])
                        if choices:
                            choice = choices[0]
                            finish_reason = choice.get("finish_reason", "stop")
                            msg = choice.get("message", {})
                            raw_content = str(msg.get("content") or "").strip()
                            reasoning = str(msg.get("reasoning_content") or "").strip()
                            if is_classification:
                                final_val = ""
                                if raw_content:
                                    final_val = extract_classification_number_or_terminal(raw_content) or raw_content
                                elif reasoning:
                                    final_val = extract_classification_number_or_terminal(reasoning)
                                    if not final_val:
                                        matches = re.findall(
                                            r'(?:output|classify|industry|feed|number|is|select|belongs to|category)\s*(?:as|is|to|:)?\s*["\']?(\d{1,3}|MARKED_IRRELEVANT|ESCALATED)["\']?',
                                            reasoning,
                                            re.IGNORECASE,
                                        )
                                        if matches:
                                            final_val = matches[-1]
                                        else:
                                            trail_m = re.findall(r'\b(\d{1,3}|MARKED_IRRELEVANT|ESCALATED)\b', reasoning[-200:])
                                            if trail_m:
                                                final_val = trail_m[-1]
                                if final_val:
                                    return final_val
                                cleaned = ""
                            else:
                                content = raw_content or reasoning
                                cleaned = sanitize_summary_output(content)
                            if cleaned and "below is the website extraction" not in cleaned.lower():
                                # Zero-Data-Loss Safety Gate: verify summary is complete and not truncated
                                is_truncated = (not is_classification) and (
                                    (finish_reason == "length") or (
                                        len(cleaned) > 20 and cleaned[-1] not in ('.', '!', '?', '"', "'", ')')
                                    )
                                )
                                if is_truncated and payload.get("max_tokens", 600) < 1000:
                                    logging.warning(
                                        f"NIM summary potentially truncated (finish_reason={finish_reason}, ending='{cleaned[-15:]}'). "
                                        f"Triggering safety fallback with max_tokens: 1000..."
                                    )
                                    payload["max_tokens"] = 1000
                                    attempt -= 1  # Safety upgrade does not burn a retry attempt
                                    await asyncio.sleep(0.2)
                                    continue
                                return cleaned
                        # Empty/refused response -> retry with same temperature (always 0.0)
                        logging.warning(f"Empty/incomplete NIM response (attempt {attempt}/{max_attempts}), key ...{api_key[-6:]}")
                        await asyncio.sleep(0.5)

                    # 202 Accepted (NVCF queued/in-progress)
                    elif resp.status == 202:
                        logging.info(f"NIM 202 Accepted on key ...{api_key[-6:]} (queued on NVCF). Waiting 2.0s...")
                        await asyncio.sleep(2.0)

                    # 401/403 Unauthorized / Forbidden
                    elif resp.status in (401, 403):
                        if token_rotator:
                            token_rotator.mark_invalid(api_key)
                        await asyncio.sleep(0.1)

                    # 429 Rate Limited
                    elif resp.status == 429:
                        retry_after = resp.headers.get("Retry-After")
                        cooldown = 2.5
                        if retry_after:
                            try:
                                cooldown = float(retry_after)
                            except ValueError:
                                cooldown = 2.5
                        if token_rotator:
                            token_rotator.mark_rate_limited(api_key, cooldown_seconds=cooldown)
                        logging.info(f"NIM 429 rate limit on key ...{api_key[-6:]} (cooldown: {cooldown}s). Rotating (attempt {attempt})...")
                        await asyncio.sleep(0.3)

                    # 400 Bad Request (context length overflow -> progressive halving down to 2000-char floor)
                    elif resp.status == 400:
                        resp_text = await resp.text()
                        cur_content = str(payload["messages"][-1].get("content") or "")
                        if len(cur_content) <= 2000:
                            logging.warning(f"NIM 400 Bad Request even at {len(cur_content)} chars: {resp_text[:120]}. Aborting retries.")
                            break
                        next_len = max(2000, min(45000, len(cur_content) // 2))
                        logging.warning(f"NIM 400 Bad Request: {resp_text[:120]}. Halving context {len(cur_content)} -> {next_len} chars and retrying...")
                        payload["messages"][-1]["content"] = cur_content[:next_len]
                        await asyncio.sleep(0.5)

                    # 404 Not Found (transient NVCF function routing / endpoint blip — cool down instead of permanent deactivation)
                    elif resp.status == 404:
                        resp_text = await resp.text()
                        logging.warning(f"NIM 404 on key ...{api_key[-6:]}: {resp_text[:120]}. Cooling down key for 15s...")
                        if token_rotator:
                            token_rotator.mark_rate_limited(api_key, cooldown_seconds=15.0)
                        await asyncio.sleep(0.1)

                    # 5xx Server Errors
                    elif resp.status in (500, 502, 503, 504):
                        backoff = min(15.0, 1.5 ** min(attempt, 4))
                        logging.warning(f"NIM server error {resp.status} on key ...{api_key[-6:]}. Backing off {backoff:.1f}s...")
                        await asyncio.sleep(backoff)

                    # Other status codes
                    else:
                        resp_text = await resp.text()
                        logging.warning(f"NIM API {resp.status} on key ...{api_key[-6:]}: {resp_text[:120]}. Retrying...")
                        await asyncio.sleep(1.0)

            except aiohttp.ClientConnectorCertificateError:
                if not _nim_use_unverified_ssl:
                    _nim_use_unverified_ssl = True
                    ssl_ctx = False
                    logging.warning("NIM SSL certificate verification failed. Auto-switching to unverified SSL mode.")
                    await asyncio.sleep(0.5)
                    continue
                backoff = min(10.0, 1.0 + attempt * 0.5)
                logging.warning(f"NIM SSL error (attempt {attempt}). Backing off {backoff:.1f}s...")
                await asyncio.sleep(backoff)

            except asyncio.TimeoutError:
                logging.warning(f"NIM API timeout on key ...{api_key[-6:]} (>65s, attempt {attempt}/{max_attempts}). Applying brief 2s pause...")
                if token_rotator and api_key:
                    token_rotator.mark_rate_limited(api_key, penalty_sec=2.0)
                await asyncio.sleep(min(1.0, 0.2 + attempt * 0.2))

            except Exception as e:
                err_str = str(e).lower()
                if "too many open files" in err_str or "errno 24" in err_str:
                    logging.warning("OS file descriptor limit reached in NIM worker. Pausing 1.5s for socket cleanup...")
                    await asyncio.sleep(1.5)

                backoff = min(10.0, 1.0 + attempt * 0.5)
                err_name = type(e).__name__
                err_msg = str(e).strip()
                err_desc = f"{err_name}: {err_msg}" if err_msg else err_name
                logging.warning(f"NIM network exception (attempt {attempt}): {err_desc}. Backing off {backoff:.1f}s...")
                await asyncio.sleep(backoff)
            finally:
                if close_sess and active_sess:
                    await active_sess.close()

        finally:
            if token_rotator and api_key:
                token_rotator.release_key(api_key)

    logging.error(f"All {max_attempts} attempts failed for Nvidia NIM API call.")
    return ""


#*************************************** Gemini API Caller *************************************

def Gemini_API(promptMsg, Gemini_Token=GEMINI_TOKEN):
    model_id = get_gemini_default_model()
    if not model_id:
        logging.error("GEMINI_DEFAULT_MODEL missing in .env; skipping Gemini_API call.")
        return ""
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_id}:generateContent?key={Gemini_Token}"

    formData = {
        "contents": [
            {
                "parts": [
                    {
                        "text": promptMsg
                    }
                ]
            }
        ],
        "generationConfig": {
            "temperature": 0
        }
    }

    headers = {
        "Content-Type": "application/json"
    }

    try:
        record_gemini_call("direct")
        response = requests.post(url, headers=headers, data=json.dumps(formData), timeout=60)
        response.raise_for_status()
        json_response = response.json()

        answer = json_response.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
        return answer

    except requests.exceptions.RequestException as e:
        print(f"Error calling Gemini API: {e}")
        return ""


async def Gemini_API_ASYNC_Live_And_Working(promptMsg, Gemini_Token=GEMINI_TOKEN):
    model_id = get_gemini_default_model()
    if not model_id:
        logging.error("GEMINI_DEFAULT_MODEL missing in .env; skipping Gemini_API_ASYNC_Live_And_Working call.")
        return ""
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_id}:generateContent?key={Gemini_Token}"

    formData = {
        "contents": [
            {
                "parts": [
                    {
                        "text": promptMsg
                    }
                ]
            }
        ],
        "generationConfig": {
            "temperature": 0
        }
    }

    headers = {
        "Content-Type": "application/json"
    }

    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=60)) as session:
            record_gemini_call("direct")
            async with session.post(url, headers=headers, json=formData, timeout=aiohttp.ClientTimeout(total=60)) as response:
                response.raise_for_status()
                json_response = await response.json()

                answer = json_response.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                return answer

    except aiohttp.ClientError as e:
        print(f"Error calling Gemini API: {e}")
        return ""

# async def Gemini_API_WAIT_AND_HOLD(promptMsg, Gemini_Token="YOUR_TOKEN", timeout_limit=60):
async def Gemini_API_ASYNC(promptMsg, Gemini_Token=GEMINI_TOKEN, timeout_limit=60, session: aiohttp.ClientSession = None, call_type: str = "direct"):
    model_id = get_gemini_default_model()
    if not model_id:
        logging.error("GEMINI_DEFAULT_MODEL missing in .env; skipping Gemini_API_ASYNC call.")
        return {"output": "", "input_Token": "", "thinking_Token": "", "cached_Token": "", "output_Token": "", "total_Token": "", "model": ""}
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_id}:generateContent?key={Gemini_Token}"

    formData = {
        "contents": [{"parts": [{"text": promptMsg}]}],
        "generationConfig": {"temperature": 0}
    }
    headers = {"Content-Type": "application/json"}

    # Define how long to wait for the API to complete
    timeout = aiohttp.ClientTimeout(total=timeout_limit)
    
    resultMap = {
        "output" : "",
        "input_Token" : "",
        "thinking_Token" : "",
        "cached_Token" : "",
        "output_Token" : "",
        "total_Token" : "",
        "model" : ""
    }

    if is_nim_drain_cutoff_window() or is_5am_ist_cutoff():
        logging.info("⏰ [23:30 IST Prediction Cutoff] Skipping outbound Gemini_API_ASYNC call.")
        return resultMap

    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession(timeout=timeout, connector=aiohttp.TCPConnector(ssl=get_nim_ssl_context()))
        close_sess = True
    try:
        for _g_attempt in range(1, 4):
            if is_nim_drain_cutoff_window() or is_5am_ist_cutoff():
                return resultMap
            try:
                record_gemini_call(call_type)
                async with active_sess.post(url, headers=headers, json=formData, timeout=timeout, ssl=False) as response:
                    if response.status == 200:
                        json_res = await response.json()
                        resultMap["output"] = json_res.get("candidates", [{}])[0].get("content", {}).get("parts", [{}])[0].get("text", "")
                        resultMap["input_Token"] = json_res.get("usageMetadata", {}).get("promptTokenCount", "")
                        resultMap["thinking_Token"] = json_res.get("usageMetadata", {}).get("thoughtsTokenCount", "")
                        resultMap["cached_Token"] = json_res.get("usageMetadata", {}).get("cachedContentTokenCount", "")
                        resultMap["output_Token"] = json_res.get("usageMetadata", {}).get("candidatesTokenCount", "")
                        resultMap["total_Token"] = json_res.get("usageMetadata", {}).get("totalTokenCount", "")
                        resultMap["model"] = json_res.get("modelVersion", "")
                        return resultMap
                    elif response.status in (429, 500, 502, 503, 504) and _g_attempt < 3:
                        err_txt = (await response.text())[:200]
                        backoff = min(8.0, 1.5 * (2 ** (_g_attempt - 1)))
                        logging.warning(f"Gemini_API_ASYNC HTTP {response.status} (attempt {_g_attempt}/3): {err_txt}; retrying in {backoff:.1f}s")
                        await asyncio.sleep(backoff)
                        continue
                    else:
                        logging.warning(f"Gemini_API_ASYNC HTTP {response.status}: {(await response.text())[:300]}")
                        return resultMap
            except asyncio.TimeoutError:
                logging.warning(f"Gemini_API_ASYNC timed out after {timeout_limit}s (attempt {_g_attempt}/3).")
                if _g_attempt < 3:
                    await asyncio.sleep(min(4.0, 1.0 * _g_attempt))
                    continue
                return resultMap
            except Exception as e:
                logging.warning(f"Gemini_API_ASYNC unexpected error (attempt {_g_attempt}/3): {e}")
                if _g_attempt < 3:
                    await asyncio.sleep(min(4.0, 1.0 * _g_attempt))
                    continue
                return resultMap
        return resultMap
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass
    

async def Gemini_API_WITH_CACHE(user_input_msg, Gemini_Token, cache_name, timeout_limit=60, session: aiohttp.ClientSession = None, max_retries: int = 3, call_type: str = "feed_pred"):
    model_id = get_gemini_default_model()
    if not model_id:
        logging.error("GEMINI_DEFAULT_MODEL missing in .env; skipping Gemini_API_WITH_CACHE call.")
        return {"output": "", "input_Token": "", "thinking_Token": "", "cached_Token": "", "output_Token": "", "total_Token": "", "model": ""}
    url = f"https://generativelanguage.googleapis.com/v1beta/models/{model_id}:generateContent?key={Gemini_Token}"

    formData = {
        "contents": [
            {
                "parts": [{"text": user_input_msg}],
                "role": "user"
            }
        ],
        "cachedContent": cache_name,
        "generationConfig": {"temperature": 0}
    }

    resultMap = {
        "output" : "",
        "input_Token" : "",
        "thinking_Token" : "",
        "cached_Token" : "",
        "output_Token" : "",
        "total_Token" : "",
        "model" : ""
    }

    headers = {"Content-Type": "application/json"}
    timeout = aiohttp.ClientTimeout(total=timeout_limit)

    if is_nim_drain_cutoff_window() or is_5am_ist_cutoff():
        logging.info("⏰ [23:30 IST Prediction Cutoff] Skipping outbound Gemini_API_WITH_CACHE call.")
        return resultMap
    
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession(timeout=timeout, connector=aiohttp.TCPConnector(ssl=get_nim_ssl_context()))
        close_sess = True
    try:
        for attempt in range(1, max_retries + 1):
            try:
                record_gemini_call(call_type)
                async with active_sess.post(url, headers=headers, json=formData, timeout=timeout, ssl=False) as response:
                    if response.status == 200:
                        json_res = await response.json()
                        candidates = json_res.get("candidates", [{}])
                        output_text = candidates[0].get("content", {}).get("parts", [{}])[0].get("text", "") if candidates else ""
                        if not output_text:
                            raise GeminiCacheError(f"Empty candidate text returned from Gemini Cache: {cache_name}")

                        resultMap["output"] = output_text
                        resultMap["input_Token"] = json_res.get("usageMetadata", {}).get("promptTokenCount", "")
                        resultMap["thinking_Token"] = json_res.get("usageMetadata", {}).get("thoughtsTokenCount", "")
                        resultMap["cached_Token"] = json_res.get("usageMetadata", {}).get("cachedContentTokenCount", "")
                        resultMap["output_Token"] = json_res.get("usageMetadata", {}).get("candidatesTokenCount", "")
                        resultMap["total_Token"] = json_res.get("usageMetadata", {}).get("totalTokenCount", "")
                        resultMap["model"] = json_res.get("modelVersion", "")
                        return resultMap
                    
                    elif response.status in (429, 500, 502, 503, 504):
                        err_text = await response.text()
                        if attempt < max_retries:
                            backoff = min(8.0, 1.5 * (2 ** (attempt - 1)))
                            logging.warning(f"⚠️ Gemini Cached Call HTTP {response.status} (attempt {attempt}/{max_retries}). Retrying in {backoff:.1f}s...")
                            await asyncio.sleep(backoff)
                            continue
                        raise GeminiCacheError(f"Gemini Cache transient error exhausted {max_retries} retries: HTTP {response.status} - {err_text[:200]}")
                    
                    else:
                        # 400, 403 (expired/permission), 404 (not found) -> terminal for this cache ID
                        err_text = await response.text()
                        raise GeminiCacheError(f"Gemini Cache Call Failed: HTTP {response.status} - {err_text[:200]}")
            except GeminiCacheError:
                raise
            except (aiohttp.ClientError, asyncio.TimeoutError) as net_err:
                if attempt < max_retries:
                    backoff = min(6.0, 1.0 * (2 ** (attempt - 1)))
                    logging.warning(f"⚠️ Gemini Cached Call network error ({net_err}). Retrying in {backoff:.1f}s (attempt {attempt}/{max_retries})...")
                    await asyncio.sleep(backoff)
                    continue
                raise GeminiCacheError(f"Gemini Cache network error after {max_retries} attempts: {net_err}")
            except Exception as ex:
                raise GeminiCacheError(f"Gemini Cache unexpected error: {ex}")
    finally:
        if close_sess and active_sess:
            await active_sess.close()


#*************************************** Gemini API - Caching (Sync Version) *************************************


#*************************************** Gemini API - Caching *************************************








#*************************** Replace Response with Replacable charecter Data **************************** */






# ********************************** Local Run Config Cache ******************************************************
_RUN_CACHE = {
    "basic_config": None,
    "funnel_prompts": None,
    "feed_mappings": None,
    "nim_config": None,
    "cache_id_IF_Prediction": None,
    "token_IF_Prediction": None,
    "date_IF_Prediction": None,
    "status_IF_Prediction": None,
    "exp_date_IF_Prediction": None,
    "timestamp": 0
}



def _load_centralised_prompts_from_sheet(sh, ws_titles: Optional[List[str]] = None) -> dict:
    """Parse centralised prompts from an already-opened Config/Consolidated spreadsheet."""
    result = {
        "summarization_prompt": "",
        "industry_prompt": "",
        "feed_prompts_by_industry": {},
        "industry_funnel_ids": {},
        "industry_display_names": {},
        "sd_ld_prompt": "",
        "feed_check_general_prompt": "",
        "feed_check_prompts_by_feed": {},
        "feed_check_general_tag": "",
        "feed_check_tags_by_feed": {},
        "feed_check_tags_by_feed_id": {},
    }
    titles = set(ws_titles) if ws_titles is not None else {w.title for w in sh.worksheets()}

    if "Discovery - Prompts" in titles:
        ws_disc = sh.worksheet("Discovery - Prompts")
        for r in ws_disc.get_all_values()[1:]:
            if len(r) < 4:
                continue
            step = str(r[1]).strip().lower()
            industry_raw = str(r[2]).strip()
            industry = industry_raw.lower()
            prompt = str(r[3]).strip()
            ind_funnel_id = str(r[4]).strip() if len(r) > 4 else ""
            if not prompt:
                continue
            if step == "summarization":
                result["summarization_prompt"] = prompt
            elif step == "industry prediction":
                result["industry_prompt"] = prompt
            elif step in ("sd/ld", "gemini prompt sd ld"):
                result["sd_ld_prompt"] = prompt
            elif step == "feed prediction" and industry:
                result["feed_prompts_by_industry"][industry] = prompt
                if ind_funnel_id:
                    result["industry_funnel_ids"][industry] = ind_funnel_id
                result["industry_display_names"][industry] = industry_raw

    if "SR - Prompts" in titles:
        for r in sh.worksheet("SR - Prompts").get_all_values()[1:]:
            if len(r) >= 3 and str(r[1]).strip().lower() == "gemini prompt sd ld":
                p = str(r[2]).strip()
                if p:
                    result["sd_ld_prompt"] = p

    if "Feed Check - Prompts" in titles:
        fc_rows = sh.worksheet("Feed Check - Prompts").get_all_values()
        if len(fc_rows) > 1 and len(fc_rows[1]) >= 4:
            result["feed_check_general_prompt"] = str(fc_rows[1][3]).strip()
            _gen_tag = str(fc_rows[1][8]).strip() if len(fc_rows[1]) > 8 else ""
            _gen_tag_st = str(fc_rows[1][9]).strip().lower() if len(fc_rows[1]) > 9 else ""
            if _gen_tag and _gen_tag_st == "created":
                result["feed_check_general_tag"] = _gen_tag
        for r in fc_rows[2:]:
            if len(r) < 4:
                continue
            feed_name = str(r[2]).strip().lower()
            prompt = str(r[3]).strip()
            feed_id = str(r[4]).strip() if len(r) > 4 else ""
            tag = str(r[8]).strip() if len(r) > 8 else ""
            tag_status = str(r[9]).strip().lower() if len(r) > 9 else ""
            if feed_name and prompt:
                result["feed_check_prompts_by_feed"][feed_name] = prompt
            if tag and tag_status == "created":
                if feed_name:
                    result["feed_check_tags_by_feed"][feed_name] = tag
                if feed_id:
                    result["feed_check_tags_by_feed_id"][feed_id] = tag

    return result






def load_centralised_prompts(gc, cfg_id: Optional[str] = None, force_refresh: bool = False) -> dict:
    """
    Loads prompts from the centralised prompts spreadsheet and caches them in _RUN_CACHE:
      - 'Discovery - Prompts': Summarization, Industry Prediction, Feed Prediction (by Industry)
      - 'SR - Prompts': Gemini Prompt SD LD & Feed Mappings
      - 'Feed Check - Prompts': Row 2 (AllFeeds general prompt), Rows 3+ (specific Feed Name -> Prompt)
    """
    cfg_id = (cfg_id or get_sheet_id("CONFIG_SHEET_ID")).strip()
    global _RUN_CACHE
    if not force_refresh and isinstance(_RUN_CACHE, dict):
        cached_cp = _RUN_CACHE.get("centralised_prompts")
        if isinstance(cached_cp, dict) and (
            cached_cp.get("summarization_prompt")
            or cached_cp.get("industry_prompt")
            or cached_cp.get("feed_prompts_by_industry")
        ):
            return cached_cp
    sh = open_sheet_with_fallback(gc, cfg_id) if Config_Sheet_ID else gc.open_by_key(cfg_id)
    result = _load_centralised_prompts_from_sheet(sh)
    if (
        isinstance(_RUN_CACHE, dict)
        and (result["summarization_prompt"] or result["industry_prompt"] or result["feed_prompts_by_industry"])
    ):
        _RUN_CACHE["centralised_prompts"] = result
    return result


def load_or_refresh_run_config(gc, force_refresh=False):
    """
    Download and cache all Config Sheet data locally once per IST day inside gitignored
    `runtime/config_cache/` (zero hardcoded prompts or taxonomy in git).
    """
    global _RUN_CACHE
    from fwd_engine.ai.prompt_store import ensure_daily_config_synced, get_config_cache_dir
    from fwd_engine.core.local_cache import get_now_ist

    today_ist_str = get_now_ist().strftime("%Y-%m-%d")
    if not force_refresh and _RUN_CACHE.get("basic_config") is not None and _RUN_CACHE.get("synced_date_ist") == today_ist_str:
        return _RUN_CACHE

    cache_dir = get_config_cache_dir()
    os.makedirs(cache_dir, exist_ok=True)
    run_cache_path = os.path.join(cache_dir, "run_cache.json")
    candidate_cache_files = [run_cache_path]

    # Detect stale on-disk run_cache.json missing Feed Check Col I/J tag maps so it refreshes once automatically
    _disk_rc_candidate = None
    _force_config_sync = force_refresh
    if not force_refresh and os.path.exists(run_cache_path):
        try:
            with open(run_cache_path, "r", encoding="utf-8") as f_rc_chk:
                _disk_rc_candidate = json.load(f_rc_chk)
            _cp_disk = _disk_rc_candidate.get("centralised_prompts") if isinstance(_disk_rc_candidate, dict) else None
            if (
                isinstance(_disk_rc_candidate, dict)
                and _disk_rc_candidate.get("synced_date_ist") == today_ist_str
                and _disk_rc_candidate.get("basic_config")
                and not (isinstance(_cp_disk, dict) and "feed_check_tags_by_feed" in _cp_disk)
            ):
                _force_config_sync = True
                _disk_rc_candidate = None
        except Exception:
            _disk_rc_candidate = None

    # Always keep daily prompts_cache.csv & taxonomy_cache.csv in sync (once/day unless forced)
    try:
        ensure_daily_config_synced(gc, sheet_id=Config_Sheet_ID, force=_force_config_sync)
    except Exception as _ps_err:
        logging.debug(f"Daily prompt/taxonomy cache pre-sync warning: {_ps_err}")

    # Fast path: reuse today's already-built local run_cache.json without redundant Sheets reads
    if not _force_config_sync and isinstance(_disk_rc_candidate, dict):
        if _disk_rc_candidate.get("synced_date_ist") == today_ist_str and _disk_rc_candidate.get("basic_config"):
            _disk_rc_candidate["nim_config"] = {
                "NIM_Model_To_Pick": settings.Nvidia_Base_Model if settings else Nvidia_Base_Model,
                "tokenArray": [["", "", "", "", k] for k in NIM_HARDCODED_KEYS],
            }
            _RUN_CACHE = _disk_rc_candidate
            logging.info(f"✅ Reusing today's daily config cache ({today_ist_str}) from {run_cache_path}.")
            return _RUN_CACHE

    if not Config_Sheet_ID:
        logging.warning("Config_Sheet_ID is empty. Checking local disk cache fallback...")
        for cf in candidate_cache_files:
            if os.path.exists(cf):
                try:
                    with open(cf, "r", encoding="utf-8") as f:
                        _RUN_CACHE = json.load(f)
                    return _RUN_CACHE
                except Exception:
                    pass
        return _RUN_CACHE

    logging.info(f"Fetching fresh daily Config Sheet data from {Config_Sheet_ID} ({today_ist_str})...")

    success = False
    for attempt in range(3):
        try:
            cfg_sheet = open_sheet_with_fallback(gc, Config_Sheet_ID)
            ws_titles = [w.title for w in cfg_sheet.worksheets()]

            replacable_charecter = "[Domain_Extraction]"
            replacable_charecter_Dom = "[Extract_Domain]"
            Basic_Prompt_Summery = ""
            Basic_Prompt_IF_Pred = ""
            cache_id_IF = ""
            token_IF = ""
            date_IF = ""
            status_IF = ""
            exp_date_IF = ""

            funnel_id_map = {}
            funnel_name_map = {}
            funnel_num_map = {}
            feed_cache_id_map = {}
            feed_api_token_map = {}
            feed_model_map = {}
            feed_gen_date_map = {}
            feed_status_map = {}

            cp = _load_centralised_prompts_from_sheet(cfg_sheet, ws_titles=ws_titles) if (
                "Discovery - Prompts" in ws_titles or "Feed Check - Prompts" in ws_titles
            ) else {}

            if "Base_Prompt_FunnelWise (CF>>IF>>Feed)" in ws_titles:
                ws_bp = cfg_sheet.worksheet("Base_Prompt_FunnelWise (CF>>IF>>Feed)")
                bp_rows = ws_bp.get_all_values()
                replacable_charecter = bp_rows[0][3] if len(bp_rows) > 0 and len(bp_rows[0]) > 3 else replacable_charecter
                Basic_Prompt_Summery = bp_rows[1][3] if len(bp_rows) > 1 and len(bp_rows[1]) > 3 else ""
                Basic_Prompt_IF_Pred = bp_rows[2][3] if len(bp_rows) > 2 and len(bp_rows[2]) > 3 else ""
                replacable_charecter_Dom = bp_rows[3][3] if len(bp_rows) > 3 and len(bp_rows[3]) > 3 else replacable_charecter_Dom

                cache_id_IF = bp_rows[2][5] if len(bp_rows) > 2 and len(bp_rows[2]) > 5 else ""
                token_IF = bp_rows[2][8] if len(bp_rows) > 2 and len(bp_rows[2]) > 8 else ""
                date_IF = bp_rows[2][11] if len(bp_rows) > 2 and len(bp_rows[2]) > 11 else ""
                status_IF = bp_rows[2][16] if len(bp_rows) > 2 and len(bp_rows[2]) > 16 else ""
                exp_date_IF = bp_rows[2][17] if len(bp_rows) > 2 and len(bp_rows[2]) > 17 else ""

                for row in bp_rows[7:]:
                    if len(row) < 3:
                        continue
                    f_name = str(row[0]).strip()
                    f_id = str(row[1]).strip()
                    status = str(row[2]).strip()
                    f_num = str(row[7]).strip() if len(row) > 7 else ""
                    if status.lower() == "live" and f_name:
                        for alias in _if_name_variants(f_name):
                            funnel_name_map.setdefault(alias, row)
                        if f_id:
                            funnel_id_map[f_id] = row
                        if f_num:
                            funnel_num_map[f_num] = row
                        if len(row) > 10:
                            feed_cache_id_map[f_name] = row[10]
                        if len(row) > 13:
                            feed_api_token_map[f_name] = row[13]
                        if len(row) > 15:
                            feed_model_map[f_name] = row[15]
                        if len(row) > 16:
                            feed_gen_date_map[f_name] = row[16]
                        if len(row) > 21:
                            feed_status_map[f_name] = row[21]

            if cp:
                Basic_Prompt_Summery = cp.get("summarization_prompt") or Basic_Prompt_Summery
                Basic_Prompt_IF_Pred = cp.get("industry_prompt") or Basic_Prompt_IF_Pred
                if not replacable_charecter or replacable_charecter == "[Domain_Extraction]":
                    if "YYYY" in (Basic_Prompt_IF_Pred or "") or "YYYY" in (Basic_Prompt_Summery or ""):
                        replacable_charecter = "YYYY"
                        replacable_charecter_Dom = "XXXX"
                cp_id_map, cp_name_map = _build_funnel_prompt_maps_from_centralised(cp)
                for k_n, stub_r in cp_name_map.items():
                    if k_n in funnel_name_map:
                        merged_r = list(funnel_name_map[k_n])
                        while len(merged_r) < 6:
                            merged_r.append("")
                        if len(stub_r) > 5 and stub_r[5]:
                            merged_r[5] = stub_r[5]
                        funnel_name_map[k_n] = merged_r
                    else:
                        funnel_name_map[k_n] = stub_r
                for k_id, stub_r in cp_id_map.items():
                    if k_id not in funnel_id_map:
                        funnel_id_map[k_id] = stub_r

            basic_config = {
                "Replacable_Charecter": replacable_charecter,
                "Replacable_Charecter_Domain": replacable_charecter_Dom,
                "Basic_Prompt_Summery": Basic_Prompt_Summery,
                "Basic_Prompt_IF_Predctn": Basic_Prompt_IF_Pred,
            }

            funnel_prompts = {
                "FunnelIdPromptMap": funnel_id_map,
                "FunnelNamePromptMap": funnel_name_map,
                "FunnelNumPromptMap": funnel_num_map,
                "Feed_cache_Id": feed_cache_id_map,
                "Feed_cache_Info_API_Token": feed_api_token_map,
                "Feed_cache_Info_Model": feed_model_map,
                "Feed_cache_Info_Gen_Date": feed_gen_date_map,
                "Feed_cache_Info_Final_Status": feed_status_map,
                "inputResult": [],
            }

            feed_num_map = {}
            feed_name_map_dict = {}
            if "Feed_Mapping_PF" in ws_titles:
                ws_feed = cfg_sheet.worksheet("Feed_Mapping_PF")
                feed_rows = ws_feed.get_all_values()
                for row in feed_rows[3:]:
                    if len(row) < 3:
                        continue
                    if_col = str(row[0]).strip()
                    sl_col = str(row[1]).strip()
                    feed_col = str(row[2]).strip()
                    number_key = f"{if_col}$${sl_col}"
                    name_key = f"{if_col}$${feed_col}"
                    feed_num_map[number_key] = row
                    feed_name_map_dict[name_key] = row
            if "SR - Prompts" in ws_titles and not feed_num_map:
                sr_rows = cfg_sheet.worksheet("SR - Prompts").get_all_values()
                feed_num_map, feed_name_map_dict = _parse_sr_prompts_rows(sr_rows)

            feed_mappings = {
                "FeedNumFunnelMap": feed_num_map,
                "FeedNameFunnelMap": feed_name_map_dict,
                "inputResult": [],
            }

            tokens = [["", "", "", "", k] for k in NIM_HARDCODED_KEYS]
            nim_config = {
                "NIM_Model_To_Pick": settings.Nvidia_Base_Model if settings else Nvidia_Base_Model,
                "tokenArray": tokens,
            }

            _RUN_CACHE = {
                "basic_config": basic_config,
                "funnel_prompts": funnel_prompts,
                "feed_mappings": feed_mappings,
                "nim_config": nim_config,
                "cache_id_IF_Prediction": cache_id_IF,
                "token_IF_Prediction": token_IF,
                "date_IF_Prediction": date_IF,
                "status_IF_Prediction": status_IF,
                "exp_date_IF_Prediction": exp_date_IF,
                "centralised_prompts": cp if cp else _RUN_CACHE.get("centralised_prompts"),
                "synced_date_ist": today_ist_str,
                "timestamp": time.time(),
            }

            sanitized_disk_cache = {
                "basic_config": basic_config,
                "funnel_prompts": {
                    "FunnelIdPromptMap": funnel_id_map,
                    "FunnelNamePromptMap": funnel_name_map,
                    "FunnelNumPromptMap": funnel_num_map,
                    "Feed_cache_Id": feed_cache_id_map,
                    "Feed_cache_Info_API_Token": {k: "" for k in feed_api_token_map},
                    "Feed_cache_Info_Model": feed_model_map,
                    "Feed_cache_Info_Gen_Date": feed_gen_date_map,
                    "Feed_cache_Info_Final_Status": feed_status_map,
                    "inputResult": [],
                },
                "feed_mappings": feed_mappings,
                "nim_config": {
                    "NIM_Model_To_Pick": settings.Nvidia_Base_Model if settings else Nvidia_Base_Model,
                    "tokenArray": [],
                },
                "cache_id_IF_Prediction": cache_id_IF,
                "token_IF_Prediction": "",
                "date_IF_Prediction": date_IF,
                "status_IF_Prediction": status_IF,
                "exp_date_IF_Prediction": exp_date_IF,
                "centralised_prompts": cp if cp else _RUN_CACHE.get("centralised_prompts"),
                "synced_date_ist": today_ist_str,
                "timestamp": time.time(),
            }

            try:
                import tempfile as _tf
                fd_rc, tmp_rc = _tf.mkstemp(dir=cache_dir, prefix=".run_cache.", suffix=".tmp")
                with os.fdopen(fd_rc, "w", encoding="utf-8") as f_rc:
                    json.dump(sanitized_disk_cache, f_rc)
                os.replace(tmp_rc, run_cache_path)
            except Exception:
                pass

            logging.info("✅ Local run config cache initialized successfully.")
            success = True
            return _RUN_CACHE
        except Exception as e:
            logging.warning(f"Attempt {attempt+1}/3 to load Config Sheet from {Config_Sheet_ID} failed: {e}")
            if attempt < 2:
                time.sleep(3 * (attempt + 1))

    if not success:
        logging.warning("Failed to refresh Config Sheet from Google Sheets API. Checking fallback disk cache...")
        for cf in candidate_cache_files:
            if os.path.exists(cf):
                try:
                    with open(cf, "r") as f:
                        _RUN_CACHE = json.load(f)
                    logging.info(f"✅ Loaded run config from fallback local disk cache: {cf}")
                    return _RUN_CACHE
                except Exception as ce:
                    logging.error(f"Error reading local run cache from {cf}: {ce}")

    return _RUN_CACHE


def Return_Basic_Config_Info(gc):
    global _RUN_CACHE
    if _RUN_CACHE.get("basic_config"):
        return _RUN_CACHE["basic_config"]

    if gc is None:
        gc = get_gspread_client()

    replacable_charecter = "[Domain_Extraction]"
    replacable_charecter_Dom = "[Extract_Domain]"
    Basic_Prompt_Summery = ""
    Basic_Prompt_IF_Pred = ""

    try:
        if Config_Sheet_ID:
            sheet = open_sheet_with_fallback(gc, Config_Sheet_ID)
            ws_titles = [w.title for w in sheet.worksheets()]
            if "Discovery - Prompts" in ws_titles:
                cp = load_centralised_prompts(gc, Config_Sheet_ID)
                replacable_charecter = "YYYY"
                replacable_charecter_Dom = "XXXX"
                Basic_Prompt_Summery = cp.get("summarization_prompt", "") or cp.get("sd_ld_prompt", "")
                Basic_Prompt_IF_Pred = cp.get("industry_prompt", "")
            elif "Base_Prompt_FunnelWise (CF>>IF>>Feed)" in ws_titles:
                worksheet = sheet.worksheet("Base_Prompt_FunnelWise (CF>>IF>>Feed)")
                replacable_charecter = worksheet.acell("D1").value or replacable_charecter
                replacable_charecter_Dom = worksheet.acell("D4").value or replacable_charecter_Dom
                Basic_Prompt_Summery = worksheet.acell("D2").value or Basic_Prompt_Summery
                Basic_Prompt_IF_Pred = worksheet.acell("D3").value or Basic_Prompt_IF_Pred
    except Exception as e:
        logging.warning(f"Failed to fetch config from Config_Sheet_ID ({Config_Sheet_ID}): {e}")

    resultMap = {
        "Replacable_Charecter": replacable_charecter,
        "Replacable_Charecter_Domain": replacable_charecter_Dom,
        "Basic_Prompt_Summery": Basic_Prompt_Summery,
        "Basic_Prompt_IF_Predctn": Basic_Prompt_IF_Pred,
    }
    _RUN_CACHE["basic_config"] = resultMap
    return resultMap


def Return_Base_Prompt_FunnelWise(client, funnel_id="", funnel_name=""):
    global _RUN_CACHE
    cached = _RUN_CACHE.get("funnel_prompts")
    if isinstance(cached, dict) and (cached.get("FunnelIdPromptMap") or cached.get("FunnelNamePromptMap")):
        res = dict(cached)
        res["inputResult"] = []
        if funnel_id and funnel_id in res["FunnelIdPromptMap"]:
            res["inputResult"] = res["FunnelIdPromptMap"][funnel_id]
        if funnel_name and funnel_name in res["FunnelNamePromptMap"]:
            res["inputResult"] = res["FunnelNamePromptMap"][funnel_name]
        return res

    gc = client
    result_map = {
        "FunnelIdPromptMap": {},
        "FunnelNamePromptMap": {},
        "FunnelNumPromptMap": {},
        "inputResult": [],
        "Feed_cache_Id": {},
        "Validation_cache_Id": {},
        "Feed_cache_Info_API_Token": {},
        "Feed_cache_Info_Model": {},
        "Feed_cache_Info_Gen_Date": {},
        "Feed_cache_Info_Final_Status": {},
    }

    try:
        if Config_Sheet_ID:
            sheet = open_sheet_with_fallback(gc, Config_Sheet_ID)
            ws_titles = [w.title for w in sheet.worksheets()]
            if "Base_Prompt_FunnelWise (CF>>IF>>Feed)" in ws_titles:
                worksheet = sheet.worksheet("Base_Prompt_FunnelWise (CF>>IF>>Feed)")
                last_row = len(worksheet.get_all_values())
                if last_row > 7:
                    base_prompt_database = worksheet.get(f"A8:{gspread.utils.rowcol_to_a1(last_row, worksheet.col_count)}")
                    for row in base_prompt_database:
                        if len(row) < 3:
                            continue
                        funnelName = str(row[0]).strip()
                        funnelId = str(row[1]).strip()
                        funnelNumCol = str(row[7]).strip() if len(row) > 7 else ""
                        if str(row[2]).strip().lower() == "live" and funnelName:
                            for alias in _if_name_variants(funnelName):
                                result_map["FunnelNamePromptMap"].setdefault(alias, row)
                            if funnelName not in result_map["Feed_cache_Id"]:
                                result_map["Feed_cache_Id"][funnelName] = row[10] if len(row) > 10 else ""
                                result_map["Feed_cache_Info_API_Token"][funnelName] = row[13] if len(row) > 13 else ""
                                result_map["Feed_cache_Info_Model"][funnelName] = row[15] if len(row) > 15 else ""
                                result_map["Feed_cache_Info_Gen_Date"][funnelName] = row[16] if len(row) > 16 else ""
                                result_map["Feed_cache_Info_Final_Status"][funnelName] = row[21] if len(row) > 21 else ""
                        if funnelId and funnelId not in result_map["FunnelIdPromptMap"]:
                            result_map["FunnelIdPromptMap"][funnelId] = row
                        if funnelNumCol and funnelNumCol not in result_map["FunnelNumPromptMap"]:
                            result_map["FunnelNumPromptMap"][funnelNumCol] = row
    except Exception as e:
        logging.warning(f"Failed to fetch funnel prompts from Config_Sheet_ID ({Config_Sheet_ID}): {e}")

    try:
        cp = load_centralised_prompts(
            gc,
            Config_Sheet_ID or get_sheet_id("CONFIG_SHEET_ID"),
        )
        cp_id_map, cp_name_map = _build_funnel_prompt_maps_from_centralised(cp)
        for k_n, stub_r in cp_name_map.items():
            if k_n in result_map["FunnelNamePromptMap"]:
                merged = list(result_map["FunnelNamePromptMap"][k_n])
                while len(merged) < 6:
                    merged.append("")
                if len(stub_r) > 5 and stub_r[5]:
                    merged[5] = stub_r[5]
                result_map["FunnelNamePromptMap"][k_n] = merged
            else:
                result_map["FunnelNamePromptMap"][k_n] = stub_r
        for k_id, stub_r in cp_id_map.items():
            result_map["FunnelIdPromptMap"].setdefault(k_id, stub_r)
    except Exception as ce:
        logging.warning(f"Consolidated prompt overlay skipped: {ce}")

    if result_map["FunnelNamePromptMap"] or result_map["FunnelIdPromptMap"]:
        _RUN_CACHE["funnel_prompts"] = result_map
    if funnel_id and funnel_id in result_map["FunnelIdPromptMap"]:
        result_map["inputResult"] = result_map["FunnelIdPromptMap"][funnel_id]
    elif funnel_name and funnel_name in result_map["FunnelNamePromptMap"]:
        result_map["inputResult"] = result_map["FunnelNamePromptMap"][funnel_name]
    return result_map


def Return_Funnel_FeedWise(Client, feed_num="", feed_name=""):
    global _RUN_CACHE
    if _RUN_CACHE.get("feed_mappings") and (_RUN_CACHE["feed_mappings"].get("FeedNumFunnelMap") or _RUN_CACHE["feed_mappings"].get("FeedNameFunnelMap")):
        cached = _RUN_CACHE["feed_mappings"]
        res = dict(cached)
        res["inputResult"] = []
        if feed_num and feed_num in res["FeedNumFunnelMap"]:
            res["inputResult"] = res["FeedNumFunnelMap"][feed_num]
        if feed_name and feed_name in res["FeedNameFunnelMap"]:
            res["inputResult"] = res["FeedNameFunnelMap"][feed_name]
        return res

    gc = Client
    result_map = {
        "FeedNumFunnelMap": {},
        "FeedNameFunnelMap": {},
        "inputResult": [],
    }
    try:
        if not Config_Sheet_ID:
            return result_map
        sheet = open_sheet_with_fallback(gc, Config_Sheet_ID)
        ws_titles = [w.title for w in sheet.worksheets()]
        feed_num_funnel_map = {}
        feed_name_funnel_map = {}
        if "Feed_Mapping_PF" in ws_titles:
            worksheet = sheet.worksheet("Feed_Mapping_PF")
            last_row = len(worksheet.get_all_values())
            if last_row > 3:
                feed_wise_database = worksheet.get(
                    f"A4:{gspread.utils.rowcol_to_a1(last_row, worksheet.col_count)}"
                )
                for row in feed_wise_database:
                    if len(row) < 3:
                        continue
                    if_col = str(row[0]).strip()
                    sl_col = str(row[1]).strip()
                    feed_col = str(row[2]).strip()
                    feed_name_funnel_map.setdefault(f"{if_col}$${feed_col}", row)
                    feed_num_funnel_map.setdefault(f"{if_col}$${sl_col}", row)
        if not feed_num_funnel_map and "SR - Prompts" in ws_titles:
            sr_rows = sheet.worksheet("SR - Prompts").get_all_values()
            feed_num_funnel_map, feed_name_funnel_map = _parse_sr_prompts_rows(sr_rows)

        result_map["FeedNumFunnelMap"] = feed_num_funnel_map
        result_map["FeedNameFunnelMap"] = feed_name_funnel_map
        if feed_num_funnel_map or feed_name_funnel_map:
            _RUN_CACHE["feed_mappings"] = result_map
        if feed_num and feed_num in feed_num_funnel_map:
            result_map["inputResult"] = feed_num_funnel_map[feed_num]
        if feed_name and feed_name in feed_name_funnel_map:
            result_map["inputResult"] = feed_name_funnel_map[feed_name]
    except Exception as e:
        logging.warning(f"Failed to fetch feed mappings from Config_Sheet_ID ({Config_Sheet_ID}): {e}")
    return result_map


#********************************** Getting Config Sheet Data ************************************

def Utility_AI_Summery_Extraction(
    gc,
    Raw_Data,
    BasePromptForSummery,
    Gemini_Token=GEMINI_TOKEN
):

    # Getting configuration info
    config = Return_Basic_Config_Info(gc)
    Replacable_Char = config["Replacable_Charecter"]

    Summery_Extraction_Result = {
        "Summery_Result": "",
        "Base_Prompt": "",
        "Revised_Input": ""
    }

    try:
        # Replace Replacable Character
        inputData_Summery = Utility_Replace_Response(
            Raw_Data,
            BasePromptForSummery,
            Replacable_Char
        )

        Summery_Extraction_Result["Revised_Input"] = inputData_Summery
        Summery_Extraction_Result["Base_Prompt"] = BasePromptForSummery

        try:
            outputData_Summery = Gemini_API(inputData_Summery, Gemini_Token)
        except Exception as e:
            outputData_Summery = ""
            print("Inner Gemini API call failed:", e)

        if outputData_Summery:
            Summery_Extraction_Result["Summery_Result"] = outputData_Summery

        # Logging for debugging
        print("Config Summery - Revised Input -", inputData_Summery)
        print("Config Summery - Base Prompt -", BasePromptForSummery)
        print("Config Summery - Output -", outputData_Summery)

    except Exception as error:
        print("Issue is coming with this Summery result :-", error)

    return Summery_Extraction_Result


#**********************************  Config - Gemin IF prediction ************************************


def Utility_AI_IF_Prediction(gc, Domain_Summery, Replacable_Charecter=None, Base_Prompt_IF=None, Gemini_Token=GEMINI_TOKEN):

    # Get configuration if not passed explicitly
    if Replacable_Charecter is None or Base_Prompt_IF is None or Replacable_Charecter == "" or Base_Prompt_IF == "" :
        config = Return_Basic_Config_Info(gc)
        if Replacable_Charecter is None or Replacable_Charecter == "" :
            Replacable_Charecter = config['Replacable_Charecter']
        if Base_Prompt_IF is None or Base_Prompt_IF == "":
            Base_Prompt_IF = config['Basic_Prompt_IF_Predctn']

    sh = open_sheet_with_fallback(gc, CF_SHEET_ID)
    funnelDetails = sh.worksheet("Funnel_Details")
    funnelData = funnelDetails.get_all_values()[1:]  # Skip header row

    funnelNameMap = {"name": [], "id": []}
    funnelIdMap = {"name": [], "id": []}
    funnelNumMap = {"name": [], "id": []}

    for row in funnelData:
        name, fid, *_rest, num = row[0], row[1], *row[2:], row[8] if len(row) > 8 else ""

        if name not in funnelNameMap:
            funnelNameMap[name] = row
            funnelNameMap["name"].append(name)
            funnelNameMap["id"].append(fid)
        if fid not in funnelIdMap:
            funnelIdMap[fid] = row
            funnelIdMap["name"].append(name)
            funnelIdMap["id"].append(fid)
        if num not in funnelNumMap:
            funnelNumMap[num] = row
            funnelNumMap["name"].append(name)
            funnelNumMap["id"].append(fid)

    inputData_For_IF = Utility_Replace_Response(Domain_Summery, Base_Prompt_IF, Replacable_Charecter)

    try:
        outputData_IF = Gemini_API(inputData_For_IF, Gemini_Token)
        if not outputData_IF:
            return
    except Exception as e:
        logging.error(f"Issue is coming with this IF Prediction result: {e}")
        return

    outputData_IF = outputData_IF.strip()

    outputData_IF_Name = ""
    outputData_IF_ID = ""

    if outputData_IF in funnelNumMap:
        outputData_IF_Name = funnelNumMap[outputData_IF][0]
        outputData_IF_ID = funnelNumMap[outputData_IF][1]
    elif outputData_IF in funnelNameMap:
        outputData_IF_Name = funnelNameMap[outputData_IF][0]
        outputData_IF_ID = funnelNameMap[outputData_IF][1]
    elif outputData_IF in funnelIdMap:
        outputData_IF_Name = funnelIdMap[outputData_IF][0]
        outputData_IF_ID = funnelIdMap[outputData_IF][1]

    IF_Prediction_Result = {
        "IF_Result": outputData_IF,
        "Revised_Input": inputData_For_IF,
        "Base_Prompt": Base_Prompt_IF,
        "FinalIFName": outputData_IF_Name,
        "FinalIFID": outputData_IF_ID
    }

    # logging.info("Config IF Prediction - Input Data For IF - %s", inputData_For_IF)
    # logging.info("Config IF Prediction - Base Prompt For IF - %s", Base_Prompt_IF)
    # logging.info("Config IF Prediction - Output Result - %s", outputData_IF)
    # logging.info("Config IF Prediction - Funnel Name - %s", outputData_IF_Name)
    # logging.info("Config IF Prediction - Funnel ID - %s", outputData_IF_ID)

    return IF_Prediction_Result

#**********************************  Config - Gemin IF Validation ************************************


def Utility_AI_IF_Validtn_Prediction(
    gc,
    Domain_Summery,
    Replacable_Char=None,
    IF_Name_Output_Result="",
    IF_ID_Output_Result="",
    Gemini_Token=GEMINI_TOKEN
):
    # Default result object
    IF_Validtn_Prediction_Result = {
        "Validation_Result": "",
        "Base_Prompt_Validation": "",
        "Revised_Input_Validation": ""
    }

    # Configs
    basic_config = Return_Basic_Config_Info(gc)
    if Replacable_Char is None or Replacable_Char == "" :
        Replacable_Char = basic_config["Replacable_Charecter"]

    # Funnel Prompt Mappings
    ConfigFunnelPrompt = Return_Base_Prompt_FunnelWise(gc,IF_ID_Output_Result,IF_Name_Output_Result)
    ConfigFunnelIDPrompt = ConfigFunnelPrompt["FunnelIdPromptMap"]
    ConfigFunnelNamePrompt = ConfigFunnelPrompt["FunnelNamePromptMap"]

    basePromptFor_IF_Validation = ""
    inputData_For_IF_Validation = ""

    # print("IF_Name_Output_Result : ",IF_Name_Output_Result)

    # Decide prompt
    if IF_Name_Output_Result and IF_Name_Output_Result in ConfigFunnelNamePrompt:
        basePromptFor_IF_Validation = ConfigFunnelNamePrompt[IF_Name_Output_Result][4]
    elif IF_ID_Output_Result and IF_ID_Output_Result in ConfigFunnelIDPrompt:
        basePromptFor_IF_Validation = ConfigFunnelIDPrompt[IF_ID_Output_Result][4]

    # print("Base Prompt Validation : ",basePromptFor_IF_Validation)

    if basePromptFor_IF_Validation:
        IF_Validtn_Prediction_Result["Base_Prompt_Validation"] = basePromptFor_IF_Validation

        inputSumry_For_IF_Validation = Domain_Summery
        inputData_For_IF_Validation = Utility_Replace_Response(
            inputSumry_For_IF_Validation,
            basePromptFor_IF_Validation,
            Replacable_Char
        )
        IF_Validtn_Prediction_Result["Revised_Input_Validation"] = inputData_For_IF_Validation

        try:
            outputData_IF_Validation = Gemini_API(inputData_For_IF_Validation, Gemini_Token)
        except Exception as e:
            print("Issue is coming with this IF Prediction result :-", e)
            outputData_IF_Validation = ""

        IF_Validtn_Prediction_Result["Validation_Result"] = outputData_IF_Validation

    # Logging
    print("Config IF Validation - Base Prompt -", basePromptFor_IF_Validation)
    print("Config IF Validation - Input Data -", inputData_For_IF_Validation)
    print("Config IF Validation - Output -", IF_Validtn_Prediction_Result["Validation_Result"])

    return IF_Validtn_Prediction_Result


#**********************************  Config - Gemin Feed Prediction ************************************

def Utility_AI_Feed_Prediction(
    gc,
    Domain_Summery,
    Replacable_Char=None,
    IF_Name_Output_Result="",
    IF_ID_Output_Result="",
    Gemini_Token=GEMINI_TOKEN
):
    # Result template
    Feed_Prediction_Result = {
        "Feed_Result": "",
        "Revised_Input": "",
        "Base_Prompt": "",
        "FinalFeedName": "",
        "FinalFeedID": "",
        "FinalPubFunnelName": "",
        "FinalPubFunnelId": ""
    }

    # Configs
    basic_config = Return_Basic_Config_Info(gc)
    if Replacable_Char is None:
        Replacable_Char = basic_config["Replacable_Charecter"]

    ConfigFunnelPrompt = Return_Base_Prompt_FunnelWise(gc,IF_ID_Output_Result,IF_Name_Output_Result)
    ConfigFunnelIDPrompt = ConfigFunnelPrompt["FunnelIdPromptMap"]
    ConfigFunnelNamePrompt = ConfigFunnelPrompt["FunnelNamePromptMap"]

    ConfigFeedWiseFunnel = Return_Funnel_FeedWise(gc)
    ConfigFeedNumFunnelMap = ConfigFeedWiseFunnel["FeedNumFunnelMap"]
    ConfigFeedNameFunnelMap = ConfigFeedWiseFunnel["FeedNameFunnelMap"]

    # Determine base prompt
    basePromptFor_Feed = ""
    if IF_Name_Output_Result and IF_Name_Output_Result in ConfigFunnelNamePrompt:
        basePromptFor_Feed = ConfigFunnelNamePrompt[IF_Name_Output_Result][5]
    elif IF_ID_Output_Result and IF_ID_Output_Result in ConfigFunnelIDPrompt:
        basePromptFor_Feed = ConfigFunnelIDPrompt[IF_ID_Output_Result][5]

    # Prepare input and call Gemini
    inputSumry_For_Feed = Domain_Summery
    inputData_For_Feed = Utility_Replace_Response(inputSumry_For_Feed, basePromptFor_Feed, Replacable_Char)
    
    Feed_Prediction_Result["Revised_Input"] = inputData_For_Feed
    Feed_Prediction_Result["Base_Prompt"] = basePromptFor_Feed

    outputData_Feed = ""

    if basePromptFor_Feed:
        try:
            outputData_Feed = Gemini_API(inputData_For_Feed, Gemini_Token)

            if outputData_Feed :
                outputData_Feed = outputData_Feed.strip()
                Feed_Prediction_Result["Feed_Result"] = outputData_Feed 
        except Exception as e:
            print("Issue is coming with this IF Prediction result:", e)

    # Publish Funnel Info Mapping
    FinalFeedName = ""
    FinalFeedId = ""
    FinalPubFunnelName = ""
    FinalPubFunnelId = ""

    if outputData_Feed:
        outputData_Feed = outputData_Feed.strip()
        keyFeed = f"{IF_Name_Output_Result}$${outputData_Feed}"

        print("Key For Feed:", keyFeed)

        feed_data = ConfigFeedNameFunnelMap.get(keyFeed) or ConfigFeedNumFunnelMap.get(keyFeed)
        if feed_data:
            FinalFeedName = feed_data[2]
            FinalFeedId = feed_data[3]
            FinalPubFunnelName = feed_data[5]
            FinalPubFunnelId = feed_data[6]

        Feed_Prediction_Result.update({
            "FinalFeedName": FinalFeedName,
            "FinalFeedID": FinalFeedId,
            "FinalPubFunnelName": FinalPubFunnelName,
            "FinalPubFunnelId": FinalPubFunnelId
        })

    # Logging
    print("Config Feed Prediction - Revised Input:", inputData_For_Feed)
    print("Config Feed Prediction - Base Prompt:", basePromptFor_Feed)
    print("Config Feed Prediction - Output of Feed:", outputData_Feed)
    print("Config Feed Prediction - Feed Name:", FinalFeedName)
    print("Config Feed Prediction - Feed ID:", FinalFeedId)
    print("Config Feed Prediction - Publish Funnel Name:", FinalPubFunnelName)
    print("Config Feed Prediction - Publish Funnel ID:", FinalPubFunnelId)

    return Feed_Prediction_Result

#********************************** Domain Hashtag Addition **********************************************




    

#**************************** Tag Addition ***********************************

# @timeout(20)











#**************************** Tag Remove ***********************************




#*****************************************************************************
#************************** Movement - Domain Moving ***************************
#*****************************************************************************


# ******************************* Funnel Movement - Caller  **********************************






# ********************* Funnel Movement - Status Change call ****************************



# ************************* Funnel Movement - MOVED_OUT *************************




# ******************************* Funnel Movement - SNOOZED **********************************




# *********************** Funnel Movement - ESCALATED *************************



# ****************** Funnel Movement - MARKED_FOR_LATER *******************



# *********************** Funnel Movement - MARKED_IRRELEVANT *****************




# *******************************  Funnel Movement - Assign  **********************************







# ********************************** Data Pull - Config Sheet *******************************************************************

token = Tracxn_API_Token
comment = ""
sheet_data = []
funnel_data = []
basic_config = {"Replacable_Charecter": "[Domain_Extraction]", "Replacable_Charecter_Domain": "[Extract_Domain]", "Basic_Prompt_Summery": "", "Basic_Prompt_IF_Predctn": ""}
replacable_char = "[Domain_Extraction]"
replacable_char_Domain = "[Extract_Domain]"
summery_base_prompt = ""
if_pred_base_prompt = ""
if_pred_base_prompt_cache = ""
from fwd_engine.ai.industry_funnel_map import (
    build_default_funnel_maps,
    extract_classification_number_or_terminal,
    resolve_industry_funnel,
    resolve_industry_funnel_from_config,
)




def _resolve_if_output_dynamically(
    raw_output: str,
    config_funnel_prompt=None,
    config_funnel_name_prompt=None,
    config_funnel_id_prompt=None,
    if_prompt_text: str = "",
):
    """
    Resolves Gemini IF output using live Config Sheet maps as the single source of truth.
    Only falls back to static defaults when no Config Sheet funnel maps are loaded at all.
    """
    merged_cfg = dict(config_funnel_prompt) if isinstance(config_funnel_prompt, dict) else {}
    if config_funnel_name_prompt and not merged_cfg.get("FunnelNamePromptMap"):
        merged_cfg["FunnelNamePromptMap"] = config_funnel_name_prompt
    if config_funnel_id_prompt and not merged_cfg.get("FunnelIdPromptMap"):
        merged_cfg["FunnelIdPromptMap"] = config_funnel_id_prompt

    has_live_cfg = bool(
        merged_cfg.get("FunnelNamePromptMap")
        or merged_cfg.get("FunnelIdPromptMap")
        or merged_cfg.get("FunnelNumPromptMap")
    )
    if has_live_cfg:
        return resolve_industry_funnel_from_config(
            raw_output,
            config_funnel_prompt=merged_cfg,
            if_pred_prompt=if_prompt_text or globals().get("if_pred_base_prompt", ""),
        )

    res_name, res_id = resolve_industry_funnel(raw_output)
    if res_name and res_id:
        return res_name, res_id
    if raw_output in funnel_num_map:
        return funnel_num_map[raw_output][0], funnel_num_map[raw_output][1]
    if raw_output in funnel_name_map:
        return funnel_name_map[raw_output][0], funnel_name_map[raw_output][1]
    if raw_output in funnel_id_map:
        return funnel_id_map[raw_output][0], funnel_id_map[raw_output][1]
    return "", ""






funnel_name_map, funnel_id_map, funnel_num_map = build_default_funnel_maps()
config_funnel_prompt = {"FunnelIdPromptMap": {}, "FunnelNamePromptMap": {}, "Feed_cache_Id": {}, "Feed_cache_Info_API_Token": {}, "Feed_cache_Info_Model": {}, "Feed_cache_Info_Gen_Date": {}, "Feed_cache_Info_Final_Status": {}}
config_funnel_id_prompt = {}
config_funnel_name_prompt = {}
config_funnel_name_Feed_Cached_prompt = {}
config_funnel_name_Feed_Cached_API_Token = {}
config_funnel_name_Feed_Cached_Model = {}
config_funnel_name_Feed_Cached_Gen_Date = {}
config_funnel_name_Feed_Cached_Final_Status = {}
config_funnel_name_Validation_Cached_prompt = {}
config_feed_wise_funnel = {"FeedNumFunnelMap": {}, "FeedNameFunnelMap": {}}
config_feed_num_funnel_map = {}
config_feed_name_funnel_map = {}
comment = COMMENT

def init_pipeline_config(gc=None):
    """Lazily loads Config Sheet prompts and funnel maps (never executed at module import time)."""
    global client, token, replacable_char, replacable_char_Domain
    global summery_base_prompt, if_pred_base_prompt, if_pred_base_prompt_cache
    global config_funnel_prompt, config_funnel_id_prompt, config_funnel_name_prompt
    global config_funnel_name_Feed_Cached_prompt, config_funnel_name_Feed_Cached_API_Token
    global config_funnel_name_Feed_Cached_Model, config_funnel_name_Feed_Cached_Gen_Date
    global config_funnel_name_Feed_Cached_Final_Status, config_funnel_name_Validation_Cached_prompt
    global config_feed_wise_funnel, config_feed_num_funnel_map, config_feed_name_funnel_map

    try:
        active_client = gc if gc is not None else get_gspread_client_General()
        client = active_client
        token = Tracxn_API_Token
        if Config_Sheet_ID and active_client is not None:
            load_or_refresh_run_config(active_client)
            basic_config = Return_Basic_Config_Info(active_client) or {}
            replacable_char = basic_config.get("Replacable_Charecter", replacable_char or "YYYY")
            replacable_char_Domain = basic_config.get("Replacable_Charecter_Domain", replacable_char_Domain or "XXXX")
            summery_base_prompt = basic_config.get("Basic_Prompt_Summery", summery_base_prompt)
            if_pred_base_prompt = basic_config.get("Basic_Prompt_IF_Predctn", if_pred_base_prompt)
            if_pred_base_prompt_cache = ""

            config_funnel_prompt = Return_Base_Prompt_FunnelWise(active_client) or config_funnel_prompt
            config_funnel_id_prompt = config_funnel_prompt.get("FunnelIdPromptMap", {})
            config_funnel_name_prompt = config_funnel_prompt.get("FunnelNamePromptMap", {})
            config_funnel_name_Feed_Cached_prompt = config_funnel_prompt.get("Feed_cache_Id", {})
            config_funnel_name_Feed_Cached_API_Token = config_funnel_prompt.get("Feed_cache_Info_API_Token", {})
            config_funnel_name_Feed_Cached_Model = config_funnel_prompt.get("Feed_cache_Info_Model", {})
            config_funnel_name_Feed_Cached_Gen_Date = config_funnel_prompt.get("Feed_cache_Info_Gen_Date", {})
            config_funnel_name_Feed_Cached_Final_Status = config_funnel_prompt.get("Feed_cache_Info_Final_Status", {})
            config_funnel_name_Validation_Cached_prompt = config_funnel_prompt.get("Validation_cache_Id", {})

            config_feed_wise_funnel = Return_Funnel_FeedWise(active_client) or config_feed_wise_funnel
            config_feed_num_funnel_map = config_feed_wise_funnel.get("FeedNumFunnelMap", {})
            config_feed_name_funnel_map = config_feed_wise_funnel.get("FeedNameFunnelMap", {})
    except Exception as _e:
        logging.info(f"Lazy pipeline config initialization skipped/deferred: {_e}")
    return config_funnel_prompt



# ********************************** Model Engine Process -> Prediction + Movement ******************************************



async def Extract_AI_Engine_Output(row,raw_data_beat_soup,SHEET_ID, EXTRACTING_SHEET_NAME,cache_id_IF_Prediction,token_IF_Prediction,date_IF_Prediction,status_IF_Prediction,exp_date_IF_Prediction,  config_funnel_prompt,config_funnel_id_prompt,config_funnel_name_prompt,config_funnel_name_Feed_Cached_prompt,config_funnel_name_Feed_Cached_API_Token,config_funnel_name_Feed_Cached_Model,config_funnel_name_Feed_Cached_Gen_Date,config_funnel_name_Feed_Cached_Final_Status,token_rotator,mode="full",session=None,precomputed_summary=None,cdp_gate=None):

    start_time = datetime.datetime.now()
    today_date = datetime.datetime.now()

    all_output_data = [] #Accumulate all output data
    batch_output_data = [] #Accumulate all output data

    summary_input_Token = ""
    summary_thought_Token = ""
    summary_cache_Token = ""
    summary_output_Token = ""
    summary_total_Token = ""
    summary_llm_model = ""

    output_data_if_input_Token = ""
    output_data_if_thought_Token = ""
    output_data_if_cache_Token = ""
    output_data_if_output_Token = ""
    output_data_if_total_Token = ""
    output_data_if_llm_model = ""

    validation_if_input_Token = ""
    validation_if_thought_Token = ""
    validation_if_cache_Token = ""
    validation_if_output_Token = ""
    validation_if_total_Token = ""
    validation_if_llm_model = ""

    output_data_feed_input_Token = ""
    output_data_feed_thought_Token = ""
    output_data_feed_cache_Token = ""
    output_data_feed_output_Token = ""
    output_data_feed_total_Token = ""
    output_data_feed_llm_model = ""

    domain = row[0]
    domain_profile_id = row[10]
    filter_group_id = row[4]
    filter_id = row[6]
    crawl_status = safe_str(row[COL_SCRAPING_STATUS]).strip() if len(row) > COL_SCRAPING_STATUS else ""

    c_rec_ai = LOCAL_CACHE.get_record(str(domain or "").strip().lower()) if 'LOCAL_CACHE' in globals() else None
    raw_data_play_wright = ""
    raw_data_selenium = ""
    raw_data_google_api = ""
    raw_data_platform = ""

    base_prompt_for_summery = summery_base_prompt
    final_raw_data = ""
    if raw_data_beat_soup and safe_str(raw_data_beat_soup).strip():
        final_raw_data = safe_str(raw_data_beat_soup).strip()
    elif isinstance(c_rec_ai, dict) and safe_str(c_rec_ai.get("scrappingBeautySoup")).strip():
        final_raw_data = safe_str(c_rec_ai.get("scrappingBeautySoup")).strip()

    if len(final_raw_data) > 45000:
        final_raw_data = final_raw_data[:45000]

    # Apply dual-heuristic cleaning to strip markdown URL bloat, review carousels, cookie banners, and footers
    if final_raw_data:
        if len(final_raw_data) > 10000:
            clean_prompt_data = await asyncio.to_thread(clean_tc_markdown, final_raw_data)
        else:
            clean_prompt_data = clean_tc_markdown(final_raw_data)
    else:
        clean_prompt_data = ""

    if not base_prompt_for_summery:
        base_prompt_for_summery = summery_base_prompt
    else:
        base_prompt_for_summery = summery_base_prompt

    input_data_summery = clean_prompt_data[:45000] if clean_prompt_data else final_raw_data
    output_data_summery = ""


    #Skip the Logic if domain is empty or finalRawData is empty or DONE
    # if not domain and len(row) >= 61 and row[61] == "DONE": # or not final_raw_data or row[61] == "DONE" or row[21] == "To be checked" or (row[44] and row[49]): #Check if domain exists or not,if not then skip to the next loop
    #     continue

    # logging.info(f"Started For :- {domain}")

    
    # ******************************* Step 1: SD & LD Generation (from TC Markdown via NIM_SD_LD) ***********************
    from fwd_engine.enrichment.sr_integration import (
        extract_descriptions,
        extract_sd_from_ld,
        load_sr_sd_ld_prompt,
        sanitize_sd_ld_pair,
    )

    summary_status = ""
    sr_sd = safe_str(row[OP_IDX_SD]).strip() if len(row) > OP_IDX_SD else ""
    sr_ld = safe_str(row[OP_IDX_LD]).strip() if len(row) > OP_IDX_LD else ""

    if isinstance(c_rec_ai, dict):
        if not sr_sd:
            sr_sd = safe_str(c_rec_ai.get("sr_sd")).strip()
        if not sr_ld:
            sr_ld = safe_str(c_rec_ai.get("sr_ld")).strip()

    sr_sd, sr_ld = sanitize_sd_ld_pair(sr_sd, sr_ld)

    if precomputed_summary and not is_valid_sd_ld(sr_sd, sr_ld):
        if isinstance(precomputed_summary, dict):
            sr_sd = safe_str(precomputed_summary.get("sd") or sr_sd).strip()
            sr_ld = safe_str(precomputed_summary.get("ld") or precomputed_summary.get("summary") or sr_ld).strip()
        elif isinstance(precomputed_summary, str) and len(precomputed_summary.strip()) > 10:
            if not sr_ld:
                sr_ld = precomputed_summary.strip()
            if not sr_sd:
                sr_sd = extract_sd_from_ld(sr_ld)
        sr_sd, sr_ld = sanitize_sd_ld_pair(sr_sd, sr_ld)

    if is_valid_sd_ld(sr_sd, sr_ld):
        output_data_summery = sr_ld
        summary_status = "SUCCESS"
        logging.info(f"Smart auto-resume: reusing existing SD/LD for {domain} (LD length {len(sr_ld)}).")
    elif not final_raw_data or len(final_raw_data.strip()) < 50 or final_raw_data.strip() == "['Website is not working.']":
        output_data_summery = ""
        summary_status = ""
        logging.info(f"No usable raw markdown for {domain}. Halting SD/LD generation.")
    elif is_nim_dead_domain(final_raw_data):
        output_data_summery = ""
        summary_status = "NO_CONTENT"
        logging.info(f"Dead domain content confirmed for {domain}. Marking summary status NO_CONTENT.")
    elif input_data_summery:
        cp_sdld = _RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else {}
        sd_ld_tpl = (
            (cp_sdld or {}).get("sd_ld_prompt")
            or load_sr_sd_ld_prompt()
            or base_prompt_for_summery
        )
        sd_ld_prompt_msg = Utility_Replace_Response(
            input_data_summery,
            sd_ld_tpl,
            [replacable_char, "YYYY", "YYY", "XX", "[Domain_Extraction]", "[Extract_Summary]"],
        )
        sd_ld_prompt_msg = Utility_Replace_Response(
            domain,
            sd_ld_prompt_msg,
            [replacable_char_Domain, "XXXX", "XXX", "[Extract_Domain]", "[Domain]"],
        )
        sd_ld_rotator = (
            NIM_SD_LD_KEY_MANAGER
            if ('NIM_SD_LD_KEY_MANAGER' in globals() and NIM_SD_LD_KEY_MANAGER is not None and (token_rotator is None or token_rotator is NIM_KEY_MANAGER))
            else token_rotator
        )
        sd_ld_model = os.getenv("NVIDIA_SD_LD_MODEL", Nvidia_SD_LD_Model).strip()
        sd_ld_temp = float(os.getenv("NVIDIA_SD_LD_TEMP", "0") or 0.0)
        sd_ld_max_tokens = int(os.getenv("NVIDIA_SD_LD_MAX_TOKENS", "8192") or 8192)
        sd_ld_thinking = os.getenv("NVIDIA_SD_LD_THINKING", "false").strip().lower() == "true"
        try:
            raw_sd_ld = await Nvidia_API_ASYNC(
                sd_ld_prompt_msg,
                token_rotator=sd_ld_rotator,
                max_attempts=4,
                session=session,
                model=sd_ld_model,
                max_tokens=sd_ld_max_tokens,
                enable_thinking=sd_ld_thinking,
                temperature=sd_ld_temp,
            )
            raw_sd_ld_txt = raw_sd_ld.get("output", "") if isinstance(raw_sd_ld, dict) else str(raw_sd_ld or "").strip()
            if raw_sd_ld_txt:
                parsed_sd, parsed_ld = extract_descriptions(raw_sd_ld_txt)
                sr_sd, sr_ld = sanitize_sd_ld_pair(parsed_sd, parsed_ld)
                summary_llm_model = sd_ld_model
        except Exception as error:
            logging.error(f"Issue during SD/LD generation for domain {domain}: {error}")
            sr_sd, sr_ld = "", ""

        if is_valid_sd_ld(sr_sd, sr_ld):
            output_data_summery = sr_ld
            summary_status = "SUCCESS"
            try:
                from fwd_engine.enrichment.sr_integration import validate_sd_ld_format
                fmt_ok, fmt_reason = validate_sd_ld_format(sr_sd, sr_ld)
                if not fmt_ok:
                    logging.warning(f"SD/LD format deviation for {domain}: {fmt_reason}")
            except Exception:
                pass
        elif sr_sd in ("NO_DATA", "PARKED_LLM"):
            output_data_summery = ""
            summary_status = "NO_CONTENT"
        else:
            output_data_summery = ""
            summary_status = "FAILED"

    if mode == "phase2":
        output_data = [
            final_raw_data, base_prompt_for_summery, summary_status, output_data_summery,
            "", "", "", "", "",
            "", "", "", "", "", "", "",
            "", "", "", "", "", "", "", "", "", "", "", "",
            summary_input_Token, summary_thought_Token, summary_cache_Token, summary_output_Token, summary_total_Token, summary_llm_model,
            *[""] * 18,
            prep_summary_input(domain, sr_ld), sr_sd, sr_ld, "", ""
        ]
        return output_data

# **************************************************************************************************************
# ************************************* Engine For CF >> IF >> PF (Strictly from LD) ***************************
# **************************************************************************************************************

    input_data_for_if = ""
    base_prompt_for_if = ""
    output_data_if = ""
    output_data_if_name = ""
    output_data_if_id = ""

    input_data_for_if_validation = ""
    input_sumry_for_if_validation = ""
    base_prompt_for_if_validation = ""
    output_data_if_validation = ""

    input_sumry_for_feed = ""
    base_prompt_for_feed = ""
    input_data_for_feed = ""
    output_data_feed = ""

    final_feed_name = ""
    final_feed_id = ""
    final_pub_funnel_name = ""
    final_pub_funnel_id = ""

    # Strictly use Long Description (LD) for Industry, Feed, and Feed Check (NEVER raw scraped markdown)
    ld_for_predictions = sr_ld if is_valid_sd_ld(sr_sd, sr_ld) else ""
    col_ak_input = prep_summary_input(domain, ld_for_predictions)

    if EXTRACTING_SHEET_NAME != IF_EXTRACTING_SHEET_NAME:

        # ******************************* Step 2: Industry Prediction (from LD via NIM_IF) ***********************
        input_data_for_if = col_ak_input or ld_for_predictions
        base_prompt_for_if = ""
        output_data_if = ""
        output_data_if_name = ""
        output_data_if_id = ""

        _existing_if_raw = safe_str(row[OP_IDX_IF_NUM]).strip() if len(row) > OP_IDX_IF_NUM else ""
        if _existing_if_raw and _existing_if_raw.upper() not in ("FAILED", "ERROR", "NONE", "NAN", "NULL"):
            _cand_if_name = safe_str(row[OP_IDX_IF_NAME]).strip() if len(row) > OP_IDX_IF_NAME else ""
            _cand_if_id = safe_str(row[OP_IDX_IF_ID]).strip() if len(row) > OP_IDX_IF_ID else ""
            if not _cand_if_name or not _cand_if_id:
                res_name, res_id = _resolve_if_output_dynamically(
                    _existing_if_raw,
                    config_funnel_prompt=config_funnel_prompt,
                    config_funnel_name_prompt=config_funnel_name_prompt,
                    config_funnel_id_prompt=config_funnel_id_prompt,
                    if_prompt_text=if_pred_base_prompt,
                )
                if res_name and res_id:
                    _cand_if_name = _cand_if_name or res_name
                    _cand_if_id = _cand_if_id or res_id
            if _cand_if_id or _cand_if_name or classify_terminal_if_action(_existing_if_raw):
                output_data_if = _existing_if_raw
                output_data_if_name = _cand_if_name
                output_data_if_id = _cand_if_id
                logging.info(f"Smart resume: reusing existing IF prediction for {domain}: {output_data_if}")
        if not output_data_if and ld_for_predictions:
            cp_if = _RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else {}
            base_prompt_for_if = (cp_if or {}).get("industry_prompt") or if_pred_base_prompt
            input_data_for_if = Utility_Replace_Response(
                input_data_for_if,
                base_prompt_for_if,
                [replacable_char, "YYYY", "YYY", "[Domain_Extraction]", "[Extract_Summary]"],
            )
            input_data_for_if = Utility_Replace_Response(
                domain,
                input_data_for_if,
                [replacable_char_Domain, "XXXX", "XXX", "[Extract_Domain]", "[Domain]"],
            )

            try:
                if_rotator = (
                    NIM_IF_KEY_MANAGER
                    if ('NIM_IF_KEY_MANAGER' in globals() and NIM_IF_KEY_MANAGER is not None and (token_rotator is None or token_rotator is NIM_KEY_MANAGER))
                    else token_rotator
                )
                if_model = os.getenv("NVIDIA_IF_MODEL", Nvidia_IF_Model).strip()
                if_temp = float(os.getenv("NVIDIA_IF_TEMP", "0") or 0.0)
                if_max_tokens = int(os.getenv("NVIDIA_IF_MAX_TOKENS", "8192") or 8192)
                if_thinking = os.getenv("NVIDIA_IF_THINKING", "true").strip().lower() == "true"

                output_data_if = ""
                if if_model and base_prompt_for_if:
                    nim_if_raw = await Nvidia_API_ASYNC(
                        input_data_for_if,
                        token_rotator=if_rotator,
                        max_attempts=5,
                        session=session,
                        model=if_model,
                        is_classification=True,
                        max_tokens=if_max_tokens,
                        enable_thinking=if_thinking,
                        temperature=if_temp,
                    )
                    output_data_if = nim_if_raw.get("output", "") if isinstance(nim_if_raw, dict) else str(nim_if_raw or "").strip()
                    if output_data_if:
                        output_data_if_llm_model = if_model

                if not output_data_if:
                    logging.warning(
                        f"NIM IF prediction returned empty for {domain}; skipping Gemini fallback (will retry via NIM recovery)."
                    )
            except Exception as error:
                logging.error(f"IF Prediction failed for {domain}: {error}")
                output_data_if = ""

            if output_data_if:
                output_data_if = output_data_if.strip()
                res_name, res_id = _resolve_if_output_dynamically(
                    output_data_if,
                    config_funnel_prompt=config_funnel_prompt,
                    config_funnel_name_prompt=config_funnel_name_prompt,
                    config_funnel_id_prompt=config_funnel_id_prompt,
                    if_prompt_text=base_prompt_for_if or if_pred_base_prompt,
                )
                if res_name and res_id:
                    output_data_if_name = res_name
                    output_data_if_id = res_id

        # logging.info(f"Second Gemini Result OUTPUT IF with Name - {output_data_if_name}")
        # logging.info(f"Second Gemini Result OUTPUT IF with ID - {output_data_if_id}")


        # ******************************* Gemini output for - IF VALIDATION ***********************

        # Gemini output for - Industry Validation
        input_data_for_if_validation = ""  # IF Output will be the Input for Second Query
        input_sumry_for_if_validation = ""  # IF Output will be the Input for Second Query
        base_prompt_for_if_validation = ""
        base_prompt_for_if_validation_cache_id = ""
        output_data_if_validation = ""

        if output_data_if_name and output_data_if_name in config_funnel_name_prompt:
            base_prompt_for_if_validation = config_funnel_name_prompt[output_data_if_name][4]
            
            base_prompt_for_if_validation_cache_id = config_funnel_name_Validation_Cached_prompt.get(output_data_if_name, "")

        elif output_data_if_id and output_data_if_id in config_funnel_id_prompt:
            base_prompt_for_if_validation = config_funnel_id_prompt[output_data_if_id][4]

        if base_prompt_for_if_validation:
            input_sumry_for_if_validation = output_data_summery
            input_data_for_if_validation = Utility_Replace_Response(input_sumry_for_if_validation,
                                                                    base_prompt_for_if_validation, replacable_char)

            # logging.info("Input For IF Validation :" + input_data_for_if_validation)

            try:
                try:
                    # output_data_summery  = "Domain URL : " + domain + "\n" + "\n" + "Company Description: " + "\n" + output_data_summery
                    # # output_data_if = await Gemini_API_WITH_CACHE Gemini_API_ASYNC(input_data_for_if)
                    # try :
                        # output_data_if = await Gemini_API_WITH_CACHE(output_data_summery,GEMINI_TOKEN,base_prompt_for_if_validation_cache_id)
                    # except :
                    #     print("**** LLM Feed entered in Normal Call, As Error Found in Cache ****")
                    #     output_data_feed = await Gemini_API_ASYNC(input_data_for_feed, GEMINI_TOKEN, session=session)

                    output_data_if_validation = "Yes" #await Gemini_API_ASYNC(input_data_for_if_validation)
                    # validation_if_input_Token = output_data_if_validation.get("input_Token","")
                    # validation_if_thought_Token = output_data_if_validation.get("thinking_Token","")
                    # validation_if_cache_Token = output_data_if_validation.get("cached_Token","")
                    # validation_if_output_Token = output_data_if_validation.get("output_Token","")
                    # validation_if_total_Token = output_data_if_validation.get("total_Token","")
                    # validation_if_llm_model = output_data_if_validation.get("model","")                  
                except Exception as e:
                    logging.error(f"Gemini API (IF Validation) failed: {e}")
                    output_data_if_validation = ""
                    validation_if_input_Token = ""
                    validation_if_thought_Token = ""
                    validation_if_cache_Token = ""
                    validation_if_output_Token = ""
                    validation_if_total_Token = ""
                    validation_if_llm_model = ""

            except Exception as error:
                logging.error(f"Issue is coming with this IF Prediction result: {error}")

        # logging.info(f"Third Gemini Result IF Validation - {output_data_if_validation}")



# **************************************************************************************************************
# ************************************* Engine For IF >> PF ****************************************************
# **************************************************************************************************************

    if EXTRACTING_SHEET_NAME == IF_EXTRACTING_SHEET_NAME :


        # ******************************* Gemini output for - IF VALIDATION ***********************

        # Gemini output for - Industry Validation
        input_data_for_if_validation = ""  # IF Output will be the Input for Second Query
        input_sumry_for_if_validation = ""  # IF Output will be the Input for Second Query
        base_prompt_for_if_validation = ""
        output_data_if_validation = ""

        input_data_for_if = output_data_summery  # Summery Input will be the Input for Second Query
        base_prompt_for_if = ""
        output_data_if = ""
        output_data_if_name = ""
        output_data_if_id = ""

        output_data_if_name = row[1]
        output_data_if_id = row[2]

        if output_data_if_name and output_data_if_name in config_funnel_name_prompt:
            base_prompt_for_if_validation = config_funnel_name_prompt[output_data_if_name][4]

        elif output_data_if_id and output_data_if_id in config_funnel_id_prompt:
            base_prompt_for_if_validation = config_funnel_id_prompt[output_data_if_id][4]

        if base_prompt_for_if_validation:
            input_sumry_for_if_validation = output_data_summery
            input_data_for_if_validation = Utility_Replace_Response(input_sumry_for_if_validation,base_prompt_for_if_validation, replacable_char)
            input_data_for_if_validation = Utility_Replace_Response(domain,input_data_for_if_validation, replacable_char_Domain)

            # logging.info("Input For IF Validation :" + input_data_for_if_validation)

            try:
                try:
                    output_data_if_validation = "Yes" #await Gemini_API_ASYNC(input_data_for_if_validation)
                except Exception as e:
                    logging.error(f"Gemini API (IF Validation) failed: {e}")
                    output_data_if_validation = ""

            except Exception as error:
                logging.error(f"Issue is coming with this IF Prediction result: {error}")

        # logging.info(f"Third Gemini Result IF Validation - {output_data_if_validation}")

        if "No" in output_data_if_validation :
            
            output_data_if_validation = "Different IF Found" #"Yes"   

            # ******************************* Gemini output for - IF ***********************

            # if output_data_summery:
            #     if not base_prompt_for_if:
            #         base_prompt_for_if = if_pred_base_prompt
            #     else:
            #         base_prompt_for_if = if_pred_base_prompt

            #     input_data_for_if = Utility_Replace_Response(input_data_for_if, base_prompt_for_if, replacable_char)
            #     input_data_for_if = Utility_Replace_Response(domain, input_data_for_if, replacable_char_Domain)

            #     try:
            #         try:
            #             output_data_if = await Gemini_API_ASYNC(input_data_for_if)
            #         except Exception as e:
            #             logging.error(f"Gemini API (IF) failed: {e}")
            #             output_data_if = ""

            #     except Exception as error:
            #         logging.error(f"Issue is coming with this IF Prediction result: {error}")

            #     # logging.info(f"Second Gemini Result OUTPUT IF - {output_data_if}")

            #     # Config - Funnel Map
            #     if output_data_if:
            #         output_data_if = output_data_if.strip()

            #         if output_data_if in funnel_num_map:
            #             output_data_if_name = funnel_num_map[output_data_if][0]
            #             output_data_if_id = funnel_num_map[output_data_if][1]
            #         elif output_data_if in funnel_name_map:
            #             output_data_if_name = funnel_name_map[output_data_if][0]
            #             output_data_if_id = funnel_name_map[output_data_if][1]
            #         elif output_data_if in funnel_id_map:
            #             output_data_if_name = funnel_id_map[output_data_if][0]
            #             output_data_if_id = funnel_id_map[output_data_if][1]
            
            # # logging.info(f"Second Gemini Result OUTPUT IF with Name - {output_data_if_name}")
            # # logging.info(f"Second Gemini Result OUTPUT IF with ID - {output_data_if_id}")



# **************************************************************************************************************
# ************************************* Engine For Integrated ****************************************************
# **************************************************************************************************************

    # ******************************* Gemini output for - Feed Output ***********************

    # Gemini output for - Feed
    input_data_for_feed = ""  # IF Output will be the Input for Second Query
    input_sumry_for_feed = ""
    base_prompt_for_feed = ""
    base_prompt_for_feed_cache_id = ""
    status_for_feed_cache_id = ""
    token_for_feed_cache_id = ""
    date_prompt_for_feed_cache_id = ""
    output_data_feed = ""

    _existing_feed_raw = safe_str(row[OP_IDX_FEED_NUM]).strip() if len(row) > OP_IDX_FEED_NUM else ""
    if _existing_feed_raw and _existing_feed_raw.upper() not in ("FAILED", "ERROR", "NONE", "NAN", "NULL"):
        output_data_feed = _existing_feed_raw
        logging.info(f"Smart resume: reusing existing Feed prediction for {domain}: {output_data_feed}")
    elif (output_data_if_id or output_data_if_name) and not classify_terminal_if_action(output_data_if_id or output_data_if_name) and output_data_if_validation and ((EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and "Yes" in output_data_if_validation) or (EXTRACTING_SHEET_NAME == IF_EXTRACTING_SHEET_NAME and "Yes" in output_data_if_validation)): # and "Different IF Found" in output_data_if_validation  #outputData_IF_Validation.indexOf("Yes") >= 0


        _feed_fp_src = config_funnel_name_prompt
        if not _feed_fp_src and isinstance(_RUN_CACHE, dict):
            _feed_fp_src = (_RUN_CACHE.get("funnel_prompts") or {}).get("FunnelNamePromptMap") or {}
        _feed_row_match = (
            _feed_fp_src.get(output_data_if_name)
            or _feed_fp_src.get(str(output_data_if_name or "").strip().lower())
            or config_funnel_id_prompt.get(output_data_if_id)
        )
        if _feed_row_match and len(_feed_row_match) > 5 and _feed_row_match[5]:
            base_prompt_for_feed = _feed_row_match[5]
            if output_data_if_name:
                base_prompt_for_feed_cache_id = config_funnel_name_Feed_Cached_prompt.get(output_data_if_name, "")
                status_for_feed_cache_id = config_funnel_name_Feed_Cached_Final_Status.get(output_data_if_name, "")
                token_for_feed_cache_id = config_funnel_name_Feed_Cached_API_Token.get(output_data_if_name, "")
                date_prompt_for_feed_cache_id = config_funnel_name_Feed_Cached_Gen_Date.get(output_data_if_name, "")

        input_sumry_for_feed = col_ak_input or ld_for_predictions
        summary_candidate_tokens = [replacable_char, "YYYY", "YYY", "[Domain_Extraction]", "[Extract_Summary]"]
        domain_candidate_tokens = [replacable_char_Domain, "XXXX", "XXX", "[Extract_Domain]", "[Domain]"]
        input_data_for_feed = Utility_Replace_Response(input_sumry_for_feed, base_prompt_for_feed, summary_candidate_tokens)
        input_data_for_feed = Utility_Replace_Response(domain, input_data_for_feed, domain_candidate_tokens)

        if not str(input_sumry_for_feed or "").strip().startswith("Domain URL :"):
            input_sumry_for_feed = "Domain URL : " + domain + "\n\n" + "Company Description: \n" + str(input_sumry_for_feed or "")

        try:
            try:
                output_data_feed = ""
                feed_rotator = (
                    NIM_FEED_KEY_MANAGER
                    if ('NIM_FEED_KEY_MANAGER' in globals() and NIM_FEED_KEY_MANAGER is not None and (token_rotator is None or token_rotator is NIM_KEY_MANAGER))
                    else token_rotator
                )
                feed_model = os.getenv("NVIDIA_FEED_GENERATION_MODEL", Nvidia_Feed_Model).strip()
                if feed_model and base_prompt_for_feed and ld_for_predictions:
                    nim_feed_raw = await Nvidia_API_ASYNC(
                        input_data_for_feed,
                        token_rotator=feed_rotator,
                        max_attempts=5,
                        session=session,
                        model=feed_model,
                        is_classification=True,
                        max_tokens=int(os.getenv("NVIDIA_FEED_GENERATION_MAX_TOKENS", "8192") or 8192),
                        enable_thinking=(os.getenv("NVIDIA_FEED_GENERATION_THINKING", "true").strip().lower() == "true"),
                        temperature=float(os.getenv("NVIDIA_FEED_GENERATION_TEMP") or os.getenv("NVIDIA_FEED_GENERATION_TEMPERATURE") or "0.0"),
                    )
                    output_data_feed = nim_feed_raw.get("output", "") if isinstance(nim_feed_raw, dict) else str(nim_feed_raw or "").strip()
                    if output_data_feed:
                        output_data_feed_llm_model = feed_model

                if not output_data_feed:
                    logging.warning(
                        f"NIM Feed prediction returned empty for {domain}; skipping Gemini fallback (will retry via NIM recovery)."
                    )

                print("output_data_feed - ")
                print(output_data_feed)

            except Exception as e:
                logging.error(f"NIM API (Feed) failed: {e}")
                output_data_feed = ""
                output_data_feed_input_Token = ""
                output_data_feed_thought_Token = ""
                output_data_feed_cache_Token = ""
                output_data_feed_output_Token = ""
                output_data_feed_total_Token = ""
                output_data_feed_llm_model = ""

        except Exception as error:
            logging.error(f"Issue is coming with this IF Prediction result: {error}")

    # logging.info(f"Fourth Gemini Result Feed - {output_data_feed}")

    # Config - Publish Funnel output
    final_feed_name = ""
    final_feed_id = ""
    final_pub_funnel_name = ""
    final_pub_funnel_id = ""

    global config_feed_num_funnel_map, config_feed_name_funnel_map
    if output_data_feed:
        output_data_feed = output_data_feed.strip()

        # Fallback to _RUN_CACHE or run_cache.json if global maps are not populated
        if not config_feed_num_funnel_map or not config_feed_name_funnel_map:
            _rc_fm = _RUN_CACHE.get("feed_mappings", {}) if isinstance(_RUN_CACHE, dict) else {}
            if not _rc_fm:
                try:
                    for _cf in [
                        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "run_cache.json"),
                        os.path.join(os.path.dirname(os.path.abspath(__file__)), "run_cache.json")
                    ]:
                        if os.path.exists(_cf):
                            with open(_cf, "r") as _f:
                                _rc = json.load(_f)
                                _rc_fm = _rc.get("feed_mappings", {})
                                if _rc_fm:
                                    break
                except Exception as _e_rc:
                    logging.debug(f"Fallback run_cache load in Extract_AI_Engine_Output: {_e_rc}")
            if _rc_fm:
                if not config_feed_num_funnel_map and _rc_fm.get("FeedNumFunnelMap"):
                    config_feed_num_funnel_map = _rc_fm["FeedNumFunnelMap"]
                if not config_feed_name_funnel_map and _rc_fm.get("FeedNameFunnelMap"):
                    config_feed_name_funnel_map = _rc_fm["FeedNameFunnelMap"]

        matched_feed_row = _lookup_feed_mapping_row(
            output_data_if_name,
            output_data_feed,
            config_feed_num_funnel_map,
            config_feed_name_funnel_map,
        )
        if matched_feed_row:
            if len(matched_feed_row) > 1 and str(matched_feed_row[1] or "").strip():
                output_data_feed = str(matched_feed_row[1]).strip()
            final_feed_name = matched_feed_row[2] if len(matched_feed_row) > 2 else ""
            final_feed_id = matched_feed_row[3] if len(matched_feed_row) > 3 else ""
            final_pub_funnel_name = matched_feed_row[5] if len(matched_feed_row) > 5 else ""
            final_pub_funnel_id = (
                matched_feed_row[6]
                if len(matched_feed_row) > 6 and matched_feed_row[6] is not None
                else ""
            )

        # logging.info("Output of Feed  :" + final_feed_name)
        # logging.info("Output of Publish Funnel  :" + final_pub_funnel_name)

# ***************************** Write API (Placeholder - implement your actual API calls) ******************************
    domain = row[0]
    cf_central_fid = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None else get_central_funnel_id()
    source_funnel_id = row[2]
    if not source_funnel_id or safe_str(source_funnel_id).strip() in ("", "-"):
        source_funnel_id = cf_central_fid
    industry_funnel_id = output_data_if_id
    cf_if_action = "MOVED_OUT"
    publish_funnel_id = final_pub_funnel_id
    if_pf_action = "MOVED_OUT"
    cf_if_status = safe_str(row[OP_IDX_CF_IF_STATUS]).strip() if len(row) > OP_IDX_CF_IF_STATUS else ""
    cf_if_time = ""
    if_pf_status = safe_str(row[OP_IDX_IF_PF_STATUS]).strip() if len(row) > OP_IDX_IF_PF_STATUS else ""
    if_pf_time = ""
    existing_bb_tags = [t.strip() for t in safe_str(row[OP_IDX_HASHTAGS_ADDED]).split(",") if t.strip()] if len(row) > OP_IDX_HASHTAGS_ADDED else []
    existing_input_tags = []
    tag_status_if = ""
    tag_status_pf = ""
    tag_status_review = ""
    tag_status_discovery = ""
    tag_name_if = "bu_llm_industry_prediction"
    tag_name_pf = "bu_llm_feed_prediction"


    # Single-pass Feed Check using cleaned scraped raw data (falling back to LD only if raw data is absent)
    feed_check_result = safe_str(row[COL_FEED_VERIFICATION]).strip() if len(row) > COL_FEED_VERIFICATION else ""
    if not feed_check_result and isinstance(c_rec_ai, dict):
        feed_check_result = safe_str(c_rec_ai.get("feed_verification")).strip()
    feed_check_was_cached = bool(feed_check_result)
    if feed_check_result:
        feed_check_result = parse_feed_check_verdict(feed_check_result)
    feed_check_input = (input_data_summery or final_raw_data or ld_for_predictions or "").strip()
    cp_fc = None
    if industry_funnel_id and final_feed_name and feed_check_input and not feed_check_result and mode not in ("phase1", "phase2", "phase3"):
        try:
            cp_fc = _RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else None
            if not cp_fc and client is not None and Config_Sheet_ID:
                cp_fc = await asyncio.to_thread(load_centralised_prompts, client, Config_Sheet_ID)
            if cp_fc:
                feed_check_result = await run_feed_check_verification_async(
                    session=session,
                    domain=domain,
                    feed_name=final_feed_name,
                    summary=feed_check_input,
                    centralised_prompts=cp_fc,
                    gemini_token=GEMINI_TOKEN,
                )
        except Exception as fc_err:
            logging.warning(f"Feed Verification check skipped for {domain}: {fc_err}")

    # 5-Try Feed Check Recovery: on Feed Check "No", regenerate Industry -> Feed -> Feed Check
    # up to 4 additional times (5 total tries including initial) at temperature=0.0, appending
    # previously rejected (Industry, Feed) pairs so the models consider alternative classifications.
    # Strictly skipped if feed_check_result was already cached from a prior pass (preserves Gemini cost cap).
    try:
        _max_fc_tries = max(1, min(5, int(os.getenv("FEED_CHECK_MAX_ATTEMPTS", "5") or 5)))
    except Exception:
        _max_fc_tries = 5
    if (
        not feed_check_was_cached
        and feed_check_result.strip().lower().startswith("no")
        and _max_fc_tries > 1
        and mode not in ("phase1", "phase2", "phase3")
        and EXTRACTING_SHEET_NAME != IF_EXTRACTING_SHEET_NAME
        and ld_for_predictions
        and cp_fc
    ):
        rejected_pairs = [(output_data_if_name or output_data_if, final_feed_name or output_data_feed)]
        _if_rotator_retry = (
            NIM_IF_KEY_MANAGER
            if ('NIM_IF_KEY_MANAGER' in globals() and NIM_IF_KEY_MANAGER is not None and (token_rotator is None or token_rotator is NIM_KEY_MANAGER))
            else token_rotator
        )
        _feed_rotator_retry = (
            NIM_FEED_KEY_MANAGER
            if ('NIM_FEED_KEY_MANAGER' in globals() and NIM_FEED_KEY_MANAGER is not None and (token_rotator is None or token_rotator is NIM_KEY_MANAGER))
            else token_rotator
        )
        _if_model_retry = os.getenv("NVIDIA_IF_MODEL", Nvidia_IF_Model).strip()
        _if_temp_retry = float(os.getenv("NVIDIA_IF_TEMP", "0") or 0.0)
        _if_max_tok_retry = int(os.getenv("NVIDIA_IF_MAX_TOKENS", "8192") or 8192)
        _if_think_retry = os.getenv("NVIDIA_IF_THINKING", "true").strip().lower() == "true"
        _feed_model_retry = os.getenv("NVIDIA_FEED_GENERATION_MODEL", Nvidia_Feed_Model).strip()
        _feed_temp_retry = float(os.getenv("NVIDIA_FEED_GENERATION_TEMP") or os.getenv("NVIDIA_FEED_GENERATION_TEMPERATURE") or "0.0")
        _feed_max_tok_retry = int(os.getenv("NVIDIA_FEED_GENERATION_MAX_TOKENS", "8192") or 8192)
        _feed_think_retry = os.getenv("NVIDIA_FEED_GENERATION_THINKING", "true").strip().lower() == "true"
        _summary_tokens_retry = [replacable_char, "YYYY", "YYY", "[Domain_Extraction]", "[Extract_Summary]"]
        _domain_tokens_retry = [replacable_char_Domain, "XXXX", "XXX", "[Extract_Domain]", "[Domain]"]

        for retry_idx in range(2, _max_fc_tries + 1):
            logging.info(
                f"🔄 [Feed Check Retry {retry_idx}/{_max_fc_tries}] Regenerating Industry -> Feed -> Feed Check for {domain} "
                f"(prior rejected: {rejected_pairs})"
            )
            rejected_lines = "\n".join(
                f"- Industry: {r_if} | Feed: {r_fd}" for r_if, r_fd in rejected_pairs
            )
            retry_feedback = (
                "\n\n[PRIOR VALIDATION REJECTED]\n"
                "The following classification(s) were rejected by Feed Verification as inaccurate for this company:\n"
                f"{rejected_lines}\n"
                "Re-evaluate the Long Description carefully and select the most accurate alternative Industry and Feed."
            )

            # 1) Regenerate Industry
            _bp_if_retry = (cp_fc or {}).get("industry_prompt") or base_prompt_for_if or if_pred_base_prompt
            _in_if_retry = Utility_Replace_Response(col_ak_input or ld_for_predictions, _bp_if_retry, _summary_tokens_retry)
            _in_if_retry = Utility_Replace_Response(domain, _in_if_retry, _domain_tokens_retry) + retry_feedback
            _new_if_raw = ""
            try:
                if _if_model_retry and _bp_if_retry:
                    _nim_if_r = await Nvidia_API_ASYNC(
                        _in_if_retry,
                        token_rotator=_if_rotator_retry,
                        max_attempts=5,
                        session=session,
                        model=_if_model_retry,
                        is_classification=True,
                        max_tokens=_if_max_tok_retry,
                        enable_thinking=_if_think_retry,
                        temperature=_if_temp_retry,
                    )
                    _new_if_raw = _nim_if_r.get("output", "") if isinstance(_nim_if_r, dict) else str(_nim_if_r or "").strip()
            except Exception as _r_if_err:
                logging.warning(f"Feed Check Retry {retry_idx} IF regeneration failed for {domain}: {_r_if_err}")
                break

            _new_if_raw = str(_new_if_raw or "").strip()
            if not _new_if_raw:
                break

            # Stage regenerated IF + Feed atomically so partial failures NEVER leave mismatched New Industry + Old Feed
            _cand_if_raw = _new_if_raw
            _cand_if_name = ""
            _cand_if_id = ""
            _rn, _rid = _resolve_if_output_dynamically(
                _cand_if_raw,
                config_funnel_prompt=config_funnel_prompt,
                config_funnel_name_prompt=config_funnel_name_prompt,
                config_funnel_id_prompt=config_funnel_id_prompt,
                if_prompt_text=_bp_if_retry,
            )
            if _rn and _rid:
                _cand_if_name = _rn
                _cand_if_id = _rid

            if classify_terminal_if_action(_cand_if_id or _cand_if_name or _cand_if_raw):
                base_prompt_for_if = _bp_if_retry
                input_data_for_if = _in_if_retry
                output_data_if = _cand_if_raw
                output_data_if_name = _cand_if_name
                output_data_if_id = _cand_if_id
                industry_funnel_id = _cand_if_id
                output_data_feed = ""
                final_feed_name = ""
                final_feed_id = ""
                final_pub_funnel_name = ""
                final_pub_funnel_id = ""
                publish_funnel_id = ""
                feed_check_result = ""
                break

            # 2) Regenerate Feed for regenerated Industry
            _feed_fp_r = config_funnel_name_prompt or ((_RUN_CACHE.get("funnel_prompts") or {}).get("FunnelNamePromptMap") if isinstance(_RUN_CACHE, dict) else {}) or {}
            _feed_row_r = (
                _feed_fp_r.get(_cand_if_name)
                or _feed_fp_r.get(str(_cand_if_name or "").strip().lower())
                or config_funnel_id_prompt.get(_cand_if_id)
            )
            _bp_feed_r = _feed_row_r[5] if (_feed_row_r and len(_feed_row_r) > 5 and _feed_row_r[5]) else ""
            if not _bp_feed_r:
                break

            _in_feed_r = Utility_Replace_Response(col_ak_input or ld_for_predictions, _bp_feed_r, _summary_tokens_retry)
            _in_feed_r = Utility_Replace_Response(domain, _in_feed_r, _domain_tokens_retry) + retry_feedback
            _new_feed_raw = ""
            try:
                if _feed_model_retry:
                    _nim_fd_r = await Nvidia_API_ASYNC(
                        _in_feed_r,
                        token_rotator=_feed_rotator_retry,
                        max_attempts=5,
                        session=session,
                        model=_feed_model_retry,
                        is_classification=True,
                        max_tokens=_feed_max_tok_retry,
                        enable_thinking=_feed_think_retry,
                        temperature=_feed_temp_retry,
                    )
                    _new_feed_raw = _nim_fd_r.get("output", "") if isinstance(_nim_fd_r, dict) else str(_nim_fd_r or "").strip()
            except Exception as _r_fd_err:
                logging.warning(f"Feed Check Retry {retry_idx} Feed regeneration failed for {domain}: {_r_fd_err}")
                break

            _new_feed_raw = str(_new_feed_raw or "").strip()
            if not _new_feed_raw:
                break

            _cand_feed_raw = _new_feed_raw
            _cand_feed_name = ""
            _cand_feed_id = ""
            _cand_pf_name = ""
            _cand_pf_id = ""
            _matched_r = _lookup_feed_mapping_row(
                _cand_if_name,
                _cand_feed_raw,
                config_feed_num_funnel_map,
                config_feed_name_funnel_map,
            )
            if _matched_r:
                if len(_matched_r) > 1 and str(_matched_r[1] or "").strip():
                    _cand_feed_raw = str(_matched_r[1]).strip()
                _cand_feed_name = _matched_r[2] if len(_matched_r) > 2 else ""
                _cand_feed_id = _matched_r[3] if len(_matched_r) > 3 else ""
                _cand_pf_name = _matched_r[5] if len(_matched_r) > 5 else ""
                _cand_pf_id = _matched_r[6] if len(_matched_r) > 6 and _matched_r[6] is not None else ""

            if not (_cand_if_id and _cand_feed_name):
                break

            # Atomic commit: both Industry and Feed mapped cleanly!
            base_prompt_for_if = _bp_if_retry
            input_data_for_if = _in_if_retry
            output_data_if = _cand_if_raw
            output_data_if_name = _cand_if_name
            output_data_if_id = _cand_if_id
            industry_funnel_id = _cand_if_id
            base_prompt_for_feed = _bp_feed_r
            input_data_for_feed = _in_feed_r
            output_data_feed = _cand_feed_raw
            final_feed_name = _cand_feed_name
            final_feed_id = _cand_feed_id
            final_pub_funnel_name = _cand_pf_name
            final_pub_funnel_id = _cand_pf_id
            publish_funnel_id = _cand_pf_id

            # 3) Re-run Feed Check on regenerated Feed
            try:
                feed_check_result = await run_feed_check_verification_async(
                    session=session,
                    domain=domain,
                    feed_name=final_feed_name,
                    summary=feed_check_input,
                    centralised_prompts=cp_fc,
                    gemini_token=GEMINI_TOKEN,
                )
            except Exception as _r_fc_err:
                logging.warning(f"Feed Check Retry {retry_idx} verification failed for {domain}: {_r_fc_err}")
                break

            if feed_check_result.strip().lower().startswith("yes"):
                logging.info(
                    f"✅ [Feed Check Retry {retry_idx}/{_max_fc_tries}] Recovered to Yes for {domain}: "
                    f"IF={output_data_if_name}, Feed={final_feed_name}"
                )
                break
            rejected_pairs.append((output_data_if_name or output_data_if, final_feed_name or output_data_feed))

    is_feed_rejected = feed_check_result.strip().lower().startswith("no")
    if is_feed_rejected:
        cf_if_status = "Skipped (Feed Check: No)"
        if_pf_status = "Skipped (Feed Check: No)"

    # Strict Discovery Actions 4-field gate:
    # Discovery actions (CF->IF, Feed Assoc, IF->PF, Hashtags) run ONLY when Industry, Feed (with Feed Check passed), SD, and LD are ALL present.
    terminal_action_preview = classify_terminal_if_action(output_data_if)
    has_all_four_discovery_fields = (
        bool(industry_funnel_id)
        and bool(final_feed_name)
        and bool(final_feed_id)
        and bool(publish_funnel_id)
        and is_valid_sd_ld(sr_sd, sr_ld)
        and not is_feed_rejected
        and feed_check_result.strip().lower().startswith("yes")
    )

    #********************************************* Write API - Industry Funnel ************************************************

    combined_hashtags_list = list(existing_bb_tags or existing_input_tags)

    # Option B Company Name gate: do NOT perform Discovery movements (CF->IF, IF->PF) when
    # Company Name is missing so the domain stays untouched in CF and can be re-picked later
    # with SD/LD preserved (zero undo calls, zero 30-day snooze).
    missing_company_name_skip = False
    if (
        cdp_gate is not None
        and not is_feed_rejected
        and has_all_four_discovery_fields
        and not terminal_action_preview
        and mode not in ("phase2", "phase3")
        and safe_str(cf_if_status).strip().upper() != "DONE"
    ):
        await cdp_gate["ready"].wait()
        from fwd_engine.enrichment.cdp_rules import SKIP_INSUFFICIENT_CDP, missing_publish_cdp
        _gate_missing = missing_publish_cdp(cdp_gate.get("cdp") or {"company_name": cdp_gate.get("company_name", "")})
        if _gate_missing:
            missing_company_name_skip = True
            cf_if_status = SKIP_INSUFFICIENT_CDP
            if_pf_status = SKIP_INSUFFICIENT_CDP
            logging.info(
                f"🛡️ Bypassing Discovery movements for {domain} (Missing: {', '.join(_gate_missing)}; keeping SD/LD and leaving in CF for repick)."
            )

    if is_feed_rejected:
        logging.info(f"🛡️ Bypassing Discovery Actions for {domain} (Feed Check: {feed_check_result}).")
    elif missing_company_name_skip:
        pass
    elif not has_all_four_discovery_fields and not terminal_action_preview:
        logging.info(
            f"🛡️ Discovery Actions gated for {domain}: requires Industry ({bool(industry_funnel_id)}), "
            f"Feed ({bool(final_feed_name and final_feed_id and publish_funnel_id)}), "
            f"SD/LD ({is_valid_sd_ld(sr_sd, sr_ld)}), FeedCheck ({feed_check_result or 'empty'})."
        )
    elif mode not in ("phase2", "phase3"):
        terminal_action = classify_terminal_if_action(output_data_if)
        cf_terminal_set = {"DONE", "MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER", "SKIPPED_UNASSIGNABLE"}
        cf_st_upper = safe_str(cf_if_status).strip().upper()
        pf_st_upper = safe_str(if_pf_status).strip().upper()
        _needs_tracxn_write = (
            (cf_st_upper not in cf_terminal_set)
            or (pf_st_upper != "DONE" and bool(industry_funnel_id and publish_funnel_id))
            or is_row_hashtags_missing(row)
            or (bool(domain_profile_id) and is_valid_sd_ld(sr_sd, sr_ld))
        )
        token = None
        if _needs_tracxn_write:
            if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
                token = await TRACXN_CLIENT._acquire_token()
            elif 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
                token = await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()

        if cf_st_upper in cf_terminal_set:
            if cf_st_upper == "DONE":
                cf_if_status = "DONE"
            logging.info(f"Smart resume: CF->IF write API already resolved ({cf_if_status}) for {domain}")
        elif EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and output_data_if_validation and "Yes" not in output_data_if_validation:
            if source_funnel_id:
                cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, "MARKED_FOR_LATER", Wrong_Validation_COMMENT, token, session=session)
                cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                if cf_if_status == "TRUE":
                    cf_if_status = "MARKED_FOR_LATER"
                    tag_status_if = await ensure_domain_hashtags_with_retry(domain, Wrong_Validated_IF_Tag_Name, token=token, session=session)
                    print("Validation Came NO with Tag Status : ", tag_status_if)
        elif EXTRACTING_SHEET_NAME == IF_EXTRACTING_SHEET_NAME and output_data_if_validation == "Different IF Found":
            if source_funnel_id or industry_funnel_id:
                cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, industry_funnel_id, None, None, industry_funnel_id, "MARKED_FOR_LATER", Wrong_Validation_COMMENT, token, session=session)
                cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                if cf_if_status == "TRUE":
                    cf_if_status = "MARKED_FOR_LATER"
                    tag_status_if = await ensure_domain_hashtags_with_retry(domain, Wrong_Validated_Feed_Tag_Name, token=token, session=session)
        elif (
            (EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and "Yes" in output_data_if_validation)
            or (EXTRACTING_SHEET_NAME == IF_EXTRACTING_SHEET_NAME and output_data_if_validation != "Different IF Found")
            or (
                EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME
                and not industry_funnel_id
                and bool(terminal_action)
            )
        ):
            if source_funnel_id and industry_funnel_id:
                cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, industry_funnel_id, "MOVED_OUT", comment, token, session=session)
                cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                if cf_if_status == "TRUE":
                    cf_if_status = "DONE"
            elif source_funnel_id and not industry_funnel_id and terminal_action:
                cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, terminal_action, comment, token, session=session)
                cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                if cf_if_status == "TRUE":
                    cf_if_status = terminal_action
            else:
                # User directive: DO NOT SNOOZE unmapped/unresolved predictions.
                # Keep for retry when there are no more new domains to process.
                cf_if_status = "RETRY_UNMAPPED_IF"
                cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                logging.warning(f"Domain {domain} predicted IF '{output_data_if}' unmapped. Preserved as RETRY_UNMAPPED_IF (DO NOT SNOOZE).")

        # Associate Feed (theme-company-association) on Tracxn after CF->IF
        if final_feed_id and domain_profile_id and 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None and cf_if_status in ("DONE", "TRUE"):
            try:
                await TRACXN_CLIENT.associate_feed_to_company(session, domain_profile_id, final_feed_id)
            except Exception as _fa_err:
                logging.warning(f"Feed association warning for {domain}: {_fa_err}")

        #********************************************* Write API - Publish Funnel ************************************************

        if safe_str(if_pf_status).strip().upper() == "DONE":
            if_pf_status = "DONE"
            logging.info(f"Smart resume: IF->PF write API already completed for {domain}")
        elif industry_funnel_id and publish_funnel_id:
            if_pf_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, industry_funnel_id, None, None, publish_funnel_id, if_pf_action, comment, token, session=session, is_pf_move=True)
            if_pf_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
            if if_pf_status == "TRUE":
                if_pf_status = "DONE"

        #********************************************* Post-Movement Hashtags Sync (With Full Token Retries) *******************
        from fwd_engine.ai.prompt_store import resolve_feed_check_tag
        _cp_tags = cp_fc or (_RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else None)
        _fc_tag_cand = resolve_feed_check_tag(
            _cp_tags,
            final_feed_name,
            final_feed_id,
            feed_check_result,
        )
        _extra_tag_status: Dict[str, str] = {}
        tag_status_if, tag_status_pf, tag_status_discovery, _ = await sync_post_movement_hashtags_async(
            domain,
            cf_if_status,
            if_pf_status,
            tag_status_if,
            tag_status_pf,
            tag_status_discovery,
            industry_funnel_id=industry_funnel_id,
            output_data_if=output_data_if,
            token=token,
            session=session,
            feed_check_tag=_fc_tag_cand,
            existing_hashtags=(existing_bb_tags or existing_input_tags),
            extra_tag_status_out=_extra_tag_status,
        )
        _confirmed_extra_tags = (
            [_fc_tag_cand]
            if _fc_tag_cand and str(_extra_tag_status.get("feed_check_tag") or "").strip().upper() in ("YES", "TRUE")
            else None
        )

        combined_hashtags_list = merge_sr_and_discovery_hashtags(
            existing_bb_tags or existing_input_tags,
            sr_sd,
            sr_ld,
            cf_if_status,
            if_pf_status,
            tag_status_if=tag_status_if,
            tag_status_pf=tag_status_pf,
            tag_status_discovery=tag_status_discovery,
            is_low_webscrap=(not is_valid_sd_ld(sr_sd, sr_ld) and sr_sd in ("NO_DATA", "PARKED_LLM", "")),
            extra_hashtags=_confirmed_extra_tags,
        )
        if domain_profile_id and token and is_valid_sd_ld(sr_sd, sr_ld):
            await sync_sr_profile_descriptions_async(
                domain_profile_id,
                sr_sd,
                sr_ld,
                combined_hashtags_list,
                token,
                session=session,
            )
    else:
        combined_hashtags_list = merge_sr_and_discovery_hashtags(
            existing_bb_tags or existing_input_tags,
            sr_sd,
            sr_ld,
            cf_if_status,
            if_pf_status,
            tag_status_if=tag_status_if,
            tag_status_pf=tag_status_pf,
            tag_status_discovery=tag_status_discovery,
        )

    combined_hashtags_str = ", ".join(combined_hashtags_list)

    # inbetween_sheet.update_acell("B7", dstart + i) #Save point for next execution.

    #******************************************** Prepare Output ******************************************************************


    output_data = [final_raw_data, base_prompt_for_summery, summary_status, output_data_summery, base_prompt_for_if,
                    input_data_for_if, output_data_if, output_data_if_name, output_data_if_id,
                    input_sumry_for_if_validation, base_prompt_for_if_validation, input_data_for_if_validation,
                    output_data_if_validation, input_sumry_for_feed, base_prompt_for_feed, input_data_for_feed,
                    output_data_feed, final_feed_name, final_feed_id, final_pub_funnel_name, final_pub_funnel_id,cf_if_status, cf_if_time, if_pf_status, if_pf_time, tag_status_if, tag_status_pf, tag_status_discovery, summary_input_Token, summary_thought_Token, summary_cache_Token, summary_output_Token, summary_total_Token, summary_llm_model, output_data_if_input_Token, output_data_if_thought_Token, output_data_if_cache_Token, output_data_if_output_Token, output_data_if_total_Token, output_data_if_llm_model, validation_if_input_Token, validation_if_thought_Token, validation_if_cache_Token, validation_if_output_Token, validation_if_total_Token, validation_if_llm_model, output_data_feed_input_Token, output_data_feed_thought_Token, output_data_feed_cache_Token, output_data_feed_output_Token, output_data_feed_total_Token, output_data_feed_llm_model, col_ak_input, sr_sd, sr_ld, combined_hashtags_str, feed_check_result]
    # if EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME :

    #     output_data = [final_raw_data, base_prompt_for_summery, input_data_summery, output_data_summery, base_prompt_for_if,
    #                     input_data_for_if, output_data_if, output_data_if_name, output_data_if_id,
    #                     input_sumry_for_if_validation, base_prompt_for_if_validation, input_data_for_if_validation,
    #                     output_data_if_validation, input_sumry_for_feed, base_prompt_for_feed, input_data_for_feed,
    #                     output_data_feed, final_feed_name, final_feed_id, final_pub_funnel_name, final_pub_funnel_id,cf_if_status, cf_if_time, if_pf_status, if_pf_time, tag_status_if, tag_status_pf]


    #     final_map[domain] = [final_raw_data, base_prompt_for_summery, input_data_summery, output_data_summery, base_prompt_for_if,
    #                     input_data_for_if, output_data_if, output_data_if_name, output_data_if_id,
    #                     input_sumry_for_if_validation, base_prompt_for_if_validation, input_data_for_if_validation,
    #                     output_data_if_validation, input_sumry_for_feed, base_prompt_for_feed, input_data_for_feed,
    #                     output_data_feed, final_feed_name, final_feed_id, final_pub_funnel_name, final_pub_funnel_id, "", "",
    #                     "", cf_if_status, cf_if_time, if_pf_status, if_pf_time, tag_status_if, tag_status_pf]
        
    # elif EXTRACTING_SHEET_NAME == IF_EXTRACTING_SHEET_NAME :

    #     output_data = [final_raw_data, base_prompt_for_summery, input_data_summery, output_data_summery, 
    #                    base_prompt_for_if,input_data_for_if, output_data_if, output_data_if_name, output_data_if_id,
    #                     input_sumry_for_if_validation, base_prompt_for_if_validation, input_data_for_if_validation,                       output_data_if_validation, 
    #                     input_sumry_for_feed, base_prompt_for_feed, input_data_for_feed,
    #                     output_data_feed, final_feed_name, final_feed_id, final_pub_funnel_name, final_pub_funnel_id,
    #                     cf_if_status, cf_if_time, if_pf_status, if_pf_time, tag_status_if, tag_status_pf]


    #     final_map[domain] = [final_raw_data, base_prompt_for_summery, input_data_summery, output_data_summery, base_prompt_for_if,
    #                     input_data_for_if, output_data_if, output_data_if_name, output_data_if_id,
    #                     input_sumry_for_if_validation, base_prompt_for_if_validation, input_data_for_if_validation,
    #                     output_data_if_validation, input_sumry_for_feed, base_prompt_for_feed, input_data_for_feed,
    #                     output_data_feed, final_feed_name, final_feed_id, final_pub_funnel_name, final_pub_funnel_id, "", "",
    #                     "", cf_if_status, cf_if_time, if_pf_status, if_pf_time, tag_status_if, tag_status_pf]

    
    return output_data




#**************************************************************************************************
def get_scraping_strategy() -> str:
    """
    Returns active scraping strategy:
      - 'tc_first' (default): Tech Crawler primary with revamped Local Waterfall fallback.
      - 'local_first': Local Waterfall primary with targeted Tech Crawler fallback on < 400 chars.
    """
    raw = str(os.getenv("SCRAPING_STRATEGY", "tc_first") or "tc_first").strip().lower()
    return "local_first" if raw in ("local_first", "waterfall_first", "hybrid") else "tc_first"


def get_waterfall_max_subpages() -> int:
    """Maximum internal subpages scraped per domain by Local Waterfall (default 18)."""
    try:
        return max(0, int(os.getenv("WATERFALL_MAX_SUBPAGES", "18")))
    except Exception:
        return 18


def get_tc_max_internal_pages() -> int:
    """Maximum internal pages submitted to Tech Crawler per domain (default 18: covers all required pages)."""
    try:
        return max(0, int(os.getenv("TC_MAX_INTERNAL_PAGES", "18")))
    except Exception:
        return 18


def is_tc_single_check_mode() -> bool:
    """
    When True (default): Day-T checks pre-crawled TC jobs strictly ONCE at startup.
    Any job still PROCESSING or FAILED (and any Day-T domain without a pre-crawled Job ID)
    immediately falls back to revamped WaterfallScraper — zero 15-min/3-hr polling loops
    and zero 30-min TC recheck loops. Set TC_SINGLE_CHECK_MODE=false to restore legacy polling.
    """
    return str(os.getenv("TC_SINGLE_CHECK_MODE", "true") or "true").strip().lower() in ("true", "1", "yes")


def is_tc_homepage_only() -> bool:
    """
    When True (default): Tech Crawler receives strictly 1 homepage job per live domain
    during Day T-1 Advance Pre-Crawl; all internal sub-pages (up to WATERFALL_MAX_SUBPAGES=18)
    are scraped locally by WaterfallScraper. Set TC_HOMEPAGE_ONLY=false to restore multi-page TC.
    """
    return str(os.getenv("TC_HOMEPAGE_ONLY", "true") or "true").strip().lower() in ("true", "1", "yes")


_PERMANENT_TC_DNS_MARKERS = (
    "INITIAL_TCP_PRECHECK_DNS_FAILED",
    "ERR_NAME_NOT_RESOLVED",
    "NO SUCH HOST",
    "NO_SUCH_HOST",
    "DNS_FAILED",
    "NXDOMAIN",
    "NAME OR SERVICE NOT KNOWN",
    "NODENAME NOR SERVNAME",
)


def is_permanent_tc_dns_error(error_code: str, error_reason: str) -> bool:
    """Returns True when Tech Crawler already confirmed permanent DNS resolution failure."""
    combined = f"{error_code or ''} {error_reason or ''}".upper()
    if not combined.strip():
        return False
    return any(marker in combined for marker in _PERMANENT_TC_DNS_MARKERS)


async def _handle_redirection_with_create(
    row_data: list,
    old_domain: str,
    dest_url: str,
    row_num: int,
    client: Any,
    sheet_id: str,
    sheet_name: str,
    write_to_sheet: bool,
) -> Optional[Tuple[str, List[str]]]:
    """
    Export redirecting record to Redirecting Sheet, check if primary domain exists on Tracxn,
    and if missing create it on Tracxn and rewrite Cols A..Q (`row_data[:17]`) in-place.
    Returns `(new_domain, row_data[:17])` when created & switched, else `None`.
    """
    fg_name = safe_str(row_data[3]).strip() if len(row_data) > 3 else ""
    sf_name = safe_str(row_data[5]).strip() if len(row_data) > 5 else ""
    dpid_r = safe_str(row_data[10]).strip() if len(row_data) > 10 else ""

    new_dom, new_dp_id, was_created = "", "", False
    try:
        new_dom, new_dp_id, was_created = await asyncio.to_thread(
            resolve_or_create_primary_domain, dest_url
        )
    except Exception as cre_err:
        logging.warning(f"Primary domain create check warning for {dest_url}: {cre_err}")

    try:
        await asyncio.to_thread(
            enqueue_redirecting_domain,
            {
                "filter_group_name": fg_name,
                "sub_filter_name": sf_name,
                "primary_domain": dest_url,
                "primary_profile_id": new_dp_id,
                "redirecting_domain": old_domain,
                "redirecting_profile_id": dpid_r,
            },
        )
    except Exception as red_err:
        logging.warning(f"Redirecting sheet export warning for {old_domain}: {red_err}")

    if not (was_created and new_dom and new_dp_id):
        return None

    cf_fid = (
        getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id())
        if ("TRACXN_CLIENT" in globals() and TRACXN_CLIENT is not None)
        else get_central_funnel_id()
    )
    while len(row_data) < TOTAL_SCHEMA_COLUMNS:
        row_data.append("")
    for idx_clr in range(len(row_data)):
        row_data[idx_clr] = ""
    row_data[0] = new_dom
    row_data[1] = "CENTRAL FUNNEL"
    row_data[2] = cf_fid
    row_data[7] = "REDIRECTED_NEW_DOMAIN"
    row_data[10] = new_dp_id
    input_17 = list(row_data[:17])
    if write_to_sheet:
        await write_sheet_data(client, sheet_id, sheet_name, [input_17], row_num, 1)
    logging.info(f"🆕 Created primary domain {new_dom} ({new_dp_id}) on Tracxn; switching row {row_num} from {old_domain} to process it.")
    return new_dom, input_17


def should_fallback_to_waterfall_after_tc(
    home_body: str,
    tc_status: str,
    tc_job_id: str,
    waterfall_only_today: bool,
    tc_timed_out: bool = False,
    single_check_mode: Optional[bool] = None,
) -> bool:
    """
    Decide whether Phase 1 should fall back to WaterfallScraper after Tech Crawler.
    - In TC_SINGLE_CHECK_MODE (default True): if TC did not already deliver >= 400 chars
      on the single check (even if still PROCESSING), immediately fall back to WaterfallScraper.
    - In legacy rollback mode (TC_SINGLE_CHECK_MODE=false): when Tech Crawler jobs are actively
      PROCESSING (< 3 hours old), defer to TC polling instead of double-scraping.
    """
    if home_body and len(str(home_body).strip()) >= 400:
        return False
    scm = is_tc_single_check_mode() if single_check_mode is None else bool(single_check_mode)
    if scm:
        return True
    if waterfall_only_today:
        return True
    if tc_timed_out:
        return True
    status_lines = [s.strip().upper() for s in str(tc_status or "").splitlines() if s.strip()]
    if tc_job_id and status_lines and any(st == "PROCESSING" for st in status_lines):
        return False
    return True


async def recover_partial_tc_failures_with_waterfall(
    session,
    domain: str,
    agg: dict,
    waterfall_scraper=None,
    wf_semaphore=None,
) -> dict:
    """
    Retries failed Tech Crawler sibling pages with WaterfallScraper once ALL TC jobs
    for a domain are terminal (`all_terminal=True`), merging recovered page text and HTML
    with TC's successful pages for SD/LD generation and CDP extraction.
    - Keeps original newline-aligned `tc_status` lines unchanged.
    - Annotates `tc_signals` with `WATERFALL_PARTIAL_<recovered>/<failed>`.
    - If a failed job has no known URL, falls back to `scrape_domain()` merge.
    """
    if not isinstance(agg, dict):
        return agg
    if not agg.get("all_terminal") or not agg.get("any_success"):
        return agg

    failed_urls = [u for u in (agg.get("failed_urls") or []) if str(u or "").strip()]
    has_unknown = bool(agg.get("has_unknown_failed_url"))
    if not failed_urls and not has_unknown:
        return agg

    from fwd_engine.scraping.waterfall_scraper import merge_html_sections, merge_page_sections

    wf = waterfall_scraper or WaterfallScraper()
    sem = wf_semaphore or get_waterfall_semaphore()

    wf_text = ""
    wf_html = ""
    note = ""
    async with sem:
        if failed_urls:
            wf_text, wf_html, wf_method = await wf.scrape_urls(session, failed_urls)
            m_cnt = wf_method.split("(")[-1].rstrip(")") if "(" in wf_method else f"0/{len(failed_urls)}"
            note = f"WATERFALL_PARTIAL_{m_cnt}"
        if has_unknown and not wf_text:
            dom_text, dom_method = await wf.scrape_domain(session, domain)
            if dom_text and len(dom_text.strip()) >= 50:
                wf_text = dom_text
                wf_html = getattr(wf, "last_html", "") or ""
                note = f"WATERFALL_PARTIAL_{dom_method}"
            elif not note:
                note = f"WATERFALL_PARTIAL_FAILED_{dom_method}"

    merged_md = merge_page_sections(agg.get("aggregated_markdown") or "", wf_text) if wf_text else (agg.get("aggregated_markdown") or "")
    merged_html = merge_html_sections(agg.get("aggregated_html") or "", wf_html) if wf_html else (agg.get("aggregated_html") or "")

    out = dict(agg)
    out["aggregated_markdown"] = merged_md
    out["aggregated_html"] = merged_html
    if note:
        existing_sig = str(out.get("tc_signals") or out.get("signals") or "").strip()
        new_sig = f"{existing_sig}\n{note}".strip() if existing_sig else note
        out["tc_signals"] = new_sig
        out["signals"] = new_sig
    if wf_text:
        logging.info(
            f"🌊 [Partial TC Recovery] {domain}: merged Waterfall pages ({note}) "
            f"-> {len(merged_md)} chars total for SD/LD."
        )
    return out


async def enrich_single_tc_job_with_subpages(
    session,
    domain: str,
    agg: dict,
    waterfall_scraper=None,
    wf_semaphore=None,
    max_subpages: Optional[int] = None,
) -> dict:
    """
    Post-TC subpage follow-up for 1-JID SUCCESS domains (e.g. JS-rendered SPAs where
    the pre-TC HTTP probe found 0 links). Extracts internal links from TC's rendered
    HTML/markdown across all languages, scrapes them via WaterfallScraper, merges
    them into aggregated_markdown/aggregated_html, and marks tc_signals with
    SUBPAGES_MERGED_<recovered>/<total> so it never loops on resume.
    """
    if not isinstance(agg, dict):
        return agg
    if int(agg.get("total_jobs") or 0) != 1 or not agg.get("all_terminal") or not agg.get("any_success"):
        return agg
    existing_sig = str(agg.get("tc_signals") or agg.get("signals") or "").strip()
    if "SUBPAGES_MERGED" in existing_sig.upper() or "WATERFALL_" in existing_sig.upper():
        return agg

    base_url = str(agg.get("tc_final_url") or agg.get("final_url") or f"https://{domain}").strip()
    if not base_url.startswith(("http://", "https://")):
        base_url = f"https://{base_url}"

    limit = max_subpages if max_subpages is not None else get_waterfall_max_subpages()
    if limit <= 0:
        return agg

    from fwd_engine.scraping.waterfall_scraper import (
        clean_html_to_text,
        extract_internal_urls_from_markdown,
        merge_html_sections,
        merge_page_sections,
        select_priority_internal_urls,
    )

    sub_urls = []
    agg_html = str(agg.get("aggregated_html") or "")
    if agg_html:
        try:
            _, inner_links = await asyncio.to_thread(clean_html_to_text, agg_html, base_url)
            sub_urls = select_priority_internal_urls(inner_links, base_url, max_pages=limit)
        except Exception:
            sub_urls = []
    if not sub_urls:
        agg_md = str(agg.get("aggregated_markdown") or "")
        if agg_md:
            sub_urls = extract_internal_urls_from_markdown(agg_md, base_url, max_pages=limit)

    if not sub_urls:
        return agg

    wf = waterfall_scraper or WaterfallScraper()
    sem = wf_semaphore or get_waterfall_semaphore()
    async with sem:
        wf_text, wf_html, wf_method = await wf.scrape_urls(
            session,
            sub_urls,
            max_concurrency=3,
            http_only=True,
            per_url_timeout=15.0,
        )

    m_cnt = wf_method.split("(")[-1].rstrip(")") if "(" in wf_method else f"0/{len(sub_urls)}"
    note = f"SUBPAGES_MERGED_{m_cnt}"

    out = dict(agg)
    if wf_text:
        out["aggregated_markdown"] = merge_page_sections(out.get("aggregated_markdown") or "", wf_text)
        out["aggregated_html"] = merge_html_sections(out.get("aggregated_html") or "", wf_html)
        logging.info(
            f"🌍 [Post-TC Subpages] {domain}: {note} -> {len(out['aggregated_markdown'])} chars total for SD/LD."
        )
    new_sig = f"{existing_sig}\n{note}".strip() if existing_sig else note
    out["tc_signals"] = new_sig
    out["signals"] = new_sig
    return out


async def Integrated_Process_domain(
    session, domain, row, client, semaphore, rowData, SHEET_ID, 
    EXTRACTING_SHEET_NAME, cache_id_IF_Prediction, token_IF_Prediction, 
    date_IF_Prediction, status_IF_Prediction, exp_date_IF_Prediction, 
    config_funnel_prompt, config_funnel_id_prompt, config_funnel_name_prompt, 
    config_funnel_name_Feed_Cached_prompt, config_funnel_name_Feed_Cached_API_Token, 
    config_funnel_name_Feed_Cached_Model, config_funnel_name_Feed_Cached_Gen_Date, 
    config_funnel_name_Feed_Cached_Final_Status, token_rotator,
    created_timestamp=None,
    mode="full",
    write_to_sheet=True,
    precomputed_summary=None,
    force_rescrape=False
):
    async with semaphore:
        try:
            # Safe index check to prevent IndexError if rowData is shorter than expected
            if len(rowData) < TOTAL_SCHEMA_COLUMNS:
                rowData = rowData + [""] * (TOTAL_SCHEMA_COLUMNS - len(rowData))

            if is_5am_ist_cutoff() or is_pre_cutoff_window():
                if is_5am_ist_cutoff():
                    logging.warning(f"⏰ 12:00 AM IST cutoff reached before processing {domain}. Halting.")
                    return None
                if force_rescrape:
                    logging.info(f"⏰ [23:00 IST Scraping Cutoff] Skipping Tier-2 rescrape for {domain}.")
                    return None
                # After 23:00 IST, allow ONLY already-scraped rows (or rows with existing SD/LD) to pass through to predictions/writes
                _c_pre = LOCAL_CACHE.get_record(domain) if 'LOCAL_CACHE' in globals() else None
                _raw_pre = safe_str((_c_pre or {}).get("scrappingBeautySoup")).strip()
                _sd_pre = safe_str((rowData[COL_SD] if len(rowData) > COL_SD else "") or (_c_pre or {}).get("sr_sd")).strip()
                _ld_pre = safe_str((rowData[COL_LD] if len(rowData) > COL_LD else "") or (_c_pre or {}).get("sr_ld")).strip()
                _has_pre_sum = bool(precomputed_summary) or is_valid_sd_ld(_sd_pre, _ld_pre)
                if len(_raw_pre) < 50 and not _has_pre_sum:
                    logging.info(f"⏰ [23:00 IST Scraping Cutoff] Skipping unscraped domain {domain}.")
                    return None

            # 0. Local CSV Redundancy Cache Hydration & Direct Write Check
            if not force_rescrape:
                rowData, can_direct_write = LOCAL_CACHE.hydrate_row_from_cache(domain, rowData)
            else:
                can_direct_write = False
            if can_direct_write and mode == "full":
                logging.info(f"✨ [Local CSV Cache Hit] {domain} is fully completed in local cache and missing in sheet. Writing directly to sheet!")
                full_62 = LOCAL_CACHE.build_57col_write_row(domain, rowData)
                write_data = full_62[17:]
                write_start_col = 18
                if write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [write_data], row, write_start_col)
                c_hit = LOCAL_CACHE.get_record(domain) or {}
                return {
                    "tc_status": "SUCCESS",
                    "domain": domain,
                    "row": row,
                    "tc_job_id": str(c_hit.get("tc_job_id") or ""),
                    "rowData": rowData,
                    "write_data": write_data,
                    "start_col": write_start_col
                }

            c_rec_ip = LOCAL_CACHE.get_record(domain) if 'LOCAL_CACHE' in globals() else None
            c_rec_ip = c_rec_ip if isinstance(c_rec_ip, dict) else {}
            engineClearedStatus = safe_str(rowData[COL_CRAWLING_STATUS] or c_rec_ip.get("engineClearedStatus"))
            tc_job_id = safe_str(rowData[COL_TC_JOB_ID] or c_rec_ip.get("tc_job_id"))
            tc_job_gen_time = safe_str(rowData[COL_TC_TIMESTAMP] or c_rec_ip.get("tc_job_gen_time"))
            tc_status = safe_str(rowData[COL_TC_STATUS] or c_rec_ip.get("tc_status"))
            tc_final_url = safe_str(rowData[COL_TC_FINAL_URL] or c_rec_ip.get("tc_final_url"))
            tc_s3_html = safe_str(rowData[COL_TC_S3_HTML] or c_rec_ip.get("tc_s3_html"))
            tc_s3_markdown = safe_str(rowData[COL_TC_S3_MARKDOWN] or c_rec_ip.get("tc_s3_markdown"))
            tc_http_status = safe_str(rowData[COL_TC_HTTP_STATUS] or c_rec_ip.get("tc_http_status"))
            tc_signals = safe_str(rowData[COL_TC_SIGNALS] or c_rec_ip.get("tc_signals"))
            tc_done_ts_val = safe_str(rowData[COL_TC_DONE_TIMESTAMP] or c_rec_ip.get("tc_completed_time"))
            tc_done_url_val = safe_str(rowData[COL_TC_DONE_URL] or c_rec_ip.get("tc_url") or tc_final_url)
            scrappingBeautySoup = safe_str(c_rec_ip.get("scrappingBeautySoup"))
            tc_raw_html = safe_str(c_rec_ip.get("tc_raw_html"))
            tc_error_code = safe_str((rowData[COL_ERROR_CODE] if len(rowData) > COL_ERROR_CODE else "") or c_rec_ip.get("tc_error_code"))
            tc_error_reason = safe_str((rowData[COL_ERROR_REASON] if len(rowData) > COL_ERROR_REASON else "") or c_rec_ip.get("tc_error_reason"))

            if created_timestamp is None and tc_job_gen_time:
                try:
                    created_timestamp = datetime.datetime.strptime(tc_job_gen_time.splitlines()[0].strip(), "%d/%b/%Y %H:%M:%S").timestamp()
                except Exception:
                    created_timestamp = time.time()
            elif created_timestamp is None:
                created_timestamp = time.time()
            home_body = ""
            wf_raw_html = ""
            redirected_input_row_17: Optional[List[str]] = None
            row_is_p0 = is_p0_payload(rowData)

            async def _apply_non_p0_snooze_if_needed(days: str, reason_msg: str) -> str:
                if row_is_p0 or os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").lower() != "true":
                    return ""
                dpid_s = safe_str(rowData[10]).strip() if len(rowData) > 10 else ""
                if not dpid_s or 'TRACXN_CLIENT' not in globals() or TRACXN_CLIENT is None:
                    return ""
                src_fid = safe_str(rowData[2]).strip() if len(rowData) > 2 else ""
                if not src_fid or src_fid == "-":
                    src_fid = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id())
                fg_id = safe_str(rowData[4]).strip() if len(rowData) > 4 else ""
                f_id = safe_str(rowData[6]).strip() if len(rowData) > 6 else ""
                try:
                    tok_s = await TRACXN_CLIENT._acquire_token()
                    res_s = await TRACXN_CLIENT.snooze_domain_safe(
                        session, dpid_s, src_fid, fg_id, f_id, reason_msg, token=tok_s, snooze_days=str(days)
                    )
                    res_up = str(res_s).strip().upper()
                    if res_up in ("YES", "TRUE"):
                        return "SNOOZED"
                    if res_up == "UNASSIGNABLE":
                        return "SKIPPED_UNASSIGNABLE"
                except Exception as sn_err:
                    logging.warning(f"Snooze ({days}d) warning for {domain}: {sn_err}")
                return ""

            existing_raw_data = "" if force_rescrape else safe_str(c_rec_ip.get("scrappingBeautySoup")).strip()
            existing_sum_st = safe_str(c_rec_ip.get("summary_status")).strip().upper()
            existing_sd_ip = safe_str((rowData[COL_SD] if len(rowData) > COL_SD else "") or c_rec_ip.get("sr_sd")).strip()
            existing_ld_ip = safe_str((rowData[COL_LD] if len(rowData) > COL_LD else "") or c_rec_ip.get("sr_ld") or c_rec_ip.get("output_data_summery")).strip()
            has_existing_sd_ld = bool(
                (isinstance(precomputed_summary, dict) and safe_str(precomputed_summary.get("ld") or precomputed_summary.get("summary")).strip())
                or (isinstance(precomputed_summary, str) and len(precomputed_summary.strip()) > 10)
                or is_valid_sd_ld(existing_sd_ip, existing_ld_ip)
            )
            if not force_rescrape and existing_sum_st in ("NO_CONTENT", "FAILED_NO_CONTENT") and not has_existing_sd_ld:
                logging.info(f"Skipping {domain} (already terminal {existing_sum_st}; avoiding redundant Waterfall rescrape).")
                return {
                    "tc_status": tc_status or "FAILED",
                    "domain": domain,
                    "row": row,
                    "tc_job_id": tc_job_id,
                    "summary_status": existing_sum_st,
                    "summary": "",
                    "rowData": rowData,
                }
            if not force_rescrape and existing_raw_data and len(existing_raw_data) >= 50 and existing_raw_data != "['Website is not working.']":
                home_body = existing_raw_data
                scrappingBeautySoup = existing_raw_data
                status_code = ""
            elif not force_rescrape and has_existing_sd_ld:
                # Heavy raw blob may have been evicted from RAM after SD/LD succeeded; never re-scrape website on resume!
                fallback_ld = existing_ld_ip or (
                    safe_str(precomputed_summary.get("ld") or precomputed_summary.get("summary")).strip()
                    if isinstance(precomputed_summary, dict)
                    else safe_str(precomputed_summary).strip()
                )
                home_body = fallback_ld
                scrappingBeautySoup = fallback_ld
                status_code = ""
            elif force_rescrape:
                # Tier 2 Priority Waterfall Re-Scrape Recovery: bypass Tech Crawler & stale cache flags, go straight to Waterfall
                engineClearedStatus = ""
                tc_job_id = ""
                tc_error_code = ""
                tc_error_reason = ""
                home_body = ""
                scrappingBeautySoup = ""
                status_code = ""
            elif engineClearedStatus.strip().upper() in TERMINAL_SKIP_STATUSES:
                cls_up = engineClearedStatus.strip().upper()
                logging.info(f"Skipping {domain} (already marked {cls_up}).")
                snooze_st = ""
                if cls_up == "PARKED":
                    snooze_st = await _apply_non_p0_snooze_if_needed("90", "Domain is parked - snoozed for 90 days")
                elif cls_up == "NOT WORKING":
                    snooze_st = await _apply_non_p0_snooze_if_needed("90", "Website is not working - snoozed for 90 days")
                if snooze_st and write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[snooze_st, datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")]], row, COL_WRITE_API_STATUS + 1)
                return {
                    "tc_status": "SKIPPED",
                    "domain": domain,
                    "row": row,
                    "summary_status": "",
                    "summary": "",
                    "rowData": rowData,
                    "write_data": [cls_up],
                    "start_col": COL_CRAWLING_STATUS + 1,
                }
            elif not is_tc_single_check_mode() and not tc_job_id and tc_status.strip().upper() not in ("SUCCESS", "FAILED") and domain:
                cls_status, cls_reason, cls_final_url = await classify_website(domain, session=session)
                engineClearedStatus = cls_status
                if cls_status in TERMINAL_SKIP_STATUSES:
                    switched_res = None
                    if cls_status == "REDIRECTION" and cls_final_url:
                        switched_res = await _handle_redirection_with_create(
                            rowData, domain, cls_final_url, row, client, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet
                        )
                    if switched_res:
                        domain, redirected_input_row_17 = switched_res
                        row_is_p0 = False
                        engineClearedStatus = ""
                        tc_job_id = tc_job_gen_time = tc_status = tc_final_url = ""
                        tc_s3_html = tc_s3_markdown = tc_http_status = tc_signals = ""
                        tc_done_ts_val = tc_done_url_val = tc_error_code = tc_error_reason = ""
                        home_body = wf_raw_html = scrappingBeautySoup = tc_raw_html = ""
                        created_timestamp = time.time()
                    else:
                        logging.info(f"Pre-scrape classification for {domain}: {cls_status} ({cls_reason}). Skipping TC/Waterfall and downstream processing.")
                        snooze_st = ""
                        if cls_status == "PARKED":
                            snooze_st = await _apply_non_p0_snooze_if_needed("90", f"Domain is parked ({cls_reason}) - snoozed for 90 days")
                        elif cls_status == "NOT WORKING":
                            snooze_st = await _apply_non_p0_snooze_if_needed("90", f"Website is not working ({cls_reason}) - snoozed for 90 days")
                        man_team_pre = "Discovery - Manual" if (row_is_p0 and cls_status in ("PARKED", "NOT WORKING")) else ""
                        LOCAL_CACHE.save_record(domain, {
                            "engineClearedStatus": cls_status,
                            "tc_final_url": cls_final_url,
                            "cf_if_status": snooze_st,
                            "manual_team": man_team_pre,
                            "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                        })
                        if write_to_sheet:
                            await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[cls_status]], row, COL_CRAWLING_STATUS + 1)
                            if snooze_st:
                                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[snooze_st, datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")]], row, COL_WRITE_API_STATUS + 1)
                            if man_team_pre:
                                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[man_team_pre]], row, COL_MANUAL_WORK + 1)
                        return {
                            "tc_status": "SKIPPED",
                            "domain": domain,
                            "row": row,
                            "summary_status": "",
                            "summary": "",
                            "rowData": rowData,
                            "write_data": [cls_status],
                            "start_col": COL_CRAWLING_STATUS + 1,
                        }
            wf_only_mode = is_waterfall_only_today(_SHEET_DIR)
            if force_rescrape:
                # Tier 2 Priority Waterfall Re-Scrape Recovery: skip TC & stale S3 pointers, go straight to WaterfallScraper
                wf_only_mode = True
                tc_s3_markdown = ""
                tc_s3_html = ""
            scraping_strategy = get_scraping_strategy()
            just_generated_tc = False
            local_first_attempted = False
            if not home_body and engineClearedStatus.strip().upper() not in TERMINAL_SKIP_STATUSES:
              if not wf_only_mode and scraping_strategy == "local_first" and not tc_job_id and not (tc_error_code or tc_error_reason):
                # Local-First Hybrid Mode (opt-in via SCRAPING_STRATEGY=local_first):
                # Scrape locally first; escalate to Tech Crawler ONLY if < 400 chars on a live non-parked/non-redirecting site.
                local_first_attempted = True
                wf_local = WaterfallScraper()
                wf_sem_lf = get_waterfall_semaphore()
                async with wf_sem_lf:
                    lf_body, lf_method = await wf_local.scrape_domain(
                        session, domain, max_subpages=get_waterfall_max_subpages()
                    )
                lf_html = getattr(wf_local, "last_html", "") or ""
                lf_m_up = str(lf_method or "").strip().upper()
                if lf_m_up == "REDIRECTING":
                    dest_lf = getattr(wf_local, "last_final_url", "") or ""
                    switched_lf = await _handle_redirection_with_create(
                        rowData, domain, dest_lf, row, client, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet
                    ) if dest_lf else None
                    if switched_lf:
                        domain, redirected_input_row_17 = switched_lf
                        row_is_p0 = False
                        local_first_attempted = False
                    else:
                        LOCAL_CACHE.save_record(domain, {
                            "engineClearedStatus": "REDIRECTION",
                            "tc_status": "REDIRECTION",
                            "tc_final_url": dest_lf,
                            "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                        })
                        return {
                            "tc_status": "SKIPPED",
                            "domain": domain,
                            "row": row,
                            "summary_status": "",
                            "summary": "",
                            "rowData": rowData,
                            "write_data": ["REDIRECTION"],
                            "start_col": COL_CRAWLING_STATUS + 1,
                        }
                elif lf_m_up in ("FAILED_DNS", "PARKED_DOMAIN"):
                    term_cls_lf = "PARKED" if lf_m_up == "PARKED_DOMAIN" else "NOT WORKING"
                    snooze_lf = await _apply_non_p0_snooze_if_needed("90", f"Website {term_cls_lf.lower()} ({lf_m_up}) - snoozed for 90 days")
                    man_lf = "Discovery - Manual" if row_is_p0 else ""
                    LOCAL_CACHE.save_record(domain, {
                        "engineClearedStatus": term_cls_lf,
                        "tc_status": "FAILED",
                        "tc_signals": f"WATERFALL_FAILED_{lf_m_up}",
                        "summary_status": "NO_CONTENT",
                        "cf_if_status": snooze_lf,
                        "manual_team": man_lf,
                        "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                    })
                    return {
                        "tc_status": "FAILED",
                        "domain": domain,
                        "row": row,
                        "tc_job_id": tc_job_id,
                        "summary_status": "NO_CONTENT",
                        "summary": "",
                        "rowData": rowData,
                        "write_data": [term_cls_lf],
                        "start_col": COL_CRAWLING_STATUS + 1,
                    }
                elif lf_body and len(lf_body.strip()) >= 400:
                    home_body = lf_body
                    scrappingBeautySoup = lf_body
                    if lf_html:
                        tc_raw_html = lf_html
                    tc_status = f"SUCCESS: {len(scrappingBeautySoup)}"
                    _lf_pages = max(1, int(getattr(wf_local, "last_pages_scraped", 1) or 1))
                    tc_signals = f"WATERFALL_{lf_method} ({_lf_pages}p)"
                    tc_error_code = ""
                    tc_error_reason = ""
                    logging.info(f"⚡ [Local-First] Scraped {domain} via {lf_method} ({len(home_body)} chars, 0 TC calls)")

            if not home_body and engineClearedStatus.strip().upper() not in TERMINAL_SKIP_STATUSES:
              if wf_only_mode:
                # Today-only legacy carryover mode: reuse existing S3 scraped content if already available,
                # skip ALL Tech Crawler job generation/polling, and fall directly into Waterfall Scraper.
                if tc_s3_markdown and str(tc_s3_markdown).strip().startswith("http"):
                  try:
                    async with session.get(str(tc_s3_markdown).strip().splitlines()[0], timeout=aiohttp.ClientTimeout(total=20), ssl=False) as s3r:
                      if s3r.status == 200:
                        s3_md_txt = await s3r.text(errors="replace")
                        if s3_md_txt and len(s3_md_txt.strip()) >= 100:
                          home_body = s3_md_txt
                          scrappingBeautySoup = s3_md_txt
                  except Exception as s3e:
                    logging.debug(f"Legacy S3 markdown hydrate notice for {domain}: {s3e}")
                if not tc_raw_html and tc_s3_html and str(tc_s3_html).strip().startswith("http"):
                  try:
                    async with session.get(str(tc_s3_html).strip().splitlines()[0], timeout=aiohttp.ClientTimeout(total=20), ssl=False) as s3h:
                      if s3h.status == 200:
                        tc_raw_html = await s3h.text(errors="replace")
                  except Exception:
                    pass
                if not home_body:
                  logging.info(f"🌊 [Waterfall-Only Today] Skipping Tech Crawler for {domain}; routing directly to Waterfall Scraper.")
                tc_client = None
              elif tc_error_code or tc_error_reason:
                if is_permanent_tc_dns_error(tc_error_code, tc_error_reason):
                    logging.info(
                        f"Fast-failing permanent TC DNS error for {domain} ({tc_error_code}: {tc_error_reason}); "
                        "skipping Waterfall Scraper and marking NOT WORKING."
                    )
                    snooze_dns = await _apply_non_p0_snooze_if_needed("90", f"Website DNS failed ({tc_error_reason}) - snoozed for 90 days")
                    man_dns = "Discovery - Manual" if row_is_p0 else ""
                    LOCAL_CACHE.save_record(domain, {
                        "engineClearedStatus": "NOT WORKING",
                        "tc_status": "FAILED",
                        "tc_error_code": tc_error_code,
                        "tc_error_reason": tc_error_reason,
                        "summary_status": "NO_CONTENT",
                        "cf_if_status": snooze_dns,
                        "manual_team": man_dns,
                        "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                    })
                    if write_to_sheet:
                        await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [["NOT WORKING"]], row, COL_CRAWLING_STATUS + 1)
                        if snooze_dns:
                            await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[snooze_dns, datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")]], row, COL_WRITE_API_STATUS + 1)
                        if man_dns:
                            await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[man_dns]], row, COL_MANUAL_WORK + 1)
                    return {
                        "tc_status": "FAILED",
                        "domain": domain,
                        "row": row,
                        "tc_job_id": tc_job_id,
                        "summary_status": "NO_CONTENT",
                        "summary": "",
                        "rowData": rowData,
                        "write_data": ["NOT WORKING"],
                        "start_col": COL_CRAWLING_STATUS + 1,
                    }
                logging.info(f"Skipping TC network check for {domain} (TC Error {tc_error_code}: {tc_error_reason} in Col AF/AG). Proceeding directly to Waterfall Scraper.")
                tc_client = None
              else:
                tc_client = TechCrawlerClient(token_rotator=TRACXN_KEY_MANAGER) if 'TRACXN_KEY_MANAGER' in globals() else TechCrawlerClient(token=Tracxn_API_Token)

                # 1. Generate Job IDs if missing (ONLY in legacy polling mode; in TC_SINGLE_CHECK_MODE
                # un-precrawled Day-T domains go straight to revamped WaterfallScraper with 0 TC calls).
                if not tc_job_id and domain:
                    if is_tc_single_check_mode():
                        logging.info(
                            f"⚡ [Single-Check Mode] No pre-crawled TC Job ID for {domain}; "
                            "routing directly to WaterfallScraper (0 TC calls, 0 waiting)."
                        )
                    elif is_tc_gen_cutoff_window() or is_pre_cutoff_window() or is_5am_ist_cutoff():
                        logging.info(f"⏰ [TC-Gen Cutoff >=22:45 IST] Skipping new Tech Crawler job generation for {domain}; falling through to fast Waterfall.")
                    else:
                        wf_probe = WaterfallScraper()
                        max_internal = 0 if is_tc_homepage_only() else get_tc_max_internal_pages()
                        probe = await wf_probe.probe_homepage_for_tc(session, domain, max_internal_pages=max_internal)
                        probe_st = str(probe.get("status") or "").strip().upper()
                        probe_dest = str(probe.get("primary_domain") or probe.get("final_url") or "").strip()
                        if probe_st == "NOT_WORKING" and probe.get("dns_failed"):
                            snooze_pdns = await _apply_non_p0_snooze_if_needed("90", "Website DNS failed (pre-TC probe) - snoozed for 90 days")
                            man_pdns = "Discovery - Manual" if row_is_p0 else ""
                            LOCAL_CACHE.save_record(domain, {
                                "engineClearedStatus": "NOT WORKING",
                                "tc_status": "FAILED",
                                "tc_error_code": "FAILED_DNS",
                                "tc_error_reason": "DNS resolution failed (apex + www)",
                                "tc_signals": "WATERFALL_FAILED_FAILED_DNS",
                                "summary_status": "NO_CONTENT",
                                "cf_if_status": snooze_pdns,
                                "manual_team": man_pdns,
                                "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                            })
                            return {
                                "tc_status": "FAILED",
                                "domain": domain,
                                "row": row,
                                "tc_job_id": "",
                                "summary_status": "NO_CONTENT",
                                "summary": "",
                                "rowData": rowData,
                                "write_data": ["NOT WORKING"],
                                "start_col": COL_CRAWLING_STATUS + 1,
                            }
                        if probe_st == "PARKED":
                            snooze_pk = await _apply_non_p0_snooze_if_needed("90", "Parked domain (pre-TC probe) - snoozed for 90 days")
                            man_pk = "Discovery - Manual" if row_is_p0 else ""
                            LOCAL_CACHE.save_record(domain, {
                                "engineClearedStatus": "PARKED",
                                "tc_status": "FAILED",
                                "tc_signals": "WATERFALL_FAILED_PARKED_DOMAIN",
                                "summary_status": "NO_CONTENT",
                                "cf_if_status": snooze_pk,
                                "manual_team": man_pk,
                                "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                            })
                            return {
                                "tc_status": "FAILED",
                                "domain": domain,
                                "row": row,
                                "tc_job_id": "",
                                "summary_status": "NO_CONTENT",
                                "summary": "",
                                "rowData": rowData,
                                "write_data": ["PARKED"],
                                "start_col": COL_CRAWLING_STATUS + 1,
                            }
                        if probe_st in ("REDIRECTING", "REDIRECTION") and probe_dest:
                            switched_res2 = await _handle_redirection_with_create(
                                rowData, domain, probe_dest, row, client, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet
                            )
                            if switched_res2:
                                domain, redirected_input_row_17 = switched_res2
                                row_is_p0 = False
                                engineClearedStatus = ""
                                tc_job_id = tc_job_gen_time = tc_status = tc_final_url = ""
                                tc_s3_html = tc_s3_markdown = tc_http_status = tc_signals = ""
                                tc_done_ts_val = tc_done_url_val = tc_error_code = tc_error_reason = ""
                                home_body = wf_raw_html = scrappingBeautySoup = tc_raw_html = ""
                                created_timestamp = time.time()
                                probe = await wf_probe.probe_homepage_for_tc(session, domain, max_internal_pages=max_internal)
                            else:
                                engineClearedStatus = "REDIRECTION"
                                LOCAL_CACHE.save_record(domain, {
                                    "engineClearedStatus": "REDIRECTION",
                                    "tc_final_url": probe_dest,
                                    "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                                })
                                if write_to_sheet:
                                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [["REDIRECTION"]], row, COL_CRAWLING_STATUS + 1)
                                return {
                                    "tc_status": "SKIPPED",
                                    "domain": domain,
                                    "row": row,
                                    "summary_status": "",
                                    "summary": "",
                                    "rowData": rowData,
                                    "write_data": ["REDIRECTION"],
                                    "start_col": COL_CRAWLING_STATUS + 1,
                                }
                        urls_to_crawl = [u for u in (probe.get("urls") or [])[: max_internal + 1] if u] or [f"https://{domain}"]
                        now_gen = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        raw_jids = await asyncio.gather(
                            *(tc_client.generate_job_id(session, u_target) for u_target in urls_to_crawl),
                            return_exceptions=True,
                        )
                        gen_jids = []
                        gen_urls = []
                        for u_target, j in zip(urls_to_crawl, raw_jids):
                            if isinstance(j, str) and j.strip():
                                gen_jids.append(j.strip())
                                gen_urls.append(u_target)
                        gen_ts_list = [now_gen] * len(gen_jids)
                        if gen_jids:
                            tc_job_id = "\n".join(gen_jids)
                            tc_job_gen_time = "\n".join(gen_ts_list)
                            tc_done_url_val = "\n".join(gen_urls)
                            created_timestamp = time.time()
                            tc_status = "\n".join(["PROCESSING"] * len(gen_jids))
                            just_generated_tc = True

                # 2. Track existing Job IDs (skip immediate poll if job IDs were just generated 1ms ago)
                if tc_job_id and not home_body and not just_generated_tc:
                    agg = await tc_client.track_multi_jobs_and_aggregate(
                        session,
                        tc_job_id,
                        created_timestamp=created_timestamp,
                        fetch_markdown=True,
                        fetch_html=True,
                        raw_urls=tc_done_url_val or tc_final_url,
                    )
                    if agg.get("all_terminal") and agg.get("any_success") and (agg.get("failed_urls") or agg.get("has_unknown_failed_url")):
                        agg = await recover_partial_tc_failures_with_waterfall(session, domain, agg)
                    elif int(agg.get("total_jobs") or 0) == 1 and agg.get("all_terminal") and agg.get("any_success"):
                        agg = await enrich_single_tc_job_with_subpages(session, domain, agg)
                    if agg.get("tc_status"):
                        tc_status = agg["tc_status"]
                    if agg.get("tc_final_url"):
                        tc_final_url = agg["tc_final_url"]
                    if agg.get("tc_s3_html"):
                        tc_s3_html = agg["tc_s3_html"]
                    if agg.get("tc_s3_markdown"):
                        tc_s3_markdown = agg["tc_s3_markdown"]
                    if agg.get("tc_http_status"):
                        tc_http_status = agg["tc_http_status"]
                    if agg.get("tc_signals"):
                        tc_signals = agg["tc_signals"]
                    if agg.get("tc_done_ts"):
                        tc_done_ts_val = agg["tc_done_ts"]
                    if agg.get("tc_done_url"):
                        tc_done_url_val = agg["tc_done_url"]
                    if agg.get("tc_error_code"):
                        tc_error_code = agg["tc_error_code"]
                    if agg.get("tc_error_reason"):
                        tc_error_reason = agg["tc_error_reason"]
                    if agg.get("aggregated_markdown"):
                        home_body = agg["aggregated_markdown"]
                        scrappingBeautySoup = home_body
                    if agg.get("aggregated_html"):
                        tc_raw_html = agg["aggregated_html"]
                    if is_tc_single_check_mode() and agg.get("any_processing") and (not home_body or len(home_body.strip()) < 400):
                        tc_status = "FAILED"
                        tc_error_code = "TC_STILL_PROCESSING_SINGLE_CHECK"
                        tc_error_reason = "TC_STILL_PROCESSING_SINGLE_CHECK"
                        LOCAL_CACHE.save_record(domain, {
                            "tc_job_id": tc_job_id,
                            "tc_status": "FAILED",
                            "tc_error_code": tc_error_code,
                            "tc_error_reason": tc_error_reason,
                            "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                        })

            # 4. Mandatory Waterfall Scraper Fallback (in TC_SINGLE_CHECK_MODE, runs immediately even if TC was PROCESSING):
            # If home_body is empty or < 400 chars (sparse/JS shell), check if we should fall back to Waterfall.
            # Never re-scrape on resume if valid SD/LD already exists (unless explicitly force_rescrape=True in Tier 2).
            if (force_rescrape or not has_existing_sd_ld) and (not home_body or len(home_body.strip()) < 400):
                tc_elapsed_sec = (time.time() - created_timestamp) if created_timestamp else 0.0
                tc_timed_out = bool(tc_job_id and tc_elapsed_sec >= getattr(TechCrawlerClient, "MAX_POLL_DURATION_SEC", 10800))
                if not should_fallback_to_waterfall_after_tc(
                    home_body=home_body,
                    tc_status=tc_status,
                    tc_job_id=tc_job_id,
                    waterfall_only_today=wf_only_mode,
                    tc_timed_out=tc_timed_out,
                    single_check_mode=is_tc_single_check_mode(),
                ):
                    logging.info(
                        f"⏳ Tech Crawler job(s) still PROCESSING for {domain} "
                        f"({tc_elapsed_sec/60:.1f}m elapsed). Deferring to TC polling (skipping Waterfall double-scrape)."
                    )
                    LOCAL_CACHE.save_record(domain, {
                        "tc_job_id": tc_job_id,
                        "tc_job_gen_time": tc_job_gen_time,
                        "tc_url": tc_done_url_val,
                        "tc_status": tc_status or "PROCESSING",
                        "scraping_type": "Tech Crawler",
                        "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                    })
                    return {
                        "tc_status": "PROCESSING",
                        "domain": domain,
                        "row": row,
                        "tc_job_id": tc_job_id,
                        "tc_job_gen_time": tc_job_gen_time,
                        "created_timestamp": created_timestamp,
                        "summary_status": "",
                        "summary": "",
                        "rowData": rowData,
                        "input_write_data": redirected_input_row_17,
                    }

                if not local_first_attempted:
                    logging.info(
                        f"Tech Crawler yielded < 400 chars for {domain} ({len(home_body.strip()) if home_body else 0} chars, TC Status: {tc_status}). "
                        "Executing Waterfall Scraper fallback..."
                    )
                    waterfall_scraper = WaterfallScraper()
                    wf_sem = get_waterfall_semaphore()
                    async with wf_sem:
                        wf_body, scrape_method = await waterfall_scraper.scrape_domain(
                            session, domain, max_subpages=get_waterfall_max_subpages()
                        )
                    wf_raw_html = getattr(waterfall_scraper, "last_html", "") or ""
                    if wf_body and len(wf_body.strip()) >= 50 and len(wf_body.strip()) >= len((home_body or "").strip()):
                        home_body = wf_body
                        scrappingBeautySoup = wf_body
                        if not tc_raw_html and wf_raw_html:
                            tc_raw_html = wf_raw_html
                        tc_status = f"SUCCESS: {len(scrappingBeautySoup)}"
                        _wf_pages = max(1, int(getattr(waterfall_scraper, "last_pages_scraped", 1) or 1))
                        tc_signals = f"WATERFALL_{scrape_method} ({_wf_pages}p)"
                        tc_error_code = ""
                        tc_error_reason = ""
                        logging.info(f"✅ Waterfall Scraper recovered {domain} via {scrape_method} (length: {len(home_body)})")
                    else:
                        home_body = ""
                        wf_raw_html = ""
                        scrappingBeautySoup = ""
                        tc_status = "FAILED"
                        tc_signals = f"WATERFALL_FAILED_{scrape_method}"
                        logging.warning(f"❌ Both Tech Crawler and Waterfall Scraper failed for {domain} ({scrape_method}). Marking Phase 1 FAILED.")
                        if str(scrape_method or "").upper() == "REDIRECTING":
                            dest_wf = str(getattr(waterfall_scraper, "last_final_url", "") or "").strip()
                            switched_wf = await _handle_redirection_with_create(
                                rowData, domain, dest_wf, row, client, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet
                            ) if dest_wf else None
                            if switched_wf:
                                domain, redirected_input_row_17 = switched_wf
                                row_is_p0 = False
                                # Re-scrape the newly resolved primary domain immediately before downstream <400c check
                                try:
                                    wf_redir_scraper = WaterfallScraper()
                                    async with wf_sem:
                                        wf_body_r, scrape_method_r = await wf_redir_scraper.scrape_domain(
                                            session, domain, max_subpages=get_waterfall_max_subpages()
                                        )
                                    wf_raw_html_r = getattr(wf_redir_scraper, "last_html", "") or ""
                                    if wf_body_r and len(wf_body_r.strip()) >= 50:
                                        home_body = wf_body_r
                                        scrappingBeautySoup = wf_body_r
                                        if not tc_raw_html and wf_raw_html_r:
                                            tc_raw_html = wf_raw_html_r
                                        tc_status = f"SUCCESS: {len(scrappingBeautySoup)}"
                                        _wf_pages_r = max(1, int(getattr(wf_redir_scraper, "last_pages_scraped", 1) or 1))
                                        tc_signals = f"WATERFALL_{scrape_method_r} ({_wf_pages_r}p)"
                                        tc_error_code = ""
                                        tc_error_reason = ""
                                        scrape_method = scrape_method_r
                                        logging.info(f"✅ Re-scraped redirected primary domain {domain} via {scrape_method_r} ({len(home_body)} chars)")
                                    else:
                                        scrape_method = scrape_method_r
                                except Exception as redir_sc_err:
                                    logging.warning(f"Redirect primary domain re-scrape error for {domain}: {redir_sc_err}")
                            else:
                                LOCAL_CACHE.save_record(domain, {
                                    "engineClearedStatus": "REDIRECTION",
                                    "tc_status": "REDIRECTION",
                                    "tc_final_url": dest_wf,
                                    "tc_signals": tc_signals,
                                    "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                                })
                                if write_to_sheet:
                                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [["REDIRECTION"]], row, COL_CRAWLING_STATUS + 1)
                                return {
                                    "tc_status": "SKIPPED",
                                    "domain": domain,
                                    "row": row,
                                    "summary_status": "",
                                    "summary": "",
                                    "rowData": rowData,
                                    "write_data": ["REDIRECTION"],
                                    "start_col": COL_CRAWLING_STATUS + 1,
                                }
                        if scrape_method in ("FAILED_DNS", "PARKED_DOMAIN"):
                            term_cls = "PARKED" if scrape_method == "PARKED_DOMAIN" else "NOT WORKING"
                            snooze_wf = await _apply_non_p0_snooze_if_needed("90", f"Website {term_cls.lower()} ({scrape_method}) - snoozed for 90 days")
                            man_wf = "Discovery - Manual" if row_is_p0 else ""
                            LOCAL_CACHE.save_record(domain, {
                                "engineClearedStatus": term_cls,
                                "tc_status": "FAILED",
                                "tc_signals": tc_signals,
                                "summary_status": "NO_CONTENT",
                                "cf_if_status": snooze_wf,
                                "manual_team": man_wf,
                                "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                            })
                            if write_to_sheet:
                                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[term_cls]], row, COL_CRAWLING_STATUS + 1)
                                if snooze_wf:
                                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[snooze_wf, datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")]], row, COL_WRITE_API_STATUS + 1)
                                if man_wf:
                                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[man_wf]], row, COL_MANUAL_WORK + 1)
                            return {
                                "tc_status": "FAILED",
                                "domain": domain,
                                "row": row,
                                "tc_job_id": tc_job_id,
                                "summary_status": "NO_CONTENT",
                                "summary": "",
                                "rowData": rowData,
                                "write_data": [term_cls],
                                "start_col": COL_CRAWLING_STATUS + 1,
                            }
                        LOCAL_CACHE.save_record(domain, {
                            "tc_status": "FAILED",
                            "tc_signals": tc_signals,
                            "summary_status": "NO_CONTENT",
                            "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                        })

            if (force_rescrape or not has_existing_sd_ld) and (not scrappingBeautySoup or len(str(scrappingBeautySoup).strip()) < 400):
                logging.info(
                    f"Skipping downstream predictions for {domain}: final raw_data < 400 chars ({len(str(scrappingBeautySoup or '').strip())})."
                )
                # Two-stage Col T: permanent HTTP 404/410 OR Tier 2 final attempt / >=23:00 IST writes NOT WORKING
                # (+ 30d Non-P0 snooze / P0 Discovery - Manual); recoverable Pass-1 misses write TO BE CHECKED so
                # Tier 2 Priority Waterfall Recovery retries them cleanly before finalizing.
                _is_perm_404 = str(tc_error_code or "").strip() in ("404", "410")
                _is_final_col_t = bool(force_rescrape or _is_perm_404 or is_pre_cutoff_window() or is_5am_ist_cutoff())
                _col_t_val = "NOT WORKING" if _is_final_col_t else "TO BE CHECKED"
                snooze_unscr = (
                    await _apply_non_p0_snooze_if_needed("30", "Unable to scrape website - snoozed for 30 days")
                    if _is_final_col_t
                    else ""
                )
                man_unscr = ("Discovery - Manual" if row_is_p0 else "") if _is_final_col_t else ""
                _low_rec = {
                    "engineClearedStatus": _col_t_val,
                    "tc_status": tc_status or "FAILED",
                    "tc_signals": tc_signals,
                    "summary_status": "NO_CONTENT",
                    "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S"),
                }
                if snooze_unscr:
                    _low_rec["cf_if_status"] = snooze_unscr
                if man_unscr:
                    _low_rec["manual_team"] = man_unscr
                LOCAL_CACHE.save_record(domain, _low_rec)
                if write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[_col_t_val]], row, COL_CRAWLING_STATUS + 1)
                if write_to_sheet and tc_signals:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[tc_signals]], row, COL_TC_SIGNALS + 1)
                if snooze_unscr and write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[snooze_unscr, datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")]], row, COL_WRITE_API_STATUS + 1)
                if man_unscr and write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [[man_unscr]], row, COL_MANUAL_WORK + 1)
                return {
                    "tc_status": tc_status or "FAILED",
                    "domain": domain,
                    "row": row,
                    "tc_job_id": tc_job_id,
                    "summary_status": "NO_CONTENT",
                    "summary": "",
                    "rowData": rowData,
                    "write_data": [_col_t_val],
                    "start_col": COL_CRAWLING_STATUS + 1,
                    "input_write_data": redirected_input_row_17,
                }

            body_results = home_body if home_body else ""

            if mode == "phase1":
                scraping_type_val = "Waterfall" if "WATERFALL" in safe_str(tc_signals).upper() else ("Tech Crawler" if tc_job_id else safe_str(tc_signals))
                tc_done_ts = tc_done_ts_val or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                raw_marker_p1 = "Raw Data Appended - csv only" if scrappingBeautySoup else ""
                phase1_data = [
                    engineClearedStatus or "DONE",
                    tc_job_id,
                    tc_job_gen_time,
                    tc_status,
                    tc_final_url,
                    tc_s3_html,
                    tc_s3_markdown,
                    tc_http_status,
                    tc_signals,
                    raw_marker_p1,
                    tc_done_ts,
                    tc_done_url_val or tc_final_url,
                    tc_error_code,
                    tc_error_reason,
                ]
                write_start_p1 = COL_CRAWLING_STATUS + 1
                new_row_data = list(rowData)
                new_row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = phase1_data
                LOCAL_CACHE.save_record(domain, {
                    "engineClearedStatus": engineClearedStatus or "DONE",
                    "tc_job_id": tc_job_id,
                    "tc_job_gen_time": tc_job_gen_time,
                    "tc_completed_time": tc_done_ts,
                    "tc_url": tc_done_url_val or tc_final_url,
                    "tc_status": tc_status,
                    "scraping_type": scraping_type_val,
                    "tc_final_url": tc_final_url,
                    "tc_s3_html": tc_s3_html,
                    "tc_s3_markdown": tc_s3_markdown,
                    "tc_http_status": tc_http_status,
                    "tc_signals": tc_signals,
                    "tc_error_code": tc_error_code,
                    "tc_error_reason": tc_error_reason,
                    "scrappingBeautySoup": scrappingBeautySoup,
                    "tc_raw_html": tc_raw_html,
                    "updated_at": tc_done_ts
                })
                if write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [phase1_data], row, write_start_p1)
                return {
                    "tc_status": tc_status,
                    "domain": domain,
                    "row": row,
                    "tc_job_id": tc_job_id,
                    "rowData": new_row_data,
                    "body": body_results,
                    "write_data": phase1_data,
                    "start_col": write_start_p1,
                    "input_write_data": redirected_input_row_17,
                }

            AI_Engine_Result_Array = []
            Domain = rowData[0]
            skip_done = False

            domain_profile_id = rowData[10] if len(rowData) > 10 else ""
            filter_group_id = rowData[4] if len(rowData) > 4 else ""
            filter_id = rowData[6] if len(rowData) > 6 else ""
            crawl_status = safe_str(rowData[COL_SCRAPING_STATUS]) if len(rowData) > COL_SCRAPING_STATUS else ""
            enginePickedTime = safe_str(rowData[COL_ENGINE_PICKED_TIME]) if len(rowData) > COL_ENGINE_PICKED_TIME else ""
            engineClearedTime = safe_str(rowData[COL_ENGINE_CLEARED_TIME]) if len(rowData) > COL_ENGINE_CLEARED_TIME else ""
            engineTimeTaken = ""
            Final_Scrapped_Raw_data = scrappingBeautySoup or home_body
            scrappingBeautySoup = safe_str(Final_Scrapped_Raw_data)

            currentFunnelName = ""
            currentFunnelID = ""
            currentFunnelStatus = ""
            movementBy = ""
            movementTime = ""
            movementStatus = ""
            scrappingPlaywright = ""
            scrappingSelenium = ""
            scrappingGoogleAPI = ""
            scrappingTracxnPF = ""
            geminiRawDataInput = ""
            geminiBasePromptSum = ""
            geminiRevQuerySum = ""

            # Initialize times safely
            if not enginePickedTime:
                picking_time_Format = datetime.datetime.now()
                enginePickedTime = picking_time_Format.strftime("%d/%b/%Y %H:%M:%S")
            else:
                try:
                    picking_time_Format = datetime.datetime.strptime(enginePickedTime, "%d/%b/%Y %H:%M:%S")
                except ValueError:
                    picking_time_Format = datetime.datetime.now()

            # Main row processing logic
            if not safe_str(scrappingBeautySoup).strip() and crawl_status.upper() != "SUCCESS":
                if not Domain:
                    skip_done = True
                else:
                    scraped_text_bs = body_results
                    if scraped_text_bs and len(safe_str(scraped_text_bs).strip()) >= 50:
                        Final_Scrapped_Raw_data = scraped_text_bs
                        scrappingBeautySoup = safe_str(scraped_text_bs)
                    else:
                        Final_Scrapped_Raw_data = ""
                        scrappingBeautySoup = ""

                    # if not Final_Scrapped_Raw_data:
                    #     status_code_pw, scraped_text_pw = scrape_page_playwright(domain)
                    #     if scraped_text_pw:
                    #         Final_Scrapped_Raw_data = scraped_text_pw
                    #         scrappingPlaywright = scraped_text_bs

                    # if not Final_Scrapped_Raw_data:
                    #     scraped_text_se = scrape_with_selenium(domain)
                    #     if scraped_text_se:
                    #         Final_Scrapped_Raw_data = scraped_text_se
                    #         scrappingSelenium = scraped_text_bs

                    if Final_Scrapped_Raw_data and not skip_done:
                        text = safe_str(Final_Scrapped_Raw_data).strip()
                        if text == CHECK_EXACT or len(text) < 100 or (any(cs in text for cs in CHECK_STRINGS) and len(text) < 300):
                            skip_done = True

                    if not skip_done:
                        Flag_Scrap_Failure = Mark_Error_Domains(Final_Scrapped_Raw_data)

                        if Flag_Scrap_Failure == "To be checked":
                            engineClearedStatus = "To be checked"
                        else:
                            engineClearedStatus = "DONE"

            # Truncate strings safely to prevent API overhead or Google Sheets character limits
            scrappingBeautySoup = scrappingBeautySoup[:49000]
            scrappingPlaywright = scrappingPlaywright[:49000]
            scrappingSelenium = scrappingSelenium[:49000]
            scrappingGoogleAPI = scrappingGoogleAPI[:49000]
            scrappingTracxnPF = scrappingTracxnPF[:49000]
            geminiRawDataInput = geminiRawDataInput[:49000]
            geminiRevQuerySum = geminiRevQuerySum[:49000]

            # Parallel Fan-Out: Branch A (Discovery + SR) & Branch B (CDP) sharing scraped raw_data.
            # Pass cdp_gate so Branch A waits ONLY right before Discovery movements (CF->IF / IF->PF)
            # to verify Company Name exists without adding latency to LLM/SR steps.
            cdp_gate = {"ready": asyncio.Event(), "company_name": ""} if mode == "full" else None
            branch_a = Extract_AI_Engine_Output(
                rowData, scrappingBeautySoup, SHEET_ID, EXTRACTING_SHEET_NAME,
                cache_id_IF_Prediction, token_IF_Prediction, date_IF_Prediction,
                status_IF_Prediction, exp_date_IF_Prediction, config_funnel_prompt,
                config_funnel_id_prompt, config_funnel_name_prompt,
                config_funnel_name_Feed_Cached_prompt, config_funnel_name_Feed_Cached_API_Token,
                config_funnel_name_Feed_Cached_Model, config_funnel_name_Feed_Cached_Gen_Date,
                config_funnel_name_Feed_Cached_Final_Status, token_rotator,
                mode=mode,
                session=session,
                precomputed_summary=precomputed_summary,
                cdp_gate=cdp_gate,
            )
            if mode == "full":
                async def _run_cdp_with_gate():
                    res = {}
                    try:
                        res = await extract_company_data_points(
                            session=session,
                            domain=domain,
                            cleaned_text=scrappingBeautySoup,
                            raw_html=(tc_raw_html or wf_raw_html),
                            tr_client=TRACXN_CLIENT if 'TRACXN_CLIENT' in globals() else None,
                        )
                    finally:
                        cdp_gate["company_name"] = (res or {}).get("company_name", "") if isinstance(res, dict) else ""
                        cdp_gate["cdp"] = res if isinstance(res, dict) else {}
                        if isinstance(res, dict) and res.get("_field_sources"):
                            record_cdp_sources(domain, res.get("_field_sources"))
                        cdp_gate["ready"].set()
                    return res
                AI_Engine_Output_Result, cdp_res = await asyncio.gather(branch_a, _run_cdp_with_gate())
                cdp_res = cdp_res if isinstance(cdp_res, dict) else {}
            else:
                AI_Engine_Output_Result = await branch_a
                cdp_res = {}

            # Unpack AI Engine Outputs
            final_raw_data = AI_Engine_Output_Result[0]
            base_prompt_for_summery = ""
            summary_status = AI_Engine_Output_Result[2]
            output_data_summery = AI_Engine_Output_Result[3]

            if mode == "phase2":
                raw_soup_49k = str(scrappingBeautySoup)[:49000]
                sr_sd_p2 = AI_Engine_Output_Result[53] if len(AI_Engine_Output_Result) > 53 else ""
                sr_ld_p2 = AI_Engine_Output_Result[54] if len(AI_Engine_Output_Result) > 54 else output_data_summery
                scraping_type_p2 = (
                    "Waterfall" if "WATERFALL" in safe_str(tc_signals).upper() else ("Tech Crawler" if tc_job_id else safe_str(tc_signals))
                )
                scraping_clear_p2 = tc_done_ts_val or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                raw_marker_p2 = "Raw Data Appended - csv only" if raw_soup_49k else ""
                phase2_data = [
                    engineClearedStatus or "DONE",
                    tc_job_id,
                    tc_job_gen_time,
                    tc_status,
                    tc_final_url,
                    tc_s3_html,
                    tc_s3_markdown,
                    tc_http_status,
                    tc_signals,
                    raw_marker_p2,
                    scraping_clear_p2,
                    tc_done_url_val or tc_final_url,
                    tc_error_code,
                    tc_error_reason,
                    sr_sd_p2,
                    sr_ld_p2,
                ]
                write_start_p2 = COL_CRAWLING_STATUS + 1
                new_row_data = (list(rowData) + [""] * TOTAL_SCHEMA_COLUMNS)[:TOTAL_SCHEMA_COLUMNS]
                new_row_data[COL_CRAWLING_STATUS : COL_LD + 1] = phase2_data
                LOCAL_CACHE.save_record(domain, {
                    "engineClearedStatus": engineClearedStatus or "DONE",
                    "tc_job_id": tc_job_id,
                    "tc_job_gen_time": tc_job_gen_time,
                    "tc_completed_time": scraping_clear_p2,
                    "tc_url": tc_done_url_val or tc_final_url,
                    "tc_status": tc_status,
                    "scraping_type": scraping_type_p2,
                    "tc_final_url": tc_final_url,
                    "tc_s3_html": tc_s3_html,
                    "tc_s3_markdown": tc_s3_markdown,
                    "tc_http_status": tc_http_status,
                    "tc_signals": tc_signals,
                    "tc_error_code": tc_error_code,
                    "tc_error_reason": tc_error_reason,
                    "scrappingBeautySoup": raw_soup_49k,
                    "tc_raw_html": tc_raw_html,
                    "summary_status": summary_status,
                    "output_data_summery": sr_ld_p2 or output_data_summery,
                    "sr_sd": sr_sd_p2,
                    "sr_ld": sr_ld_p2,
                    "updated_at": scraping_clear_p2
                })
                if write_to_sheet:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [phase2_data], row, write_start_p2)
                return {
                    "tc_status": tc_status,
                    "domain": domain,
                    "row": row,
                    "tc_job_id": tc_job_id,
                    "summary_status": summary_status,
                    "summary": sr_ld_p2 or output_data_summery,
                    "sd": sr_sd_p2,
                    "ld": sr_ld_p2,
                    "rowData": new_row_data,
                    "write_data": phase2_data,
                    "start_col": write_start_p2,
                    "input_write_data": redirected_input_row_17,
                }

            base_prompt_for_if = ""  # Col AP write back skipped per requirement
            input_data_for_if = AI_Engine_Output_Result[5]
            output_data_if = AI_Engine_Output_Result[6]
            output_data_if_name = AI_Engine_Output_Result[7]
            output_data_if_id = AI_Engine_Output_Result[8]

            input_sumry_for_if_validation = AI_Engine_Output_Result[9]
            base_prompt_for_if_validation = ""  # Col AV write back skipped per requirement
            input_data_for_if_validation = AI_Engine_Output_Result[11]
            output_data_if_validation = AI_Engine_Output_Result[12]

            input_sumry_for_feed = AI_Engine_Output_Result[13]
            base_prompt_for_feed = AI_Engine_Output_Result[14]
            input_data_for_feed = AI_Engine_Output_Result[15]
            output_data_feed = AI_Engine_Output_Result[16]

            final_feed_name = AI_Engine_Output_Result[17]
            final_feed_id = AI_Engine_Output_Result[18]
            final_pub_funnel_name = AI_Engine_Output_Result[19]
            final_pub_funnel_id = AI_Engine_Output_Result[20]

            cf_if_status = AI_Engine_Output_Result[21]
            cf_if_time = AI_Engine_Output_Result[22]
            if_pf_status = AI_Engine_Output_Result[23]
            if_pf_time = AI_Engine_Output_Result[24]
            tag_status_if = AI_Engine_Output_Result[25]
            tag_status_pf = AI_Engine_Output_Result[26]
            tag_status_discovery = AI_Engine_Output_Result[27] if len(AI_Engine_Output_Result) > 27 else ""
            industry_funnel_id = AI_Engine_Output_Result[8] if len(AI_Engine_Output_Result) > 8 else ""
            publish_funnel_id = AI_Engine_Output_Result[20] if len(AI_Engine_Output_Result) > 20 else ""
            out_if_check = str(AI_Engine_Output_Result[6] if len(AI_Engine_Output_Result) > 6 else "").strip().upper()

            valid_movement_terminals = {"DONE", "YES", "TRUE", "MOVED", "MOVED_OUT", "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"}
            def _is_valid_ts_movement(s: str) -> bool:
                s = str(s).strip()
                return len(s) >= 8 and (":" in s or "/" in s or "-" in s) and s.upper() not in valid_movement_terminals and not s.startswith("http")

            is_moved = (
                str(cf_if_status).strip().upper() in valid_movement_terminals or
                str(if_pf_status).strip().upper() in valid_movement_terminals or
                _is_valid_ts_movement(cf_if_time) or
                _is_valid_ts_movement(if_pf_time)
            )

            both_movements_done = (
                str(cf_if_status).strip().upper() == "DONE"
                and str(if_pf_status).strip().upper() == "DONE"
            )
            if both_movements_done:
                discovery_bq = "yes" if str(tag_status_discovery).strip().upper() in ("YES", "TRUE") else "no"
            elif is_moved:
                # Single movement, SNOOZED, MARKED_IRRELEVANT, ESCALATED, etc. -> mark 'no'
                discovery_bq = "no"
            else:
                discovery_bq = ""

            # Once write API (last step) is completed, update Col U with current date and time (format: 12/Oct/2026 15:00:14)
            if mode == "full":
                finishing_time_Format = datetime.datetime.now()
                engineClearedTime = finishing_time_Format.strftime("%d/%b/%Y %H:%M:%S")
                engineTimeTaken = (finishing_time_Format - picking_time_Format).total_seconds()

                if not engineClearedStatus:
                    engineClearedStatus = "To be checked"
            else:
                engineClearedTime = safe_str(rowData[COL_ENGINE_CLEARED_TIME])
                engineTimeTaken = ""

            # Prepare sheet write array
            raw_soup_49k = str(scrappingBeautySoup)[:49000]
            col_ak_input = AI_Engine_Output_Result[52] if len(AI_Engine_Output_Result) > 52 else prep_summary_input(domain, output_data_summery)
            sr_sd = AI_Engine_Output_Result[53] if len(AI_Engine_Output_Result) > 53 else ""
            sr_ld = AI_Engine_Output_Result[54] if len(AI_Engine_Output_Result) > 54 else ""
            combined_hashtags_str = AI_Engine_Output_Result[55] if len(AI_Engine_Output_Result) > 55 else ""
            feed_check_result = AI_Engine_Output_Result[56] if len(AI_Engine_Output_Result) > 56 else ""

            # Build full 62-col preview row (Cols A-BJ) to evaluate Operations publish eligibility
            preview_62_row = (list(rowData) + [""] * TOTAL_SCHEMA_COLUMNS)[:TOTAL_SCHEMA_COLUMNS]
            preview_62_row[COL_SD] = sr_sd
            preview_62_row[COL_LD] = sr_ld
            preview_62_row[COL_PUBLISH_FUNNEL_NAME] = final_pub_funnel_name
            preview_62_row[COL_WRITE_API_STATUS] = cf_if_status
            preview_62_row[COL_WRITE_API_PF_STATUS] = if_pf_status
            eligible_cpt_str = "Yes" if is_operations_row_eligible_for_cpt(preview_62_row) else "No"
            cdp_res["sd"] = sr_sd
            cdp_res["ld"] = sr_ld

            dpid = safe_str(rowData[10]).strip() if len(rowData) > 10 else ""
            tags_for_publish = [t.strip() for t in str(combined_hashtags_str or "").split(",") if t.strip()]
            has_any_cdp_data = any(
                str(cdp_res.get(k) or "").strip()
                for k in ("company_name", "fy", "logo", "address", "linkedin", "social_media", "email", "phone")
            )
            ready_to_publish = is_cdp_ready_for_publish(
                output_data_if,
                output_data_feed,
                sr_sd,
                sr_ld,
                final_pub_funnel_name,
                cf_if_status,
                if_pf_status,
                combined_hashtags_str,
                eligible_cpt_str,
                cdp_res,
            )

            existing_pub_st = safe_str(rowData[COL_PUBLISHED_STATUS]).strip() if len(rowData) > COL_PUBLISHED_STATUS else ""
            if existing_pub_st.upper() in ("PUBLISHED", "ALREADY_PUBLISHED") or str(cdp_res.get("published_status") or "").upper() in ("PUBLISHED", "ALREADY_PUBLISHED"):
                cdp_pub_status = "Published"
            elif ready_to_publish:
                cpt_res = await execute_cpt_write_api(
                    session=session,
                    domain=domain,
                    domain_profile_id=dpid,
                    cdp_data=cdp_res,
                    publish_eligible=True,
                    hashtags=tags_for_publish or None,
                )
                cpt_st_up = str((cpt_res or {}).get("status") or "").strip().upper()
                if (cpt_res or {}).get("ok") and cpt_st_up in ("PUBLISHED", "ALREADY_PUBLISHED"):
                    cdp_pub_status = "Published"
                    try:
                        await push_published_domains_to_ss(
                            [{
                                "domain": domain,
                                "domain_profile_id": dpid,
                                "type": "Discovery",
                                "feed_name": final_feed_name,
                                "feed_id": final_feed_id,
                                "sd": sr_sd,
                                "ld": sr_ld,
                                "industry_funnel_id": industry_funnel_id,
                                "publish_funnel_id": publish_funnel_id,
                                "hashtags": tags_for_publish,
                            }],
                            session=session,
                        )
                    except Exception as ss_err:
                        logging.warning(f"SS Handoff warning for {domain}: {ss_err}")
                else:
                    cdp_pub_status = cpt_st_up or "SKIPPED"
            elif has_any_cdp_data and dpid:
                # Always write fetched CDP data points to Tracxn (even when Feed Check == No or not yet publishable)
                await execute_cpt_write_api(
                    session=session,
                    domain=domain,
                    domain_profile_id=dpid,
                    cdp_data=cdp_res,
                    publish_eligible=False,
                    hashtags=None,
                )
                cdp_pub_status = ""
            else:
                cdp_pub_status = ""

            # Any domain with Feed Check == "Yes" that lacks min publish CDP goes to CPT - Manual,
            # and ALL ESCALATED cases (IF 23 / ESCALATED / Feed ESCALATED / CF->IF ESCALATED) go to Discovery - Manual,
            # irrespective of P0 vs Non-P0 (and skip the 30-day Non-P0 snooze).
            from fwd_engine.enrichment.cdp_integration import is_escalated_case as _is_escalated_case
            from fwd_engine.enrichment.cdp_rules import missing_publish_cdp as _missing_pub_cdp
            _feed_yes_flag = str(feed_check_result or "").strip().lower().startswith("yes")
            _missing_cdp_list = _missing_pub_cdp(cdp_res)
            is_feed_yes_insufficient_cdp = bool(
                _feed_yes_flag and _missing_cdp_list and cdp_pub_status != "Published"
            )
            is_escalated_manual = bool(
                _is_escalated_case(output_data_if, output_data_feed, cf_if_status)
                and cdp_pub_status != "Published"
            )
            # Transient NIM failure guard: if NIM failed at SD/LD, IF, or Feed generation on a
            # non-terminal working website, do NOT prematurely snooze (30d) or lock into Manual
            # so Post-Pass-1 Tier 1 NIM Recovery can retry NIM for free before midnight cutoffs.
            is_transient_nim_failure = bool(
                (str(summary_status or "").strip().upper() == "FAILED")
                or (
                    is_valid_sd_ld(sr_sd, sr_ld)
                    and not classify_terminal_if_action(output_data_if)
                    and (
                        not safe_str(output_data_if).strip()
                        or not safe_str(final_feed_name).strip()
                    )
                )
            )

            # Automation attempted (Non-P0) - unable to publish (missing data points / Feed Check No) -> snooze 30 days
            if (
                not row_is_p0
                and not is_feed_yes_insufficient_cdp
                and not is_escalated_manual
                and not is_transient_nim_failure
                and mode == "full"
                and cdp_pub_status != "Published"
                and str(cf_if_status).strip().upper() not in ("SNOOZED", "MARKED_IRRELEVANT", "ESCALATED", "SKIPPED_UNASSIGNABLE", "SKIPPED (NO COMPANY NAME)", "SKIPPED (INSUFFICIENT CDP)")
                and str(if_pf_status).strip().upper() not in ("SNOOZED", "SKIPPED_UNASSIGNABLE", "SKIPPED (NO COMPANY NAME)", "SKIPPED (INSUFFICIENT CDP)")
                and os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").lower() == "true"
                and dpid
                and 'TRACXN_CLIENT' in globals()
                and TRACXN_CLIENT is not None
            ):
                try:
                    snooze_reason_30 = build_non_p0_unable_to_publish_reason(
                        cdp_res=cdp_res,
                        feed_check=feed_check_result,
                        both_movements_done=both_movements_done,
                    )
                    if both_movements_done and publish_funnel_id:
                        active_fid_30 = publish_funnel_id
                    elif str(cf_if_status).strip().upper() == "DONE" and industry_funnel_id:
                        active_fid_30 = industry_funnel_id
                    else:
                        active_fid_30 = (safe_str(rowData[2]).strip() if len(rowData) > 2 else "") or getattr(
                            TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()
                        )
                    fg_id_30 = safe_str(rowData[4]).strip() if len(rowData) > 4 else ""
                    f_id_30 = safe_str(rowData[6]).strip() if len(rowData) > 6 else ""
                    tok_30 = await TRACXN_CLIENT._acquire_token()
                    res_30 = await TRACXN_CLIENT.snooze_domain_safe(
                        session, dpid, active_fid_30, fg_id_30, f_id_30, snooze_reason_30, token=tok_30, snooze_days="30"
                    )
                    res_30_up = str(res_30).strip().upper()
                    if res_30_up in ("YES", "TRUE"):
                        cdp_pub_status = "Snoozed"
                        if not both_movements_done and str(cf_if_status).strip().upper() != "DONE":
                            cf_if_status = "SNOOZED"
                            cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        logging.info(f"Non-P0 unable-to-publish snoozed 30d for {domain}: {snooze_reason_30}")
                    elif res_30_up == "UNASSIGNABLE" and not both_movements_done:
                        cf_if_status = "SKIPPED_UNASSIGNABLE"
                except Exception as sn30_err:
                    logging.warning(f"Non-P0 30d unable-to-publish snooze warning for {domain}: {sn30_err}")

            # Manual Curation routing:
            #   - All ESCALATED cases route to Discovery - Manual irrespective of P0/Non-P0
            #   - Feed Check == "Yes" + insufficient CDP routes to CPT - Manual irrespective of P0/Non-P0
            #   - P0 failures route via classify_manual_team_with_reason() (deferred on transient NIM failures so Tier 1 retries first)
            if is_escalated_manual:
                manual_team_str = "Discovery - Manual"
                manual_reason_str = f"Escalated ({output_data_if or output_data_feed or cf_if_status})"
            elif is_feed_yes_insufficient_cdp:
                manual_team_str = "CPT - Manual"
                manual_reason_str = "Missing: " + ", ".join(_missing_cdp_list)
            elif row_is_p0 and cdp_pub_status != "Published" and not is_transient_nim_failure:
                manual_team_str, manual_reason_str = classify_manual_team_with_reason(
                    engineClearedStatus or "DONE",
                    tc_status,
                    output_data_if,
                    output_data_feed,
                    sr_sd,
                    sr_ld,
                    cdp_res,
                    feed_verification=feed_check_result,
                )
            else:
                manual_team_str, manual_reason_str = "", ""

            scraping_type_out = (
                "Waterfall" if "WATERFALL" in safe_str(tc_signals).upper() else ("Tech Crawler" if tc_job_id else safe_str(tc_signals))
            )
            scraping_clear_out = tc_done_ts_val or engineClearedTime
            tc_done_url_out = tc_done_url_val or tc_final_url
            raw_marker_out = "Raw Data Appended - csv only" if raw_soup_49k else ""
            curation_type_out = safe_str(rowData[COL_CURATION_TYPE]) if len(rowData) > COL_CURATION_TYPE else ""
            if not curation_type_out and final_feed_name:
                try:
                    fmap_ct = config_feed_name_funnel_map or (_RUN_CACHE.get("feed_mappings") or {}).get("FeedNameFunnelMap") or {}
                    frow_ct = fmap_ct.get(str(final_feed_name).strip()) or fmap_ct.get(str(final_feed_name).strip().lower())
                    if isinstance(frow_ct, (list, tuple)) and len(frow_ct) > 8 and frow_ct[8]:
                        curation_type_out = str(frow_ct[8]).strip()
                except Exception:
                    pass
            curation_sheet_out = safe_str(rowData[COL_CURATION_SHEET]) if len(rowData) > COL_CURATION_SHEET else ""
            cdp_sheet_out = safe_str(rowData[COL_CDP_SHEET]) if len(rowData) > COL_CDP_SHEET else ""
            source_out = ""

            # Operations 62-column layout: Cols 18-62 (R through BJ, 45 columns)
            full_write_row = [
                enginePickedTime,                           # Col 18 (R, idx 17): Engine Pick Time
                engineClearedTime,                          # Col 19 (S, idx 18): Engine Clear Time
                engineClearedStatus or "DONE",              # Col 20 (T, idx 19): Crawling Status
                tc_job_id,                                  # Col 21 (U, idx 20): Job ID
                tc_job_gen_time,                            # Col 22 (V, idx 21): TimeStamp
                tc_status,                                  # Col 23 (W, idx 22): Status
                tc_final_url,                               # Col 24 (X, idx 23): Final URL
                tc_s3_html,                                 # Col 25 (Y, idx 24): S3 - HTML
                tc_s3_markdown,                             # Col 26 (Z, idx 25): S3 - Markdown
                tc_http_status,                             # Col 27 (AA, idx 26): HTTP Status
                tc_signals,                                 # Col 28 (AB, idx 27): Signals
                raw_marker_out,                             # Col 29 (AC, idx 28): Raw Data
                scraping_clear_out,                         # Col 30 (AD, idx 29): TimeStamp
                tc_done_url_out,                            # Col 31 (AE, idx 30): URL
                tc_error_code,                              # Col 32 (AF, idx 31): Error - Code
                tc_error_reason,                            # Col 33 (AG, idx 32): Error - Reason
                sr_sd,                                      # Col 34 (AH, idx 33): SD
                sr_ld,                                      # Col 35 (AI, idx 34): LD
                output_data_if,                             # Col 36 (AJ, idx 35): Industry Prediction (Number)
                output_data_if_name,                        # Col 37 (AK, idx 36): Industry Prediction (Name)
                output_data_if_id,                          # Col 38 (AL, idx 37): Industry Funnel ID
                output_data_feed,                           # Col 39 (AM, idx 38): Feed Prediction (Number)
                final_feed_name,                            # Col 40 (AN, idx 39): Feed Name
                final_feed_id,                              # Col 41 (AO, idx 40): Feed ID
                feed_check_result,                          # Col 42 (AP, idx 41): Feed Verification
                final_pub_funnel_name,                      # Col 43 (AQ, idx 42): Publish Funnel Name
                final_pub_funnel_id,                        # Col 44 (AR, idx 43): Publish Funnel ID
                cf_if_status,                               # Col 45 (AS, idx 44): CF->IF Movement
                cf_if_time,                                 # Col 46 (AT, idx 45): CF->IF Movement Time
                if_pf_status,                               # Col 47 (AU, idx 46): IF->PF Movement
                if_pf_time,                                 # Col 48 (AV, idx 47): IF->PF Movement Time
                combined_hashtags_str,                      # Col 49 (AW, idx 48): Hashtags
                cdp_res.get("company_name", ""),            # Col 50 (AX, idx 49): Company Name
                cdp_res.get("fy", ""),                      # Col 51 (AY, idx 50): FY
                cdp_res.get("logo", ""),                    # Col 52 (AZ, idx 51): Logo
                cdp_res.get("address", ""),                 # Col 53 (BA, idx 52): Address
                cdp_res.get("linkedin", ""),                # Col 54 (BB, idx 53): Linkedin
                cdp_res.get("social_media", ""),            # Col 55 (BC, idx 54): Social Media
                cdp_res.get("email", ""),                   # Col 56 (BD, idx 55): Email
                cdp_res.get("phone", ""),                   # Col 57 (BE, idx 56): Phone
                cdp_pub_status,                             # Col 58 (BF, idx 57): Status (Published)
                curation_type_out,                          # Col 59 (BG, idx 58): Curation Type
                manual_team_str,                            # Col 60 (BH, idx 59): Manual Work to be done
                curation_sheet_out,                         # Col 61 (BI, idx 60): Curation Sheet
                cdp_sheet_out,                              # Col 62 (BJ, idx 61): CDP Sheet
            ]
            AI_Engine_Result_Array.append(full_write_row)
            write_start_col = 18

            # Save completed row to local CSV cache for redundancy & future runs
            LOCAL_CACHE.save_record(domain, {
                "enginePickedTime": enginePickedTime,
                "engineClearedTime": engineClearedTime,
                "engineClearedStatus": engineClearedStatus or "DONE",
                "engineTimeTaken": engineTimeTaken,
                "tc_job_id": tc_job_id,
                "tc_job_gen_time": tc_job_gen_time,
                "tc_completed_time": scraping_clear_out,
                "tc_url": tc_done_url_out,
                "scraping_type": scraping_type_out,
                "tc_status": tc_status,
                "tc_final_url": tc_final_url,
                "tc_s3_html": tc_s3_html,
                "tc_s3_markdown": tc_s3_markdown,
                "tc_http_status": tc_http_status,
                "tc_signals": tc_signals,
                "tc_error_code": tc_error_code,
                "tc_error_reason": tc_error_reason,
                "scrappingBeautySoup": raw_soup_49k,
                "tc_raw_html": tc_raw_html,
                "summary_status": summary_status,
                "output_data_summery": output_data_summery,
                "col_ak_input": col_ak_input,
                "sr_sd": sr_sd,
                "sr_ld": sr_ld,
                "output_data_if": output_data_if,
                "output_data_if_name": output_data_if_name,
                "output_data_if_id": output_data_if_id,
                "output_data_if_validation": output_data_if_validation,
                "output_data_feed": output_data_feed,
                "final_feed_name": final_feed_name,
                "final_feed_id": final_feed_id,
                "feed_verification": feed_check_result,
                "final_pub_funnel_name": final_pub_funnel_name,
                "final_pub_funnel_id": final_pub_funnel_id,
                "cf_if_status": cf_if_status,
                "cf_if_time": cf_if_time,
                "if_pf_status": if_pf_status,
                "if_pf_time": if_pf_time,
                "tag_status_if": tag_status_if,
                "tag_status_pf": tag_status_pf,
                "discovery_bq": discovery_bq,
                "combined_hashtags": combined_hashtags_str,
                "eligible_cpt": eligible_cpt_str,
                "cdp_company_name": cdp_res.get("company_name", ""),
                "cdp_fy": cdp_res.get("fy", ""),
                "cdp_logo": cdp_res.get("logo", ""),
                "cdp_address": cdp_res.get("address", ""),
                "cdp_linkedin": cdp_res.get("linkedin", ""),
                "cdp_social_media": cdp_res.get("social_media", ""),
                "cdp_email": cdp_res.get("email", ""),
                "cdp_phone": cdp_res.get("phone", ""),
                "cdp_contact_details": cdp_res.get("contact_details", ""),
                "cdp_published_status": cdp_pub_status,
                "curation_type": curation_type_out,
                "manual_team": manual_team_str,
                "manual_reason": manual_reason_str,
                "curation_sheet": curation_sheet_out,
                "cdp_sheet": cdp_sheet_out,
                "source": source_out,
                "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
            })

            if write_to_sheet and full_write_row:
                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [full_write_row], row, write_start_col)

            return {
                "tc_status": tc_status,
                "domain": domain,
                "row": row,
                "tc_job_id": tc_job_id,
                "rowData": list(rowData[:COL_ENGINE_PICKED_TIME]) + list(full_write_row),
                "body": body_results,
                "write_data": full_write_row,
                "start_col": write_start_col,
                "input_write_data": redirected_input_row_17,
            }

        except Exception as e:
            logging.error(f"Error processing {domain}: {e}")
            return None
        
async def reconcile_existing_tech_crawler_jobs(
    session,
    rows,
    client,
    SHEET_ID,
    sheet_name,
    start_row_num=3,
    sheet_write_queue=None,
    domain_queue=None,
    batch_size=50
):
    """
    When resuming/starting a run:
    Finds all rows that already have a tc_job_id but where scraping is not yet completed.
    Sweeps them in batches of 50 domains:
    - Retries each candidate once with tc_client.track_job_id.
    - If SUCCESS and s3_markdown exists: retrieves markdown, updates row/cache/sheet to SUCCESS.
    - If status is FAILED or still PROCESSING after >= 3 hours from creation: marks as FAILED immediately (no retry).
      When normal workers reach this row, they immediately run the Waterfall Scraper fallback.
    - If still PROCESSING and < 3 hours old: retains in pending_tech_crawler_jobs to be monitored
      in the background 15-minute retry loop.
    Returns the list of remaining pending jobs (< 3 hours old) for the background poller.
    """
    candidates = []
    for idx, r in enumerate(rows):
        if not r or not r[0]:
            continue
        if is_row_fully_completed(r):
            continue
        if len(r) < TOTAL_SCHEMA_COLUMNS:
            r = r + [""] * (TOTAL_SCHEMA_COLUMNS - len(r))
        dom_k = safe_str(r[0]).strip().lower()
        c_rec = LOCAL_CACHE.get_record(dom_k) if 'LOCAL_CACHE' in globals() else None
        tc_job_id = str((c_rec or {}).get("tc_job_id") or "").strip()
        tc_status = (safe_str(r[COL_SCRAPING_STATUS]) or str((c_rec or {}).get("tc_status") or "")).strip().upper()
        scraped = str((c_rec or {}).get("scrappingBeautySoup") or "").strip()
        summary = str((c_rec or {}).get("output_data_summery") or "").strip()
        if not scraped and tc_status != "SUCCESS" and not summary:
            candidates.append((start_row_num + idx, r))

    if not candidates:
        return []

    total_candidates = len(candidates)
    logging.info(f"🔄 Startup Sweep: Reconciling {total_candidates} pending Tech Crawler jobs in batches of {batch_size}...")

    tc_client = TechCrawlerClient(token_rotator=TRACXN_KEY_MANAGER) if 'TRACXN_KEY_MANAGER' in globals() else TechCrawlerClient(token=Tracxn_API_Token)
    reconcile_sem = asyncio.Semaphore(10)
    pending_retained = []
    resolved_success = 0
    resolved_failed = 0
    base_tc_success = 0
    base_scraped = 0
    try:
        if os.path.exists(PROGRESS_FILE):
            with open(PROGRESS_FILE, 'r') as _pf_init:
                _pdata_init = json.load(_pf_init)
            base_tc_success = int(_pdata_init.get('tc_success', 0) or 0)
            base_scraped = int(_pdata_init.get('scraped_count', 0) or 0)
    except Exception:
        pass

    num_batches = (total_candidates + batch_size - 1) // batch_size

    for b_idx in range(num_batches):
        if is_5am_ist_cutoff() or is_pre_cutoff_window() or os.path.exists(STOP_FILE):
            logging.warning("23:00 IST scraping cutoff or stop requested during Tech Crawler bulk sweep. Halting sweep.")
            break

        batch = candidates[b_idx * batch_size : (b_idx + 1) * batch_size]
        batch_num = b_idx + 1

        async def _check_one_candidate(r_num, row_data):
            async with reconcile_sem:
                await asyncio.sleep(0.05)
                domain = row_data[0]
                rec = LOCAL_CACHE.get_record(domain)
                # If already scraped or resolved by a concurrent foreground worker, skip
                already_raw = str((rec or {}).get("scrappingBeautySoup") or "").strip()
                rec_tc_st = str((rec or {}).get("tc_status") or "").strip().upper()
                rec_tc_ec = str((rec or {}).get("tc_error_code") or "").strip()
                if already_raw or rec_tc_ec or rec_tc_st.startswith("SUCCESS") or rec_tc_st in ("FAILED", "NOT WORKING", "PARKED", "REDIRECTION"):
                    return ("SKIP", r_num, None, None)

                job_id = (safe_str(row_data[COL_TC_JOB_ID]) if len(row_data) > COL_TC_JOB_ID else "").strip() or str((rec or {}).get("tc_job_id") or "").strip()
                c_ts = None
                tc_job_gen_time = (safe_str(row_data[COL_TC_TIMESTAMP]) or str((rec or {}).get("tc_job_gen_time") or "")).strip()

                def _make_tc_14col(crawl_st, jid, gen_t, st, furl, s3h, s3m, http_st, sig, has_raw, done_t, done_u, ec, er):
                    return [
                        crawl_st, jid, gen_t, st, furl, s3h, s3m, http_st, sig,
                        "Raw Data Appended - csv only" if has_raw else "",
                        done_t, done_u or furl, ec, er,
                    ]

                # If Tech Crawler job is not yet created, skip in TC_SINGLE_CHECK_MODE / local_first
                # (foreground Waterfall handles un-precrawled Day-T rows directly with 0 TC calls).
                if not job_id and domain:
                    if is_tc_single_check_mode():
                        return ("SKIP", r_num, None, None)
                    if get_scraping_strategy() == "local_first":
                        # In local_first mode, foreground workers scrape locally first and only escalate hard WAF sites to TC
                        return ("SKIP", r_num, None, None)
                    if is_tc_gen_cutoff_window() or is_pre_cutoff_window() or is_5am_ist_cutoff():
                        logging.info(f"⏰ [TC-Gen Cutoff >=22:45 IST] Skipping new Tech Crawler job generation for {domain}")
                        return ("SKIP", r_num, None, None)
                    max_internal = 0 if is_tc_homepage_only() else get_tc_max_internal_pages()
                    urls_to_crawl = [f"https://{domain}"]
                    try:
                        wf_probe = WaterfallScraper()
                        probe = await wf_probe.probe_homepage_for_tc(session, domain, max_internal_pages=max_internal)
                        p_st_rec = str(probe.get("status") or "").strip().upper()
                        if p_st_rec == "NOT_WORKING" and probe.get("dns_failed"):
                            now_dns = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                            dns_slice = _make_tc_14col("NOT WORKING", "", now_dns, "FAILED", "", "", "", "", "WATERFALL_FAILED_FAILED_DNS", False, now_dns, "", "FAILED_DNS", "DNS resolution failed (apex + www)")
                            row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = dns_slice
                            LOCAL_CACHE.save_record(domain, {
                                "engineClearedStatus": "NOT WORKING",
                                "tc_status": "FAILED",
                                "tc_error_code": "FAILED_DNS",
                                "tc_error_reason": "DNS resolution failed (apex + www)",
                                "tc_signals": "WATERFALL_FAILED_FAILED_DNS",
                                "summary_status": "NO_CONTENT",
                                "updated_at": now_dns,
                            })
                            return ("SKIP", r_num, None, None)
                        if p_st_rec in ("PARKED", "REDIRECTING"):
                            return ("SKIP", r_num, None, None)
                        if probe.get("urls"):
                            urls_to_crawl = [u for u in probe["urls"][: max_internal + 1] if u] or urls_to_crawl
                    except Exception as probe_err:
                        logging.debug(f"Reconcile probe_homepage_for_tc fallback for {domain}: {probe_err}")
                    raw_jids = await asyncio.gather(
                        *(tc_client.generate_job_id(session, u_target) for u_target in urls_to_crawl),
                        return_exceptions=True,
                    )
                    gen_jids = []
                    gen_urls = []
                    for u_target, j in zip(urls_to_crawl, raw_jids):
                        if isinstance(j, str) and j.strip():
                            gen_jids.append(j.strip())
                            gen_urls.append(u_target)
                    if not gen_jids:
                        logging.warning(f"Failed to generate Tech Crawler job for {domain}; letting Waterfall handle.")
                        return ("SKIP", r_num, None, None)
                    job_id = "\n".join(gen_jids)
                    raw_urls_gen = "\n".join(gen_urls)
                    tc_job_gen_time = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                    gen_times_str = "\n".join([tc_job_gen_time] * len(gen_jids))
                    proc_statuses_str = "\n".join(["PROCESSING"] * len(gen_jids))
                    c_ts = time.time()
                    initial_slice = _make_tc_14col("", job_id, gen_times_str, proc_statuses_str, "", "", "", "", "", False, "", raw_urls_gen, "", "")
                    row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = initial_slice
                    LOCAL_CACHE.save_record(domain, {
                        "tc_job_id": job_id,
                        "tc_job_gen_time": gen_times_str,
                        "tc_url": raw_urls_gen,
                        "tc_status": proc_statuses_str,
                        "scraping_type": "Tech Crawler",
                        "updated_at": tc_job_gen_time
                    })
                    # Skip immediate 1ms track poll (mirrors foreground worker: saves 2x Tracxn API traffic)
                    return ("NEW_JOB", r_num, initial_slice, {
                        "domain": domain,
                        "row": r_num,
                        "tc_job_id": job_id,
                        "tc_job_gen_time": tc_job_gen_time,
                        "created_timestamp": c_ts,
                        "rowData": row_data
                    })

                if tc_job_gen_time:
                    try:
                        c_ts = datetime.datetime.strptime(tc_job_gen_time.splitlines()[0].strip(), "%d/%b/%Y %H:%M:%S").timestamp()
                    except Exception:
                        c_ts = None
                if c_ts is None:
                    c_ts = time.time()

                age_sec = time.time() - c_ts
                is_over_3hr = age_sec >= (3 * 3600)

                try:
                    raw_u_poll2 = safe_str(row_data[COL_TC_DONE_URL]) if len(row_data) > COL_TC_DONE_URL else ""
                    agg = await tc_client.track_multi_jobs_and_aggregate(
                        session, job_id, created_timestamp=c_ts, fetch_markdown=True, fetch_html=True, raw_urls=raw_u_poll2
                    )
                    if agg.get("all_terminal") and agg.get("any_success") and (agg.get("failed_urls") or agg.get("has_unknown_failed_url")):
                        agg = await recover_partial_tc_failures_with_waterfall(session, domain, agg)
                    elif int(agg.get("total_jobs") or 0) == 1 and agg.get("all_terminal") and agg.get("any_success"):
                        agg = await enrich_single_tc_job_with_subpages(session, domain, agg)
                    md = agg.get("aggregated_markdown") or ""
                    html_raw = agg.get("aggregated_html") or ""

                    if agg.get("any_success") and md:
                        now_ts = agg.get("tc_done_ts") or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        sheet_slice = _make_tc_14col(
                            "DONE", job_id, tc_job_gen_time, agg.get("tc_status") or "SUCCESS",
                            agg.get("tc_final_url", ""), agg.get("tc_s3_html", ""), agg.get("tc_s3_markdown", ""),
                            agg.get("tc_http_status", ""), agg.get("tc_signals", ""), True, now_ts,
                            agg.get("tc_done_url", ""), "", ""
                        )
                        row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = sheet_slice
                        LOCAL_CACHE.save_record(domain, {
                            "engineClearedStatus": "DONE",
                            "tc_job_id": job_id,
                            "tc_job_gen_time": tc_job_gen_time,
                            "tc_completed_time": now_ts,
                            "tc_url": agg.get("tc_done_url", "") or agg.get("tc_final_url", ""),
                            "tc_status": agg.get("tc_status") or "SUCCESS",
                            "scraping_type": "Tech Crawler",
                            "tc_final_url": agg.get("tc_final_url", ""),
                            "tc_s3_html": agg.get("tc_s3_html", ""),
                            "tc_s3_markdown": agg.get("tc_s3_markdown", ""),
                            "tc_http_status": agg.get("tc_http_status", ""),
                            "tc_signals": agg.get("tc_signals", ""),
                            "scrappingBeautySoup": md,
                            "tc_raw_html": html_raw,
                            "updated_at": now_ts
                        })
                        return ("SUCCESS", r_num, sheet_slice, row_data)

                    # If still in PROCESSING and not yet timed out (< 3 hours old):
                    # In TC_SINGLE_CHECK_MODE (default), NEVER retain for 15-min/3-hr polling — treat as FAILED
                    # immediately and re-queue for revamped WaterfallScraper rescue.
                    if agg.get("any_processing") and not is_over_3hr and not is_tc_single_check_mode():
                        return ("RETAIN", r_num, None, {
                            "domain": domain,
                            "row": r_num,
                            "tc_job_id": job_id,
                            "tc_job_gen_time": tc_job_gen_time,
                            "created_timestamp": c_ts,
                            "rowData": row_data
                        })

                    # Otherwise, job is terminal FAILED, S3 download failed, timed out (>= 3h),
                    # or still PROCESSING under TC_SINGLE_CHECK_MODE:
                    single_check_proc = bool(agg.get("any_processing") and is_tc_single_check_mode())
                    err_code = agg.get("tc_error_code") or (
                        "TC_STILL_PROCESSING_SINGLE_CHECK" if single_check_proc
                        else ("S3_FETCH_FAILED" if agg.get("s3_fetch_failed") else "FAILED")
                    )
                    err_reason = agg.get("tc_error_reason") or (
                        "TC_STILL_PROCESSING_SINGLE_CHECK" if single_check_proc
                        else ("S3_FETCH_FAILED" if agg.get("s3_fetch_failed") else ("TIMEOUT_3HR" if is_over_3hr else "NO_USABLE_CONTENT"))
                    )
                    final_tc_st = "FAILED" if single_check_proc else (agg.get("tc_status") or "FAILED")
                    now_ts = agg.get("tc_done_ts") or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                    sheet_slice = _make_tc_14col(
                        "To be checked", job_id, tc_job_gen_time, final_tc_st,
                        agg.get("tc_final_url", ""), agg.get("tc_s3_html", ""), agg.get("tc_s3_markdown", ""),
                        agg.get("tc_http_status", ""), agg.get("tc_signals", ""), False, now_ts,
                        agg.get("tc_done_url", ""), err_code, err_reason
                    )
                    row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = sheet_slice
                    LOCAL_CACHE.save_record(domain, {
                        "tc_job_id": job_id,
                        "tc_completed_time": now_ts,
                        "tc_status": final_tc_st,
                        "scraping_type": "Tech Crawler",
                        "tc_error_code": err_code,
                        "tc_error_reason": err_reason,
                        "updated_at": now_ts
                    })
                    needs_wf = not is_permanent_tc_dns_error(err_code, err_reason)
                    return ("FAILED", r_num, sheet_slice, row_data if needs_wf else None)

                except Exception as e:
                    logging.debug(f"Error checking candidate {job_id} for {domain}: {e}")
                    err_code = "FAILED"
                    err_reason = str(e)
                    now_ts = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                    sheet_slice = _make_tc_14col(
                        "To be checked", job_id, tc_job_gen_time, "FAILED",
                        "", "", "", "", "", False, now_ts, "", err_code, err_reason
                    )
                    row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = sheet_slice
                    LOCAL_CACHE.save_record(domain, {
                        "tc_job_id": job_id,
                        "tc_completed_time": now_ts,
                        "tc_status": "FAILED",
                        "scraping_type": "Tech Crawler",
                        "tc_error_code": err_code,
                        "tc_error_reason": err_reason,
                        "updated_at": now_ts
                    })
                    return ("FAILED", r_num, sheet_slice, None)

        tasks = [_check_one_candidate(r_num, r) for r_num, r in batch]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        for res in results:
            if res and not isinstance(res, Exception):
                outcome, r_num, sheet_slice, item = res
                if outcome == "SKIP":
                    continue
                target_col_cand = COL_CRAWLING_STATUS + 1
                if outcome == "SUCCESS":
                    resolved_success += 1
                    if sheet_write_queue:
                        await sheet_write_queue.put((r_num, target_col_cand, sheet_slice))
                    elif client:
                        try: await write_sheet_data(client, SHEET_ID, sheet_name, [sheet_slice], r_num, target_col_cand)
                        except Exception: pass
                    if domain_queue is not None and item:
                        idx = r_num - start_row_num
                        await domain_queue.put((idx, item))
                        logging.info(f"⚡ [Auto Re-Queue] Newly scraped domain '{item[0]}' from row {r_num} fed into NIM pipeline")
                elif outcome == "FAILED":
                    resolved_failed += 1
                    if sheet_write_queue:
                        await sheet_write_queue.put((r_num, target_col_cand, sheet_slice))
                    elif client:
                        try: await write_sheet_data(client, SHEET_ID, sheet_name, [sheet_slice], r_num, target_col_cand)
                        except Exception: pass
                    # Re-queue non-DNS-dead TC failures / S3 fetch misses so foreground Waterfall immediately rescues them
                    if domain_queue is not None and item:
                        idx = r_num - start_row_num
                        await domain_queue.put((idx, item))
                        logging.info(f"🌊 [Auto Re-Queue Waterfall] Re-queued TC-failed live domain '{item[0]}' (row {r_num}) for Waterfall fallback")
                elif outcome in ("RETAIN", "NEW_JOB") and item:
                    if outcome == "NEW_JOB" and sheet_slice:
                        if sheet_write_queue:
                            await sheet_write_queue.put((r_num, target_col_cand, sheet_slice))
                        elif client:
                            try: await write_sheet_data(client, SHEET_ID, sheet_name, [sheet_slice], r_num, target_col_cand)
                            except Exception: pass
                    pending_retained.append(item)

        processed_so_far = min((b_idx + 1) * batch_size, total_candidates)
        try:
            with _PROGRESS_LOCK:
                if os.path.exists(PROGRESS_FILE):
                    with open(PROGRESS_FILE, 'r') as pf:
                        pdata = json.load(pf)
                    pdata['pending_tc'] = len(pending_retained)
                    pdata['stage_details'] = f"Streaming active | Reconciling TC jobs: batch {batch_num}/{num_batches} ({processed_so_far}/{total_candidates} checked | {resolved_success} SUCCESS, {resolved_failed} FAILED)"
                    pdata['tc_success'] = base_tc_success + resolved_success
                    pdata['scraped_count'] = base_scraped + resolved_success + resolved_failed
                    pdata['success'] = pdata['tc_success']
                    tmp_path = f"{PROGRESS_FILE}.tmp.{os.getpid()}"
                    with open(tmp_path, 'w') as pf:
                        json.dump(pdata, pf)
                    os.replace(tmp_path, PROGRESS_FILE)
        except Exception:
            pass
        logging.info(
            f"🔄 Batch {batch_num}/{num_batches} ({len(batch)} jobs) sweep complete: "
            f"+{resolved_success} SUCCESS, +{resolved_failed} FAILED, {len(pending_retained)} pending (<3h)"
        )
        # Yield briefly between batches to prevent CPU spikes and prioritize streaming workers
        await asyncio.sleep(0.5)

    logging.info(
        f"✅ Startup Tech Crawler sweep complete! Total checked: {total_candidates} | "
        f"Resolved to SUCCESS: {resolved_success} | Marked FAILED (>3h): {resolved_failed} | "
        f"Retained for 15m polling loop (<3h): {len(pending_retained)}"
    )
    return pending_retained


async def recheck_unprocessed_tc_failed_candidates(
    session,
    rows,
    client,
    SHEET_ID,
    sheet_name,
    start_row_num=3,
    sheet_write_queue=None,
    domain_queue=None,
    active_waterfall_in_flight=None,
    batch_size=50
) -> int:
    """
    Every 30 minutes:
    Rechecks all failed cases for Tech Crawler with the same job ID that have been received as
    inputs by the waterfall worker but have not yet been processed by it.
    Writes error code to Col AG (idx 32) and error reason to Col AH (idx 33).
    Once AG/AH are populated, these cases need not be retried via TC but only via waterfall scraper.
    If TC succeeded with valid S3 markdown in the meantime, downloads markdown, updates row/cache/sheet to SUCCESS,
    and fast-tracks directly to NIM.
    """
    candidates = []
    in_flight = active_waterfall_in_flight or set()
    for idx, r in enumerate(rows):
        if not r or not r[0]:
            continue
        if len(r) < TOTAL_SCHEMA_COLUMNS:
            r.extend([""] * (TOTAL_SCHEMA_COLUMNS - len(r)))
        if is_eligible_for_tc_30min_recheck(r, in_flight):
            candidates.append((start_row_num + idx, r))

    if not candidates:
        logging.info("⏰ [30-Min Periodic TC Recheck] No eligible candidate rows found.")
        return 0

    total_candidates = len(candidates)
    logging.info(f"⏰ [30-Min Periodic TC Recheck] Rechecking {total_candidates} eligible rows in batches of {batch_size}...")

    tc_client = TechCrawlerClient(token_rotator=TRACXN_KEY_MANAGER) if 'TRACXN_KEY_MANAGER' in globals() else TechCrawlerClient(token=Tracxn_API_Token)
    recheck_sem = asyncio.Semaphore(15)

    num_batches = (total_candidates + batch_size - 1) // batch_size
    recovered_success = 0
    tagged_terminal_failed = 0

    for b_idx in range(num_batches):
        if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_pre_cutoff_window():
            break

        batch = candidates[b_idx * batch_size : (b_idx + 1) * batch_size]

        async def _check_one(r_num, row_data):
            nonlocal recovered_success, tagged_terminal_failed
            async with recheck_sem:
                domain = row_data[0].strip()
                if not is_eligible_for_tc_30min_recheck(row_data, in_flight):
                    return

                rec_30m = LOCAL_CACHE.get_record(domain) if 'LOCAL_CACHE' in globals() else None
                job_id = (safe_str(row_data[COL_TC_JOB_ID]) if len(row_data) > COL_TC_JOB_ID else "").strip() or str((rec_30m or {}).get("tc_job_id") or "").strip()
                tc_job_gen_time = (safe_str(row_data[COL_TC_TIMESTAMP]) or str((rec_30m or {}).get("tc_job_gen_time") or "")).strip()
                if not job_id:
                    return
                try:
                    raw_u_30m = (safe_str(row_data[COL_TC_DONE_URL]) if len(row_data) > COL_TC_DONE_URL else "").strip() or str((rec_30m or {}).get("tc_url") or "").strip()
                    agg = await tc_client.track_multi_jobs_and_aggregate(
                        session, job_id, fetch_markdown=True, fetch_html=True, raw_urls=raw_u_30m
                    )
                    if agg.get("all_terminal") and agg.get("any_success") and (agg.get("failed_urls") or agg.get("has_unknown_failed_url")):
                        agg = await recover_partial_tc_failures_with_waterfall(session, domain, agg)
                    elif int(agg.get("total_jobs") or 0) == 1 and agg.get("all_terminal") and agg.get("any_success"):
                        agg = await enrich_single_tc_job_with_subpages(session, domain, agg)
                    md = agg.get("aggregated_markdown") or ""
                    html_raw = agg.get("aggregated_html") or ""

                    # Case A: TC succeeded with valid Markdown!
                    if agg.get("any_success") and md and len(md.strip()) >= 50:
                        now_ts = agg.get("tc_done_ts") or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        sheet_slice = [
                            "DONE", job_id, tc_job_gen_time, agg.get("tc_status") or "SUCCESS",
                            agg.get("tc_final_url", ""), agg.get("tc_s3_html", ""), agg.get("tc_s3_markdown", ""),
                            agg.get("tc_http_status", ""), agg.get("tc_signals", ""),
                            "Raw Data Appended - csv only", now_ts, agg.get("tc_done_url", "") or agg.get("tc_final_url", ""),
                            "", ""
                        ]
                        row_data[COL_CRAWLING_STATUS : COL_ERROR_REASON + 1] = sheet_slice
                        LOCAL_CACHE.save_record(domain, {
                            "engineClearedStatus": "DONE",
                            "tc_job_id": job_id,
                            "tc_job_gen_time": tc_job_gen_time,
                            "tc_completed_time": now_ts,
                            "tc_url": agg.get("tc_done_url", "") or agg.get("tc_final_url", ""),
                            "tc_status": agg.get("tc_status") or "SUCCESS",
                            "scraping_type": "Tech Crawler",
                            "tc_final_url": agg.get("tc_final_url", ""),
                            "tc_s3_html": agg.get("tc_s3_html", ""),
                            "tc_s3_markdown": agg.get("tc_s3_markdown", ""),
                            "tc_http_status": agg.get("tc_http_status", ""),
                            "tc_signals": agg.get("tc_signals", ""),
                            "tc_error_code": "",
                            "tc_error_reason": "",
                            "scrappingBeautySoup": md,
                            "tc_raw_html": html_raw,
                            "updated_at": now_ts
                        })
                        col_t_1idx = COL_CRAWLING_STATUS + 1
                        if sheet_write_queue:
                            await sheet_write_queue.put((r_num, col_t_1idx, sheet_slice))
                        elif client:
                            try: await write_sheet_data(client, SHEET_ID, sheet_name, [sheet_slice], r_num, col_t_1idx)
                            except Exception: pass
                        recovered_success += 1
                        if domain_queue is not None:
                            idx = r_num - start_row_num
                            await domain_queue.put((idx, row_data))
                            logging.info(f"🎉 [30-Min TC Recheck] Recovered {domain} (row {r_num}) via TC! Enqueued directly to NIM.")
                        return

                    # Case B: TC returned terminal error, HTTP error, S3 fetch miss, or SUCCESS with 0 bytes
                    err_c = agg.get("tc_error_code", "")
                    err_r = agg.get("tc_error_reason", "")
                    s3_failed = bool(agg.get("s3_fetch_failed"))
                    if err_c or err_r or s3_failed or not agg.get("any_processing"):
                        err_code = err_c or ("S3_FETCH_FAILED" if s3_failed else "FAILED")
                        err_reason = err_r or ("S3_FETCH_FAILED" if s3_failed else "NO_USABLE_CONTENT")
                        now_ts = agg.get("tc_done_ts") or datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        row_data[COL_TC_DONE_TIMESTAMP] = now_ts
                        row_data[COL_TC_STATUS] = agg.get("tc_status") or "FAILED"
                        row_data[COL_ERROR_CODE] = err_code
                        row_data[COL_ERROR_REASON] = err_reason
                        LOCAL_CACHE.save_record(domain, {
                            "tc_job_id": job_id,
                            "tc_completed_time": now_ts,
                            "tc_status": agg.get("tc_status") or "FAILED",
                            "scraping_type": "Tech Crawler",
                            "tc_error_code": err_code,
                            "tc_error_reason": err_reason,
                            "updated_at": now_ts
                        })
                        st_slice = [err_code, err_reason]
                        col_af_1idx = COL_ERROR_CODE + 1
                        if sheet_write_queue:
                            await sheet_write_queue.put((r_num, col_af_1idx, st_slice))
                        elif client:
                            try: await write_sheet_data(client, SHEET_ID, sheet_name, [st_slice], r_num, col_af_1idx)
                            except Exception: pass
                        tagged_terminal_failed += 1
                        if domain_queue is not None and not is_permanent_tc_dns_error(err_code, err_reason):
                            idx = r_num - start_row_num
                            await domain_queue.put((idx, row_data))
                            logging.info(f"🌊 [30-Min TC Recheck -> Waterfall] Re-queued live domain {domain} (row {r_num}, reason={err_reason[:40]}) for Waterfall fallback.")
                        logging.debug(f"Tagged row {r_num} ({domain}) with TC error code={err_code}, reason={err_reason}")

                except Exception as ex:
                    logging.debug(f"Error checking candidate {job_id} for {domain}: {ex}")

        tasks = [_check_one(r_num, r) for r_num, r in batch]
        await asyncio.gather(*tasks, return_exceptions=True)

    logging.info(
        f"⏰ [30-Min Periodic TC Recheck Complete] {recovered_success} recovered to SUCCESS, "
        f"{tagged_terminal_failed} tagged with Col S/T error details."
    )
    return recovered_success + tagged_terminal_failed



async def Integrated_Extract_domains(
    client,
    SHEET_ID,
    EXTRACTING_SHEET_NAME,
    cache_id_IF_Prediction,
    token_IF_Prediction,
    date_IF_Prediction,
    status_IF_Prediction,
    exp_date_IF_Prediction,
    config_funnel_prompt,
    config_funnel_id_prompt,
    config_funnel_name_prompt,
    config_funnel_name_Feed_Cached_prompt,
    config_funnel_name_Feed_Cached_API_Token,
    config_funnel_name_Feed_Cached_Model,
    config_funnel_name_Feed_Cached_Gen_Date,
    config_funnel_name_Feed_Cached_Final_Status,
    token_rotator,
    start_row_num=3,
    mode="full",
):

    pf_data = await read_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, start_row=start_row_num)

    # 🚀 HIGH-SPEED BULK STARTUP CACHE-TO-SHEET SYNC
    # Instead of trickling cached rows through queues one by one over 30 minutes,
    # scan pf_data against LOCAL_CACHE, identify all completed domains missing in sheet,
    # and flush them in bulk contiguous chunks of up to 500 rows (or 4 MB) in one go!
    try:
        if mode in ("full", "phase2", "phase3", "phase4"):
            await bulk_sync_cache_to_sheet(
                client=client,
                sheet_id=SHEET_ID,
                sheet_name=EXTRACTING_SHEET_NAME,
                pf_data=pf_data,
                local_cache=LOCAL_CACHE,
                write_sheet_fn=write_sheet_data,
                batch_write_ranges_fn=batch_write_sheet_ranges,
                start_row_num=start_row_num,
                max_chunk_rows=1000,
                max_chunk_bytes=8 * 1024 * 1024,
                max_ranges_per_batch=500,
            )
    except Exception as b_ex:
        logging.error(f"Error during startup bulk cache sync: {b_ex}")

    total_domains = sum(1 for r in pf_data if r and safe_str(r[0]).strip())
    tc_col_idx = COL_SCRAPING_STATUS
    gemini_col_idx = OP_IDX_FEED_NUM
    tracxn_col_idx = OP_IDX_CF_IF_STATUS

    pre_tc_scraped = 0
    pre_tc_failed = 0
    pre_nim_success = 0
    pre_nim_no_content = 0
    for r in pf_data:
        if not r or not safe_str(r[0]).strip():
            continue
        dom_k = safe_str(r[0]).strip().lower()
        c_rec = LOCAL_CACHE.get_record(dom_k) if 'LOCAL_CACHE' in globals() else None
        st_tc = (safe_str(r[COL_SCRAPING_STATUS]) if len(r) > COL_SCRAPING_STATUS else str((c_rec or {}).get("tc_status") or "")).strip().upper()
        raw_c = str((c_rec or {}).get("scrappingBeautySoup") or "").strip()
        if st_tc.startswith("SUCCESS") or raw_c:
            pre_tc_scraped += 1
        elif st_tc == "FAILED":
            pre_tc_failed += 1
        sum_st = str((c_rec or {}).get("summary_status") or "").strip().upper()
        sum_txt = str((c_rec or {}).get("output_data_summery") or "").strip()
        ld_txt = safe_str(r[COL_LD]) if len(r) > COL_LD else ""
        if sum_st == "SUCCESS" or len(sum_txt) > 10 or len(ld_txt.strip()) > 10:
            pre_nim_success += 1
        elif sum_st in ("NO_CONTENT", "FAILED_NO_CONTENT"):
            pre_nim_no_content += 1
    pre_tc_completed = min(total_domains, pre_tc_scraped + pre_tc_failed)
    pre_nim_completed = min(pre_tc_scraped, pre_nim_success + pre_nim_no_content)

    pre_gemini_if = sum(1 for r in pf_data if len(r) > OP_IDX_IF_NUM and safe_str(r[OP_IDX_IF_NUM]).strip())
    pre_gemini_feed = sum(1 for r in pf_data if len(r) > OP_IDX_FEED_NUM and safe_str(r[OP_IDX_FEED_NUM]).strip())
    pre_gemini_completed = max(pre_gemini_if, pre_gemini_feed)

    pre_completed = sum(1 for r in pf_data if is_row_tracxn_movement_completed(r))
    pre_pf_completed = sum(1 for r in pf_data if len(r) > OP_IDX_IF_PF_STATUS and safe_str(r[OP_IDX_IF_PF_STATUS]).strip().upper() in ("DONE", "YES", "TRUE", "MOVED", "MOVED_OUT"))
    pre_eligible_completed = sum(1 for r in pf_data if is_row_eligible_for_next_dept(r))

    processed = 0
    success_count = pre_tc_scraped
    fail_count = 0
    tc_completed_count = pre_tc_completed
    nim_completed_count = pre_nim_completed
    gemini_completed_count = pre_gemini_completed
    tracxn_completed_count = pre_completed
    pf_completed_count = pre_pf_completed
    eligible_completed_count = pre_eligible_completed
    phase_title = f"Phase 1: Initial Crawl & Predictions ({mode})" if mode == "full" else f"Mode: {mode.upper()}"
    update_progress_file(
        tracxn_completed_count, total_domains, success_count, fail_count,
        phase=phase_title,
        stage_details=f"Starting batch processing of {total_domains} rows ({pre_completed} already completed)...",
        pending_tc=0, mode=mode,
        scraped_count=tc_completed_count,
        tc_success=pre_tc_scraped,
        nim_count=nim_completed_count,
        gemini_count=gemini_completed_count,
        tracxn_count=tracxn_completed_count,
        fully_completed=tracxn_completed_count,
        pf_completed=pf_completed_count,
        eligible_completed=eligible_completed_count
    )

    semaphore = asyncio.Semaphore(MAX_WORKERS)
    pending_tech_crawler_jobs = []

    if mode == "phase1":
        target_start_col = COL_CRAWLING_STATUS + 1  # Col T (20): T..AG (14 cols)
        expected_cols = 14
    elif mode == "phase2":
        target_start_col = COL_CRAWLING_STATUS + 1  # Col T (20): T..AI (16 cols incl. SD/LD)
        expected_cols = 16
    else:
        target_start_col = COL_ENGINE_PICKED_TIME + 1  # Col R (18): R..BJ (45 cols)
        expected_cols = TOTAL_SCHEMA_COLUMNS - COL_ENGINE_PICKED_TIME

    sheet_write_queue = asyncio.Queue(maxsize=2000)

    # Size worker pools before TCPConnector so keep-alive sockets are never starved
    sharded_key_count = token_rotator.get_total_keys() if token_rotator else 17
    default_nim_workers = max(2, sharded_key_count * 2)
    num_nim_workers = min(int(os.getenv("MAX_NIM_WORKERS", str(default_nim_workers))), max(1, len(pf_data)))
    max_gemini_allowed = int(os.getenv("MAX_GEMINI_WORKERS", "50"))
    num_downstream_workers = calculate_dynamic_downstream_workers(
        num_nim_workers=num_nim_workers,
        queue_size=0,
        max_allowed=min(max_gemini_allowed, max(1, len(pf_data)))
    )

    connector = aiohttp.TCPConnector(
        limit=max(200, (num_nim_workers + num_downstream_workers) * 3),
        limit_per_host=max(100, (num_nim_workers + num_downstream_workers) * 2),
        ttl_dns_cache=300,
        ssl=get_nim_ssl_context(),
    )
    FLUSH_FILE = os.path.join(_SHEET_DIR if _SHEET_DIR else os.path.dirname(__file__), ".flush_requested")
    # Clear stale .flush_requested left over from a prior night when starting outside 23:30-00:05 IST
    if os.path.exists(FLUSH_FILE) and not is_nim_drain_cutoff_window() and not is_5am_ist_cutoff():
        try:
            os.remove(FLUSH_FILE)
            logging.warning(f"🧹 Removed stale {FLUSH_FILE} outside 23:30-00:05 IST flush window.")
        except Exception:
            pass
    async with aiohttp.ClientSession(headers=mainheaders, connector=connector) as session:
        # Background non-blocking Google Sheets writer
        def _sanitize_val(v):
            if isinstance(v, str) and len(v) > 49000:
                return v[:49000]
            return v

        def _apply_buf_to_pf_data(buf_items):
            for r_num, c_num, val in buf_items:
                idx = r_num - start_row_num
                if 0 <= idx < len(pf_data):
                    row_ref = pf_data[idx]
                    c_idx = c_num - 1
                    vals_list = val if isinstance(val, list) else [val]
                    needed_len = max(TOTAL_SCHEMA_COLUMNS, c_idx + len(vals_list))
                    if len(row_ref) < needed_len:
                        row_ref.extend([""] * (needed_len - len(row_ref)))
                    for offset, cell_val in enumerate(vals_list):
                        row_ref[c_idx + offset] = _sanitize_val(cell_val)

        async def _flush_sheet_buffer(buf):
            if not buf:
                return

            # Keep in-memory pf_data synchronized so local_sheet.csv reflects every queued update
            _apply_buf_to_pf_data(buf)

            # If Google Sheets is in document-too-large circuit breaker state, skip GSheet writes and record to pending sync
            if GSHEET_CIRCUIT_BREAKER.should_skip_gsheet():
                for r_num, c_num, val in buf:
                    GSHEET_CIRCUIT_BREAKER.record_pending_sync(PENDING_SYNC_FILE, "unknown", r_num, c_num, val)
                if _SHEET_DIR and pf_data:
                    await asyncio.to_thread(persist_local_sheet_csv, _SHEET_DIR, pf_data)
                return

            # Deduplicate buffer keeping latest update per (row_number, col_number)
            deduped = {}
            for r_num, c_num, val in buf:
                deduped[(r_num, c_num)] = val

            by_col = {}
            for (r_num, c_num), val in deduped.items():
                sanitized_val = [_sanitize_val(x) for x in val] if isinstance(val, list) else _sanitize_val(val)
                by_col.setdefault(c_num, []).append((r_num, sanitized_val))

            all_grouped_blocks = []  # list of (c_num, grp)
            all_ranges = []  # list of (start_r, c_num, chunk_rows)
            for c_num, items in by_col.items():
                items.sort(key=lambda x: x[0])
                groups = []
                curr_grp = [items[0]]
                for it in items[1:]:
                    prev_w = len(curr_grp[-1][1]) if isinstance(curr_grp[-1][1], list) else 1
                    curr_w = len(it[1]) if isinstance(it[1], list) else 1
                    if it[0] == curr_grp[-1][0] + 1 and len(curr_grp) < 1000 and curr_w == prev_w:
                        curr_grp.append(it)
                    else:
                        groups.append(curr_grp)
                        curr_grp = [it]
                groups.append(curr_grp)
                for grp in groups:
                    start_r = grp[0][0]
                    chunk_rows = [x[1] if isinstance(x[1], list) else [x[1]] for x in grp]
                    all_grouped_blocks.append((c_num, grp, start_r, chunk_rows))
                    all_ranges.append((start_r, c_num, chunk_rows))

            if all_ranges:
                try:
                    await batch_write_sheet_ranges(client, SHEET_ID, EXTRACTING_SHEET_NAME, all_ranges)
                    return
                except Exception as batch_ex:
                    if GSHEET_CIRCUIT_BREAKER.handle_error(batch_ex):
                        for c_num, grp, _, _ in all_grouped_blocks:
                            for r_num, val in grp:
                                GSHEET_CIRCUIT_BREAKER.record_pending_sync(PENDING_SYNC_FILE, "unknown", r_num, c_num, val)
                        if _SHEET_DIR and pf_data:
                            await asyncio.to_thread(persist_local_sheet_csv, _SHEET_DIR, pf_data)
                        return
                    logging.warning(
                        f"Combined batch_update ({len(all_ranges)} ranges) failed ({batch_ex}). "
                        "Falling back to per-group writes..."
                    )

            for c_num, grp, start_r, chunk_rows in all_grouped_blocks:
                try:
                    await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, chunk_rows, start_r, c_num)
                    await asyncio.sleep(0.05)
                except Exception as ex:
                    if GSHEET_CIRCUIT_BREAKER.handle_error(ex):
                        for r_num, val in grp:
                            GSHEET_CIRCUIT_BREAKER.record_pending_sync(PENDING_SYNC_FILE, "unknown", r_num, c_num, val)
                        if _SHEET_DIR and pf_data:
                            await asyncio.to_thread(persist_local_sheet_csv, _SHEET_DIR, pf_data)
                        return

                    logging.warning(f"Batch write failed for rows {start_r}-{start_r + len(chunk_rows)-1} col {c_num}: {ex}. Trying chunked fallback (5 rows)...")
                    # Chunked fallback in batches of 5 to isolate rogue rows (inspired by publishing-sr)
                    chunk_size = 5
                    for ci in range(0, len(chunk_rows), chunk_size):
                        sub_rows = chunk_rows[ci : ci + chunk_size]
                        sub_start = start_r + ci
                        try:
                            await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, sub_rows, sub_start, c_num)
                            await asyncio.sleep(0.05)
                        except Exception as sub_ex:
                            if GSHEET_CIRCUIT_BREAKER.handle_error(sub_ex):
                                for r_num, val in grp:
                                    GSHEET_CIRCUIT_BREAKER.record_pending_sync(PENDING_SYNC_FILE, "unknown", r_num, c_num, val)
                                if _SHEET_DIR and pf_data:
                                    await asyncio.to_thread(persist_local_sheet_csv, _SHEET_DIR, pf_data)
                                break
                            logging.error(f"Chunked fallback failed for rows {sub_start}-{sub_start + len(sub_rows)-1} col {c_num}: {sub_ex}")

        async def sheet_writer_worker():
            buffer = []
            last_flush = time.time()
            while True:
                try:
                    try:
                        item = await asyncio.wait_for(sheet_write_queue.get(), timeout=1.0)
                        if item is None:
                            break
                        buffer.append(item)
                        sheet_write_queue.task_done()
                    except asyncio.TimeoutError:
                        pass

                    now = time.time()
                    in_pre_cutoff = is_pre_cutoff_window() or is_5am_ist_cutoff()
                    flush_threshold = 25 if in_pre_cutoff else 200
                    flush_interval = 5.0 if in_pre_cutoff else 20.0

                    if buffer and (len(buffer) >= flush_threshold or (now - last_flush) >= flush_interval):
                        await _flush_sheet_buffer(buffer)
                        buffer.clear()
                        last_flush = time.time()
                except Exception as e:
                    logging.error(f"Error in sheet_writer_worker: {e}")

            if buffer:
                await _flush_sheet_buffer(buffer)
                buffer.clear()

        writer_task = asyncio.create_task(sheet_writer_worker())

        # Decoupled SEDA Two-Stage Architecture
        # Stage 1: Fast Dedicated NIM Summarizer Producer Pool + Decoupled Scrape Pool
        # Stage 2: High-Throughput Gemini Predictions & Tracxn Movements Consumer Pool
        total_sheet_workers = num_nim_workers + num_downstream_workers + 1
        nim_semaphore = asyncio.Semaphore(num_nim_workers)
        scrape_semaphore = asyncio.Semaphore(max(12, num_nim_workers))
        downstream_semaphore = asyncio.Semaphore(num_downstream_workers)
        active_waterfall_in_flight = set()

        # Update progress immediately with live dynamic worker counts
        update_progress_file(
            tracxn_completed_count, total_domains, success_count, fail_count,
            phase=phase_title,
            stage_details=f"Pipelined: {nim_completed_count}/{total_domains} summarized | {tracxn_completed_count}/{total_domains} fully completed ({tc_completed_count} resolved)",
            pending_tc=len(pending_tech_crawler_jobs),
            mode=mode,
            scraped_count=tc_completed_count,
            tc_success=success_count,
            nim_count=nim_completed_count,
            gemini_count=gemini_completed_count,
            tracxn_count=tracxn_completed_count,
            active_workers=total_sheet_workers,
            nim_workers=num_nim_workers,
            downstream_workers=num_downstream_workers,
            fully_completed=tracxn_completed_count,
            pf_completed=pf_completed_count,
            force=True,
        )

        domain_queue = asyncio.Queue(maxsize=max(2000, len(pf_data) + 500))
        # Fast-Track Prioritization:
        # Tier 0: Uncompleted domains with existing NIM summary ready for immediate Gemini & Tracxn movement
        # Tier 1: Uncompleted domains with existing scraped markdown ready for immediate NIM summarization
        # Tier 2: Uncompleted domains needing initial Tech Crawler job generation or crawling
        # Tier 3: Completed or empty domains (handled quickly by skip)
        presummarized_items = []
        priority_items = []
        regular_items = []
        completed_items = []

        seen_initial_domains = set()
        for idx, r in enumerate(pf_data):
            if not r or not r[0] or is_row_fully_completed(r):
                completed_items.append((idx, r))
                continue

            dom_k = safe_str(r[0]).strip().lower()
            # Deduplicate duplicate rows in pf_data once at startup (without dropping later legitimate re-queues!)
            if dom_k in seen_initial_domains:
                completed_items.append((idx, r))
                continue
            seen_initial_domains.add(dom_k)

            c_rec = LOCAL_CACHE.get_record(dom_k) if 'LOCAL_CACHE' in globals() else None
            tc_status = (safe_str(r[COL_SCRAPING_STATUS]) if len(r) > COL_SCRAPING_STATUS else str((c_rec or {}).get("tc_status") or "")).strip().upper()
            tc_s3_md = str((c_rec or {}).get("tc_s3_markdown") or "").strip()
            raw_scraped = str((c_rec or {}).get("scrappingBeautySoup") or "").strip()
            nim_txt = str((c_rec or {}).get("output_data_summery") or "").strip()
            nim_st = str((c_rec or {}).get("summary_status") or "").strip().upper()

            # Tier 0: Valid existing NIM summary ready for Gemini/Tracxn
            if len(nim_txt) > 20 and nim_st == "SUCCESS" and not nim_txt.startswith("http"):
                presummarized_items.append((idx, r))
            # Tier 1: Truly pre-scraped with usable raw content OR TC succeeded with S3 markdown link ready for NIM
            elif (
                ((len(raw_scraped) >= 50 or raw_scraped == "Raw Data Appended - csv only") and raw_scraped != "['Website is not working.']")
                or (tc_status.startswith("SUCCESS") and bool(tc_s3_md) and is_valid_s3_url(tc_s3_md))
            ):
                priority_items.append((idx, r))
            # Tier 2: Needs Phase 1 scraping (Tech Crawler or Waterfall Scraper)
            else:
                regular_items.append((idx, r))

        # Tier -1: Fast Async DNS Pre-Filter over unscraped domains without an existing TC job ID
        # Eliminates confirmed NXDOMAIN (apex + www) in <10s with 0 Tracxn API calls and 0 browser boots.
        dns_candidates = []
        for idx_d, r_d in regular_items:
            dk = safe_str(r_d[0]).strip().lower()
            cr = LOCAL_CACHE.get_record(dk) if 'LOCAL_CACHE' in globals() else None
            has_jid = bool((safe_str(r_d[COL_TC_JOB_ID]) if len(r_d) > COL_TC_JOB_ID else "").strip() or str((cr or {}).get("tc_job_id") or "").strip())
            cur_st = (safe_str(r_d[COL_CRAWLING_STATUS]) if len(r_d) > COL_CRAWLING_STATUS else str((cr or {}).get("engineClearedStatus") or "")).strip().upper()
            if dk and not has_jid and cur_st not in TERMINAL_SKIP_STATUSES:
                dns_candidates.append((idx_d, r_d, dk))
        if dns_candidates:
            try:
                dns_t0 = time.time()
                dns_map = await batch_dns_prefilter([dk for _, _, dk in dns_candidates], concurrency=200, timeout_sec=4.0)
                dead_dns_set = {dk for dk, alive in dns_map.items() if alive is False}
                if dead_dns_set:
                    now_dns_ts = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                    kept_regular = []
                    non_p0_dns_snooze_jobs = []
                    can_snooze_dns = (
                        os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").lower() == "true"
                        and not is_tracxn_write_cutoff_window()
                        and not is_5am_ist_cutoff()
                        and 'TRACXN_CLIENT' in globals()
                        and TRACXN_CLIENT is not None
                    )
                    for idx_d, r_d in regular_items:
                        dk = safe_str(r_d[0]).strip().lower()
                        if dk in dead_dns_set:
                            row_num_d = start_row_num + idx_d
                            is_p0_d = is_p0_payload(r_d)
                            man_dns_d = "Discovery - Manual" if is_p0_d else ""
                            dns_rec = {
                                "engineClearedStatus": "NOT WORKING",
                                "tc_status": "FAILED",
                                "tc_error_code": "FAILED_DNS",
                                "tc_error_reason": "DNS resolution failed (async pre-filter apex + www)",
                                "tc_signals": "WATERFALL_FAILED_FAILED_DNS",
                                "summary_status": "NO_CONTENT",
                                "updated_at": now_dns_ts,
                            }
                            if man_dns_d:
                                dns_rec["manual_team"] = man_dns_d
                            LOCAL_CACHE.save_record(dk, dns_rec)
                            dns_14col = [
                                "NOT WORKING", "", now_dns_ts, "FAILED", "", "", "", "",
                                "WATERFALL_FAILED_FAILED_DNS", "", now_dns_ts, "",
                                "FAILED_DNS", "DNS resolution failed (async pre-filter apex + www)",
                            ]
                            await sheet_write_queue.put((row_num_d, COL_CRAWLING_STATUS + 1, dns_14col))
                            if man_dns_d:
                                await sheet_write_queue.put((row_num_d, COL_MANUAL_WORK + 1, [man_dns_d]))
                            elif can_snooze_dns:
                                dpid_d = safe_str(r_d[10]).strip() if len(r_d) > 10 else ""
                                if dpid_d:
                                    src_fid_d = safe_str(r_d[2]).strip() if len(r_d) > 2 else ""
                                    if not src_fid_d or src_fid_d == "-":
                                        src_fid_d = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id())
                                    fg_id_d = safe_str(r_d[4]).strip() if len(r_d) > 4 else ""
                                    f_id_d = safe_str(r_d[6]).strip() if len(r_d) > 6 else ""
                                    non_p0_dns_snooze_jobs.append((dk, row_num_d, dpid_d, src_fid_d, fg_id_d, f_id_d))
                            completed_items.append((idx_d, r_d))
                        else:
                            kept_regular.append((idx_d, r_d))
                    if non_p0_dns_snooze_jobs:
                        dns_sn_sem = asyncio.Semaphore(10)
                        async def _snooze_dns_one(job_tup):
                            dk_s, rn_s, dp_s, sf_s, fg_s, fi_s = job_tup
                            if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                                return
                            async with dns_sn_sem:
                                try:
                                    tok_d = await TRACXN_CLIENT._acquire_token()
                                    res_d = await TRACXN_CLIENT.snooze_domain_safe(
                                        session, dp_s, sf_s, fg_s, fi_s,
                                        "Website not working (FAILED_DNS) - snoozed for 90 days",
                                        token=tok_d, snooze_days="90",
                                    )
                                    res_u = str(res_d).strip().upper()
                                    st_sn = "SNOOZED" if res_u in ("YES", "TRUE") else ("SKIPPED_UNASSIGNABLE" if res_u == "UNASSIGNABLE" else "")
                                    if st_sn:
                                        sn_ts = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                                        LOCAL_CACHE.save_record(dk_s, {"cf_if_status": st_sn, "cf_if_time": sn_ts, "updated_at": sn_ts})
                                        await sheet_write_queue.put((rn_s, COL_WRITE_API_STATUS + 1, [st_sn, sn_ts]))
                                except Exception as _dsn_e:
                                    logging.debug(f"Tier -1 DNS snooze warning for {dk_s}: {_dsn_e}")
                        await asyncio.gather(*(_snooze_dns_one(j) for j in non_p0_dns_snooze_jobs), return_exceptions=True)
                    regular_items = kept_regular
                    logging.info(
                        f"⚡ [Tier -1 Async DNS Pre-Filter] Fast-failed {len(dead_dns_set)} confirmed NXDOMAIN domains "
                        f"(enqueued to sheet_write_queue; {len(non_p0_dns_snooze_jobs)} Non-P0 90d snoozed) "
                        f"out of {len(dns_candidates)} checked in {time.time() - dns_t0:.1f}s (0 TC calls, 0 browsers)."
                    )
            except Exception as dns_err:
                logging.warning(f"Tier -1 Async DNS pre-filter skipped due to error: {dns_err}")

        logging.info(
            f"🚀 [Queue Partitioning] {len(presummarized_items)} pre-summarized domains ready for instant Gemini/Tracxn | "
            f"{len(priority_items)} pre-scraped domains fast-tracked for NIM | "
            f"{len(regular_items)} domains queued for scraping ({get_scraping_strategy()}) | {len(completed_items)} completed/dead-DNS"
        )
        for item in presummarized_items:
            await domain_queue.put(item)
        for item in priority_items:
            await domain_queue.put(item)
        for item in regular_items:
            await domain_queue.put(item)
        for item in completed_items:
            await domain_queue.put(item)

        # Clear partition arrays immediately to free memory of raw data strings
        presummarized_items.clear()
        priority_items.clear()
        regular_items.clear()
        completed_items.clear()

        # Bounded decoupled queue (maxsize 500) provides RAM backpressure without starving Stage 2 consumers
        summarized_queue = asyncio.Queue(maxsize=500)
        sweep_task = None
        pending_tc_seen = set()
        # Track ONLY actively in-flight domains (released in finally) so re-queued domains from TC reconcile / 30-min recheck are NEVER silently discarded!
        in_flight_domains = set()

        # Stage 1: Dedicated NIM Summarizer Producer
        async def nim_producer_worker():
            nonlocal nim_completed_count, tc_completed_count
            while True:
                if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE):
                    break
                try:
                    item = await asyncio.wait_for(domain_queue.get(), timeout=2.0)
                except asyncio.TimeoutError:
                    if sweep_task is not None and sweep_task.done() and domain_queue.empty():
                        break
                    continue
                except asyncio.QueueEmpty:
                    if sweep_task is not None and sweep_task.done():
                        break
                    await asyncio.sleep(0.5)
                    continue

                if item is None:
                    domain_queue.task_done()
                    break

                idx, row = item
                row_number = start_row_num + idx
                domain_str = safe_str(row[0]).strip().lower() if row and len(row) > 0 and row[0] else ""
                if not domain_str:
                    await summarized_queue.put((idx, row, None, True))
                    domain_queue.task_done()
                    continue

                # Concurrency guard: skip only if another worker is CURRENTLY executing this exact domain
                if domain_str in in_flight_domains:
                    logging.debug(f"Domain '{domain_str}' at Row {row_number} already in-flight; skipping concurrent duplicate")
                    domain_queue.task_done()
                    continue
                in_flight_domains.add(domain_str)

                # Pre-TC Safety Gate: Guard against leaked domains (status PUBLISHED, sameAs, or feed tagged)
                pub_status = str(row[11] if len(row) > 11 else "").strip().upper()
                if pub_status == "PUBLISHED":
                    logging.warning(f"🚨 [Pre-TC Safety Gate] Skipping leaked PUBLISHED domain '{domain_str}' at Row {row_number}")
                    in_flight_domains.discard(domain_str)
                    await summarized_queue.put((idx, row, None, True))
                    domain_queue.task_done()
                    continue

                if is_row_fully_completed(row) and not is_row_hashtags_missing(row):
                    in_flight_domains.discard(domain_str)
                    await summarized_queue.put((idx, row, None, True))
                    domain_queue.task_done()
                    continue

                # 23:30-23:45 IST Exclusive NIM Drain Window: skip unscraped domains so already-scraped
                # (>= 400 chars) domains finish NIM -> Gemini -> Publish cleanly before midnight flush!
                if is_pre_cutoff_window():
                    _cr_drain = LOCAL_CACHE.get_record(domain_str) if 'LOCAL_CACHE' in globals() else None
                    _raw_drain = safe_str((_cr_drain or {}).get("scrappingBeautySoup")).strip()
                    _sum_drain = safe_str((_cr_drain or {}).get("sr_ld") or (_cr_drain or {}).get("output_data_summery")).strip()
                    if len(_raw_drain) < 400 and len(_sum_drain) <= 10:
                        in_flight_domains.discard(domain_str)
                        domain_queue.task_done()
                        continue


                # Cached non-blocking health guard (properly unpack (healthy, reason) tuple!)
                _sys_ok, _sys_reason = SYSTEM_HEALTH.is_healthy()
                if not _sys_ok:
                    await SYSTEM_HEALTH.wait_for_resources()
                domain = row[0]

                try:
                    # ⚡ Fast-forward optimization: if local cache already has NIM summary, skip
                    # Integrated_Process_domain entirely and pass summary directly to consumer.
                    dom_key_ff = str(domain or "").strip().lower()
                    c_rec_ff = LOCAL_CACHE.get_record(dom_key_ff) if 'LOCAL_CACHE' in globals() else None
                    c_rec_ff = c_rec_ff if isinstance(c_rec_ff, dict) else {}
                    existing_nim_summary = safe_str(c_rec_ff.get("sr_ld") or c_rec_ff.get("output_data_summery")).strip()
                    existing_nim_sd = safe_str(c_rec_ff.get("sr_sd")).strip()
                    existing_nim_status = safe_str(c_rec_ff.get("summary_status")).strip()

                    if len(existing_nim_summary) > 10 and not existing_nim_summary.startswith("http"):
                        from fwd_engine.enrichment.sr_integration import sanitize_sd_ld_pair
                        existing_nim_sd, existing_nim_summary = sanitize_sd_ld_pair(existing_nim_sd, existing_nim_summary)
                        if not existing_nim_status:
                            existing_nim_status = "SUCCESS"
                        stage1_res = {
                            "tc_status": safe_str(row[COL_SCRAPING_STATUS] if len(row) > COL_SCRAPING_STATUS else c_rec_ff.get("tc_status")).strip().upper(),
                            "domain": domain,
                            "row": row_number,
                            "tc_job_id": safe_str(c_rec_ff.get("tc_job_id")),
                            "summary_status": existing_nim_status,
                            "summary": existing_nim_summary,
                            "sd": existing_nim_sd,
                            "ld": existing_nim_summary,
                            "rowData": row,
                            "write_data": None,
                            "start_col": None,
                        }
                    else:
                        norm_d = safe_str(domain).strip().lower()
                        existing_raw_data = safe_str(c_rec_ff.get("scrappingBeautySoup")).strip()
                        is_wf_run = len(existing_raw_data) < 50
                        if is_wf_run and norm_d:
                            active_waterfall_in_flight.add(norm_d)
                        try:
                            stage1_mode = "phase1" if mode == "phase1" else "phase2"
                            stage1_res = await Integrated_Process_domain(
                                session,
                                domain,
                                row_number,
                                client,
                                scrape_semaphore if is_wf_run else nim_semaphore,
                                row,
                                SHEET_ID,
                                EXTRACTING_SHEET_NAME,
                                cache_id_IF_Prediction,
                                token_IF_Prediction,
                                date_IF_Prediction,
                                status_IF_Prediction,
                                exp_date_IF_Prediction,
                                config_funnel_prompt,
                                config_funnel_id_prompt,
                                config_funnel_name_prompt,
                                config_funnel_name_Feed_Cached_prompt,
                                config_funnel_name_Feed_Cached_API_Token,
                                config_funnel_name_Feed_Cached_Model,
                                config_funnel_name_Feed_Cached_Gen_Date,
                                config_funnel_name_Feed_Cached_Final_Status,
                                token_rotator,
                                mode=stage1_mode,
                                write_to_sheet=False,
                                precomputed_summary=None,
                            )
                        finally:
                            if is_wf_run and norm_d:
                                active_waterfall_in_flight.discard(norm_d)
                    had_nim_at_start = existing_nim_status.upper() in ("SUCCESS", "NO_CONTENT", "FAILED_NO_CONTENT")
                    summary_st = safe_str(stage1_res.get("summary_status", "") if isinstance(stage1_res, dict) else "").strip().upper()
                    has_nim_summary = bool(isinstance(stage1_res, dict) and stage1_res.get("summary") and len(safe_str(stage1_res.get("summary")).strip()) > 10)
                    if not had_nim_at_start and (summary_st in ("SUCCESS", "NO_CONTENT", "FAILED_NO_CONTENT") or has_nim_summary):
                        nim_completed_count = min(total_domains, nim_completed_count + 1)
                    if isinstance(stage1_res, dict) and stage1_res.get("tc_status") in ("SUCCESS", "FAILED"):
                        had_tc_at_start = (len(row) > COL_SCRAPING_STATUS and safe_str(row[COL_SCRAPING_STATUS]).strip().upper() in ("SUCCESS", "FAILED")) or bool(safe_str(c_rec_ff.get("scrappingBeautySoup")).strip())
                        if not had_tc_at_start:
                            tc_completed_count = min(total_domains, tc_completed_count + 1)
                    # Persist switched input cols (A..Q) if primary domain was created & replaced in-place
                    if isinstance(stage1_res, dict) and stage1_res.get("input_write_data"):
                        await sheet_write_queue.put((row_number, 1, stage1_res["input_write_data"]))
                    # Persist NIM summary or crawler status to sheet immediately if newly generated
                    if not had_nim_at_start and isinstance(stage1_res, dict) and stage1_res.get("write_data") and stage1_res.get("start_col"):
                        await sheet_write_queue.put((row_number, stage1_res["start_col"], stage1_res["write_data"]))
                    if nim_completed_count % 10 == 0:
                        logging.info(f"⚡ [NIM Producer] {nim_completed_count}/{total_domains} summarized (Buffer: {summarized_queue.qsize()})")
                        update_progress_file(
                            tracxn_completed_count, total_domains, success_count, fail_count,
                            phase=phase_title,
                            stage_details=f"Pipelined: {nim_completed_count}/{total_domains} summarized | {tracxn_completed_count}/{total_domains} fully completed ({tc_completed_count} resolved)",
                            pending_tc=len(pending_tech_crawler_jobs),
                            mode=mode,
                            scraped_count=tc_completed_count,
                            tc_success=success_count,
                            nim_count=nim_completed_count,
                            gemini_count=gemini_completed_count,
                            tracxn_count=tracxn_completed_count,
                            active_workers=total_sheet_workers,
                            nim_workers=num_nim_workers,
                            downstream_workers=num_downstream_workers
                        )
                    await summarized_queue.put((idx, row, stage1_res, False))
                except Exception as ex:
                    logging.error(f"Error in NIM producer for {domain} at row {row_number}: {ex}")
                    await summarized_queue.put((idx, row, ex, False))
                finally:
                    in_flight_domains.discard(domain_str)
                    domain_queue.task_done()

        # Stage 2: Paced Gemini Predictions & Tracxn Movements Consumer
        async def downstream_consumer_worker():
            nonlocal processed, success_count, fail_count, gemini_completed_count, tracxn_completed_count, pf_completed_count, eligible_completed_count
            while True:
                if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or (is_nim_drain_cutoff_window() and summarized_queue.empty()):
                    break

                item = await summarized_queue.get()
                if item is None:
                    summarized_queue.task_done()
                    break

                idx, row, stage1_res, is_skip = item
                row_number = start_row_num + idx

                try:
                    if is_skip:
                        continue

                    if is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                        continue

                    await SYSTEM_HEALTH.wait_for_resources()
                    _s1_row = (stage1_res.get("rowData") if isinstance(stage1_res, dict) else None) or row
                    domain = safe_str(_s1_row[0]).strip() if _s1_row and len(_s1_row) > 0 and _s1_row[0] else (row[0] if row else "")

                    if isinstance(stage1_res, Exception) or stage1_res is None:
                        fail_count += 1
                        slice_start = target_start_col - 1
                        existing_slice = row[slice_start : slice_start + expected_cols]
                        if len(existing_slice) < expected_cols:
                            existing_slice = existing_slice + [""] * (expected_cols - len(existing_slice))
                        await sheet_write_queue.put((row_number, target_start_col, existing_slice))
                    elif isinstance(stage1_res, dict) and stage1_res.get("tc_status") == "PROCESSING":
                        tc_dedup_key = (row_number, safe_str(domain).strip().lower())
                        if tc_dedup_key not in pending_tc_seen:
                            pending_tc_seen.add(tc_dedup_key)
                            pending_tech_crawler_jobs.append(stage1_res)
                        if mode == "phase1":
                            write_data = stage1_res.get("write_data") or [stage1_res.get("tc_job_id", ""), stage1_res.get("tc_job_gen_time", ""), "PROCESSING"]
                            if len(write_data) < expected_cols:
                                write_data = write_data + [""] * (expected_cols - len(write_data))
                            await sheet_write_queue.put((row_number, target_start_col, write_data))
                        elif mode == "phase2":
                            success_count += 1
                            slice_start = target_start_col - 1
                            existing_slice = row[slice_start : slice_start + expected_cols]
                            if len(existing_slice) < expected_cols:
                                existing_slice = existing_slice + [""] * (expected_cols - len(existing_slice))
                            await sheet_write_queue.put((row_number, target_start_col, existing_slice))
                        else:
                            slice_start = target_start_col - 1
                            row_slice = list(row[slice_start : slice_start + expected_cols])
                            if len(row_slice) < expected_cols:
                                row_slice = row_slice + [""] * (expected_cols - len(row_slice))
                            row_slice[COL_TC_JOB_ID - (target_start_col - 1)] = stage1_res.get("tc_job_id", "")
                            row_slice[COL_TC_TIMESTAMP - (target_start_col - 1)] = stage1_res.get("tc_job_gen_time", "")
                            row_slice[COL_TC_STATUS - (target_start_col - 1)] = "PROCESSING"
                            await sheet_write_queue.put((row_number, target_start_col, row_slice))
                    elif mode in ("phase1", "phase2"):
                        success_count += 1
                        write_data = stage1_res.get("write_data") if isinstance(stage1_res, dict) else None
                        if write_data:
                            if len(write_data) < expected_cols:
                                write_data = write_data + [""] * (expected_cols - len(write_data))
                            await sheet_write_queue.put((row_number, target_start_col, write_data))
                    else:
                        downstream_row = stage1_res.get("rowData") or row
                        precomputed_ld = safe_str(stage1_res.get("ld") or stage1_res.get("summary")).strip()
                        precomputed_sd = safe_str(stage1_res.get("sd")).strip()
                        precomputed_sum = (
                            {"sd": precomputed_sd, "ld": precomputed_ld, "summary": precomputed_ld}
                            if precomputed_ld
                            else None
                        )
                        summary_status = str(stage1_res.get("summary_status", "") if isinstance(stage1_res, dict) else "").strip().upper()

                        # STRICT PHASE GATE:
                        # Downstream predictions (Gemini IF / Feed) and Tracxn Movements MUST ONLY run
                        # if NIM summarization succeeded with genuine content.
                        # If summary is missing or summary_status != "SUCCESS", halt immediately.
                        if not precomputed_sum or summary_status != "SUCCESS":
                            logging.info(
                                f"Halt downstream for {domain} at row {row_number}: "
                                f"No valid NIM summary (status: '{summary_status}', summary present: {bool(precomputed_sum)})."
                            )
                            continue

                        if is_pre_cutoff_window() and not precomputed_sum:
                            # Pre-cutoff wind-down: skip un-summarized rows to avoid blocking consumer; only finish predictions on summarized rows
                            logging.info(f"⏰ [Pre-Cutoff Wind-Down] Skipping prediction for un-summarized domain {domain} to fast-track buffer drain.")
                            continue

                        full_res = await Integrated_Process_domain(
                            session,
                            domain,
                            row_number,
                            client,
                            downstream_semaphore,
                            downstream_row,
                            SHEET_ID,
                            EXTRACTING_SHEET_NAME,
                            cache_id_IF_Prediction,
                            token_IF_Prediction,
                            date_IF_Prediction,
                            status_IF_Prediction,
                            exp_date_IF_Prediction,
                            config_funnel_prompt,
                            config_funnel_id_prompt,
                            config_funnel_name_prompt,
                            config_funnel_name_Feed_Cached_prompt,
                            config_funnel_name_Feed_Cached_API_Token,
                            config_funnel_name_Feed_Cached_Model,
                            config_funnel_name_Feed_Cached_Gen_Date,
                            config_funnel_name_Feed_Cached_Final_Status,
                            token_rotator,
                            mode="full",
                            write_to_sheet=False,
                            precomputed_summary=precomputed_sum,
                        )

                        if isinstance(full_res, Exception) or full_res is None:
                            fail_count += 1
                            slice_start = target_start_col - 1
                            existing_slice = row[slice_start : slice_start + expected_cols]
                            if len(existing_slice) < expected_cols:
                                existing_slice = existing_slice + [""] * (expected_cols - len(existing_slice))
                            await sheet_write_queue.put((row_number, target_start_col, existing_slice))
                        else:
                            success_count += 1
                            final_write_data = full_res.get("write_data") if isinstance(full_res, dict) else None
                            actual_start_col = full_res.get("start_col", target_start_col) if isinstance(full_res, dict) else target_start_col

                            if final_write_data:
                                try:
                                    updated_row = list(downstream_row[:COL_ENGINE_PICKED_TIME]) + list(final_write_data)
                                    # Operations 62-col offsets inside final_write_data (R=0 .. BJ=44):
                                    _cf_off = OP_IDX_CF_IF_STATUS - COL_ENGINE_PICKED_TIME
                                    _pf_off = OP_IDX_IF_PF_STATUS - COL_ENGINE_PICKED_TIME
                                    cf_st = str(final_write_data[_cf_off]).strip().upper() if len(final_write_data) > _cf_off else ""
                                    if_pf_st = str(final_write_data[_pf_off]).strip().upper() if len(final_write_data) > _pf_off else ""
                                    already_resolved = (
                                        is_row_tracxn_movement_completed(updated_row)
                                        or (cf_st == "DONE" and if_pf_st == "DONE")
                                        or cf_st in ("MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER", "SKIPPED_UNASSIGNABLE")
                                        or cf_st.startswith("SKIPPED")
                                    )
                                    if not already_resolved:
                                        rev_res = await Process_Review_domain(
                                            session, updated_row, row_number, client, downstream_semaphore,
                                            SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet=False
                                        )
                                        if rev_res and isinstance(rev_res, list) and len(rev_res) == 5 and len(final_write_data) >= _cf_off + 5:
                                            final_write_data = list(final_write_data)
                                            final_write_data[_cf_off : _cf_off + 5] = rev_res
                                except Exception as rev_err:
                                    logging.warning(f"Domain real-time review warning for {domain}: {rev_err}")

                            if final_write_data and actual_start_col == target_start_col and len(final_write_data) == expected_cols:
                                if isinstance(full_res, dict) and full_res.get("input_write_data"):
                                    await sheet_write_queue.put((row_number, 1, full_res["input_write_data"]))
                                await sheet_write_queue.put((row_number, actual_start_col, final_write_data))
                            elif final_write_data:
                                if isinstance(full_res, dict) and full_res.get("input_write_data"):
                                    await sheet_write_queue.put((row_number, 1, full_res["input_write_data"]))
                                if actual_start_col == target_start_col:
                                    if len(final_write_data) < expected_cols:
                                        final_write_data = final_write_data + [""] * (expected_cols - len(final_write_data))
                                    else:
                                        final_write_data = final_write_data[:expected_cols]
                                else:
                                    max_allowed_len = max(1, TOTAL_SCHEMA_COLUMNS - (actual_start_col - 1))
                                    final_write_data = list(final_write_data)[:max_allowed_len]
                                await sheet_write_queue.put((row_number, actual_start_col, final_write_data))
                            else:
                                slice_start = target_start_col - 1
                                existing_slice = row[slice_start : slice_start + expected_cols]
                                if len(existing_slice) < expected_cols:
                                    existing_slice = existing_slice + [""] * (expected_cols - len(existing_slice))
                                await sheet_write_queue.put((row_number, target_start_col, existing_slice))

                            # Live telemetry counter update for resolved domains
                            if final_write_data:
                                _feed_off = OP_IDX_FEED_NUM - COL_ENGINE_PICKED_TIME
                                _if_off = OP_IDX_IF_NUM - COL_ENGINE_PICKED_TIME
                                feed_val = final_write_data[_feed_off] if len(final_write_data) > _feed_off else ""
                                if_val = final_write_data[_if_off] if len(final_write_data) > _if_off else ""
                                if str(feed_val).strip() or str(if_val).strip():
                                    had_gem_at_start = bool((len(row) > OP_IDX_IF_NUM and safe_str(row[OP_IDX_IF_NUM]).strip()) or (len(row) > OP_IDX_FEED_NUM and safe_str(row[OP_IDX_FEED_NUM]).strip()))
                                    if not had_gem_at_start:
                                        gemini_completed_count = min(nim_completed_count, gemini_completed_count + 1)

                                # Option B: Verify if all required Tracxn movements are 100% completed end-to-end
                                updated_row = list(downstream_row)
                                s_idx = actual_start_col - 1
                                updated_row[s_idx : s_idx + len(final_write_data)] = final_write_data
                                if is_row_eligible_for_next_dept(updated_row) and not is_row_eligible_for_next_dept(row):
                                    eligible_completed_count = min(total_domains, eligible_completed_count + 1)
                                if is_row_tracxn_movement_completed(updated_row):
                                    if not is_row_tracxn_movement_completed(row):
                                        tracxn_completed_count = min(total_domains, tracxn_completed_count + 1)
                                        if len(updated_row) > OP_IDX_IF_PF_STATUS and safe_str(updated_row[OP_IDX_IF_PF_STATUS]).strip().upper() in ("DONE", "YES", "TRUE", "MOVED", "MOVED_OUT"):
                                            pf_completed_count = min(total_domains, pf_completed_count + 1)

                except Exception as d_err:
                    logging.error(f"Error in downstream consumer for {row[0] if row else 'unknown'} at row {row_number}: {d_err}")
                    fail_count += 1
                finally:
                    processed += 1
                    if processed % 15 == 0 or processed == total_domains:
                        update_progress_file(
                            tracxn_completed_count, total_domains, success_count, fail_count,
                            phase=phase_title,
                            stage_details=f"Pipelined: {nim_completed_count}/{total_domains} summarized | {tracxn_completed_count}/{total_domains} fully completed ({tc_completed_count} resolved, {success_count} success)",
                            pending_tc=len(pending_tech_crawler_jobs),
                            mode=mode,
                            scraped_count=tc_completed_count,
                            tc_success=success_count,
                            nim_count=nim_completed_count,
                            gemini_count=gemini_completed_count,
                            tracxn_count=tracxn_completed_count,
                            active_workers=total_sheet_workers,
                            nim_workers=num_nim_workers,
                            downstream_workers=num_downstream_workers,
                            fully_completed=tracxn_completed_count,
                            pf_completed=pf_completed_count,
                            eligible_completed=eligible_completed_count
                        )
                        trim_memory()
                    summarized_queue.task_done()

        # Concurrent Background Sweep: Reconcile all pending Tech Crawler jobs in batches of 50
        async def _run_background_sweep():
            try:
                initial_pending = await reconcile_existing_tech_crawler_jobs(
                    session=session,
                    rows=pf_data,
                    client=client,
                    SHEET_ID=SHEET_ID,
                    sheet_name=EXTRACTING_SHEET_NAME,
                    start_row_num=start_row_num,
                    sheet_write_queue=sheet_write_queue,
                    domain_queue=domain_queue,
                    batch_size=50
                )
                if initial_pending:
                    for _ip in initial_pending:
                        _ip_dom = safe_str(_ip.get("domain") if isinstance(_ip, dict) else "").strip().lower()
                        if _ip_dom and _ip_dom in pending_tc_seen:
                            continue
                        if _ip_dom:
                            pending_tc_seen.add(_ip_dom)
                        pending_tech_crawler_jobs.append(_ip)
            except Exception as e:
                logging.error(f"Error in background Tech Crawler sweep: {e}")

        sweep_task = asyncio.create_task(_run_background_sweep())

        # Concurrent Background 30-Minute Recheck for Failed TC Candidates
        async def _run_periodic_tc_30min_recheck():
            CHECK_INTERVAL_SEC = 1800  # 30 minutes
            try:
                while True:
                    if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_pre_cutoff_window():
                        break
                    slept = 0
                    while slept < CHECK_INTERVAL_SEC:
                        if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_pre_cutoff_window():
                            return
                        await asyncio.sleep(5)
                        slept += 5

                    logging.info("⏰ [30-Min Periodic TC Recheck] Scanning for candidate rows...")
                    try:
                        await recheck_unprocessed_tc_failed_candidates(
                            session=session,
                            rows=pf_data,
                            client=client,
                            SHEET_ID=SHEET_ID,
                            sheet_name=EXTRACTING_SHEET_NAME,
                            start_row_num=start_row_num,
                            sheet_write_queue=sheet_write_queue,
                            domain_queue=domain_queue,
                            active_waterfall_in_flight=active_waterfall_in_flight,
                            batch_size=50
                        )
                    except Exception as e:
                        logging.error(f"Error during 30-min TC recheck cycle: {e}")
            except asyncio.CancelledError:
                logging.debug("30-min periodic TC recheck task cancelled.")

        if is_tc_single_check_mode():
            tc_30min_recheck_task = None
            logging.info("⚡ [Single-Check Mode] Skipping 30-min periodic TC recheck loop (one-shot startup TC check + immediate Waterfall fallback active).")
        else:
            tc_30min_recheck_task = asyncio.create_task(_run_periodic_tc_30min_recheck())

        # Concurrent Background 30-Minute OR Sheet Overlap Recheck & Drop
        async def _run_periodic_or_30min_recheck():
            from fwd_engine.ingestion.fleet_deduplicator import drop_or_overlap_domains_from_sheet
            OR_CHECK_INTERVAL_SEC = 1800  # 30 minutes
            first_delay = 60
            try:
                while True:
                    if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_pre_cutoff_window():
                        break
                    wait_sec = first_delay if first_delay > 0 else OR_CHECK_INTERVAL_SEC
                    first_delay = 0
                    slept = 0
                    while slept < wait_sec:
                        if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or is_pre_cutoff_window():
                            return
                        await asyncio.sleep(5)
                        slept += 5
                    logging.info("⏰ [30-Min OR Overlap Recheck] Checking live sheet against OR Engine sheet...")
                    try:
                        sync_gc_or = await asyncio.to_thread(get_gspread_client_General)
                        dropped_or = await asyncio.to_thread(
                            drop_or_overlap_domains_from_sheet,
                            sync_gc_or,
                            SHEET_ID,
                            EXTRACTING_SHEET_NAME,
                            None,
                            pf_data,
                            start_row_num,
                        )
                        if dropped_or:
                            logging.info(f"🧹 [30-Min OR Overlap Recheck] Dropped {len(dropped_or)} OR-picked domain(s) from {SHEET_ID}: {[d for _, d in dropped_or[:10]]}")
                    except Exception as or_err:
                        logging.warning(f"Error during 30-min OR overlap recheck: {or_err}")
            except asyncio.CancelledError:
                logging.debug("30-min periodic OR overlap recheck task cancelled.")

        or_30min_recheck_task = asyncio.create_task(_run_periodic_or_30min_recheck())

        # Concurrent Background 12:00 AM - 1:00 AM IST 5-Minute Cache ID Refresh Watcher
        async def _run_periodic_cache_id_refresh_watcher():
            nonlocal cache_id_IF_Prediction, token_IF_Prediction, date_IF_Prediction, status_IF_Prediction, exp_date_IF_Prediction
            nonlocal config_funnel_name_Feed_Cached_prompt, config_funnel_name_Feed_Cached_API_Token
            nonlocal config_funnel_name_Feed_Cached_Model, config_funnel_name_Feed_Cached_Gen_Date
            nonlocal config_funnel_name_Feed_Cached_Final_Status

            CHECK_INTERVAL_SEC = 300  # 5 minutes
            logging.info("🕒 [Cache Poller] Gemini Cache ID Refresh Watcher initialized (12:00-1:00 AM IST schedule).")
            last_known_cache_id = cache_id_IF_Prediction
            g_client = get_gspread_client_General() or client

            try:
                while True:
                    if is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                        break

                    slept = 0
                    while slept < CHECK_INTERVAL_SEC:
                        if is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                            return
                        await asyncio.sleep(5)
                        slept += 5

                    now_ist = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
                    is_window = (now_ist.hour == 0)
                    today_str = now_ist.strftime("%Y-%m-%d")

                    is_stale = (clean_date(date_IF_Prediction) != today_str)

                    if is_window or is_stale:
                        logging.info(f"🔍 [Cache Poller] Checking Config Sheet for updated Gemini Cache IDs (IST: {now_ist.strftime('%H:%M:%S')})...")
                        try:
                            new_cfg = await asyncio.to_thread(load_or_refresh_run_config, g_client, True)
                            if new_cfg:
                                # Keep IF prompt, live funnel maps, and feed mappings dynamically synced with Config Sheet
                                global if_pred_base_prompt, config_feed_num_funnel_map, config_feed_name_funnel_map
                                new_bc = new_cfg.get("basic_config") or {}
                                if new_bc.get("Basic_Prompt_IF_Predctn"):
                                    if_pred_base_prompt = new_bc["Basic_Prompt_IF_Predctn"]
                                fp_refresh = new_cfg.get("funnel_prompts") or {}
                                if fp_refresh.get("FunnelNamePromptMap"):
                                    if isinstance(config_funnel_prompt, dict):
                                        config_funnel_prompt.update(fp_refresh)
                                    if isinstance(config_funnel_id_prompt, dict) and fp_refresh.get("FunnelIdPromptMap"):
                                        config_funnel_id_prompt.clear()
                                        config_funnel_id_prompt.update(fp_refresh["FunnelIdPromptMap"])
                                    if isinstance(config_funnel_name_prompt, dict):
                                        config_funnel_name_prompt.clear()
                                        config_funnel_name_prompt.update(fp_refresh["FunnelNamePromptMap"])
                                fm_refresh = new_cfg.get("feed_mappings") or {}
                                if fm_refresh.get("FeedNumFunnelMap"):
                                    config_feed_num_funnel_map = fm_refresh["FeedNumFunnelMap"]
                                if fm_refresh.get("FeedNameFunnelMap"):
                                    config_feed_name_funnel_map = fm_refresh["FeedNameFunnelMap"]

                                new_cache_id = new_cfg.get("cache_id_IF_Prediction")
                                new_token = new_cfg.get("token_IF_Prediction")

                                # Proactively validate with Gemini API: if at midnight window and < 20h remaining, or invalid, generate fresh 24h cache!
                                min_req = 20.0 if is_window else 12.0
                                fresh_cache_id, was_regen = await asyncio.to_thread(
                                    ensure_valid_gemini_cache,
                                    gc=g_client,
                                    current_cache_id=new_cache_id,
                                    prompt_text=if_pred_base_prompt,
                                    gemini_token=new_token,
                                    min_hours_required=min_req,
                                )

                                if fresh_cache_id and (fresh_cache_id != last_known_cache_id or was_regen):
                                    logging.info(
                                        f"🎉 [Cache Poller] Fresh Gemini Cache ID active and hot-reloaded! "
                                        f"Old: {last_known_cache_id} -> New: {fresh_cache_id}"
                                    )
                                    cache_id_IF_Prediction = fresh_cache_id
                                    token_IF_Prediction = new_token
                                    date_IF_Prediction = today_str
                                    status_IF_Prediction = "Success"
                                    last_known_cache_id = fresh_cache_id

                                    fp = new_cfg.get("funnel_prompts", {})
                                    if fp.get("Feed_cache_Id"):
                                        config_funnel_name_Feed_Cached_prompt = fp.get("Feed_cache_Id", {})
                                        config_funnel_name_Feed_Cached_API_Token = fp.get("Feed_cache_Info_API_Token", {})
                                        config_funnel_name_Feed_Cached_Model = fp.get("Feed_cache_Info_Model", {})
                                        config_funnel_name_Feed_Cached_Gen_Date = fp.get("Feed_cache_Info_Gen_Date", {})
                                        config_funnel_name_Feed_Cached_Final_Status = fp.get("Feed_cache_Info_Final_Status", {})
                                else:
                                    if is_stale and fresh_cache_id:
                                        date_IF_Prediction = today_str
                                    logging.info(f"⏳ [Cache Poller] Config checked: No newer cache keys yet (current: {last_known_cache_id}). Next check in 5 min.")
                        except Exception as ex_p:
                            logging.warning(f"⚠️ [Cache Poller] Transient error polling Config Sheet: {ex_p}. Will retry in 5 min.")
            except asyncio.CancelledError:
                logging.debug("Cache ID refresh watcher task cancelled.")
            except Exception as e_w:
                logging.error(f"Unexpected error in Cache ID refresh watcher: {e_w}")

        if os.getenv("ENABLE_GEMINI_IF_CONTEXT_CACHE", "false").strip().lower() == "true":
            cache_id_watcher_task = asyncio.create_task(_run_periodic_cache_id_refresh_watcher())
        else:
            cache_id_watcher_task = None

        # Launch decoupled Stage 1 (NIM Producer) and Stage 2 (Downstream Consumer) worker pools
        producer_tasks = [asyncio.create_task(nim_producer_worker()) for _ in range(num_nim_workers)]
        consumer_tasks = [asyncio.create_task(downstream_consumer_worker()) for _ in range(num_downstream_workers)]

        async def _close_queue_when_producers_done():
            while True:
                pending_producers = [t for t in producer_tasks if not t.done()]
                if not pending_producers:
                    break
                if is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                    for pt in pending_producers:
                        pt.cancel()
                    await asyncio.gather(*pending_producers, return_exceptions=True)
                    break
                await asyncio.gather(*pending_producers, return_exceptions=True)

            # Drain any leftover items if consumers are already stopping so sentinel puts cannot deadlock
            if is_5am_ist_cutoff() or os.path.exists(STOP_FILE) or all(t.done() for t in consumer_tasks):
                while not summarized_queue.empty():
                    try:
                        summarized_queue.get_nowait()
                        summarized_queue.task_done()
                    except Exception:
                        break
            for _ in range(len(consumer_tasks) + 10):
                if all(t.done() for t in consumer_tasks):
                    break
                try:
                    await asyncio.wait_for(summarized_queue.put(None), timeout=1.0)
                except asyncio.TimeoutError:
                    break

        async def _await_all_consumers():
            while True:
                pending_consumers = [t for t in consumer_tasks if not t.done()]
                if not pending_consumers:
                    break
                await asyncio.gather(*pending_consumers, return_exceptions=True)

        close_task = asyncio.create_task(_close_queue_when_producers_done())
        await asyncio.gather(close_task, _await_all_consumers())

        bg_tasks_to_cancel = [
            t for t in (tc_30min_recheck_task, or_30min_recheck_task, cache_id_watcher_task)
            if t is not None and not t.done()
        ]
        for bg_t in bg_tasks_to_cancel:
            bg_t.cancel()
        if bg_tasks_to_cancel:
            await asyncio.gather(*bg_tasks_to_cancel, return_exceptions=True)

        # Ensure background sweep finishes before closing sheet write queue
        if not sweep_task.done():
            logging.info("Domain workers completed; waiting for background Tech Crawler sweep to finish...")
            try:
                await sweep_task
            except Exception as se:
                logging.error(f"Error awaiting background sweep task: {se}")

        # Signal sheet writer worker to flush remaining writes and exit
        await sheet_write_queue.put(None)
        await writer_task

        if _SHEET_DIR and GSHEET_CIRCUIT_BREAKER.should_skip_gsheet() and pf_data:
            await asyncio.to_thread(persist_local_sheet_csv, _SHEET_DIR, pf_data)

        update_progress_file(
            processed, total_domains, success_count, fail_count,
            phase=phase_title,
            stage_details=f"Streaming completed: {processed}/{total_domains} rows processed",
            pending_tc=len(pending_tech_crawler_jobs),
            mode=mode
        )
        logging.info(
            f"Streaming completed for {processed}/{total_domains} domains (Success: {success_count}, Fail: {fail_count}, Pending TC: {len(pending_tech_crawler_jobs)})"
        )
        trim_memory()

        if pending_tech_crawler_jobs:
            logging.info(
                f"{len(pending_tech_crawler_jobs)} domains still PROCESSING in Tech Crawler. "
                f"Starting 15-minute cadence polling loop (up to 3 hours)..."
            )
            tc_client = TechCrawlerClient(token_rotator=TRACXN_KEY_MANAGER)
            retry_wait_sec = 900  # Constant 15 minutes (900s) per user directive
            MAX_WAIT_SEC = 900

            while pending_tech_crawler_jobs:
                if is_5am_ist_cutoff() or is_pre_cutoff_window():
                    logging.warning("⏰ 23:00 IST scraping cutoff reached during Tech Crawler polling. Halting.")
                    break
                if os.path.exists(STOP_FILE):
                    logging.info("Stop requested (.stop_requested found). Exiting Tech Crawler polling loop.")
                    break

                logging.info(
                    f"Waiting {retry_wait_sec // 60} minutes ({retry_wait_sec}s) before re-checking "
                    f"{len(pending_tech_crawler_jobs)} pending Tech Crawler jobs..."
                )
                
                elapsed = 0
                while elapsed < retry_wait_sec:
                    if is_5am_ist_cutoff() or os.path.exists(STOP_FILE):
                        break
                    remaining_sec = retry_wait_sec - elapsed
                    update_progress_file(
                        processed, total_domains, success_count, fail_count,
                        phase="Tech Crawler Background Polling",
                        stage_details=f"Waiting for {len(pending_tech_crawler_jobs)} crawls to complete (re-check in {remaining_sec}s)",
                        pending_tc=len(pending_tech_crawler_jobs),
                        mode=mode
                    )
                    chunk = min(5, remaining_sec)
                    await asyncio.sleep(chunk)
                    elapsed += chunk

                if os.path.exists(STOP_FILE):
                    logging.info("Stop requested (.stop_requested found). Exiting Tech Crawler polling loop.")
                    break

                update_progress_file(
                    processed, total_domains, success_count, fail_count,
                    phase="Tech Crawler Background Polling",
                    stage_details=f"Checking {len(pending_tech_crawler_jobs)} pending Tech Crawler jobs...",
                    pending_tc=len(pending_tech_crawler_jobs),
                    mode=mode
                )

                still_pending = []
                poll_sem = asyncio.Semaphore(max(12, min(32, num_nim_workers)))
                poll_exec_sem = asyncio.Semaphore(max(12, min(32, num_nim_workers)))

                async def _poll_and_process_one(item):
                    nonlocal processed, success_count
                    if os.path.exists(STOP_FILE) or is_5am_ist_cutoff():
                        return item
                    if not isinstance(item, dict):
                        return None
                    d = item.get("domain", "")
                    r_num = item.get("row", 0)
                    j_id = item.get("tc_job_id", "")
                    if not d or not j_id:
                        return None
                    orig_row = item.get("rowData") or []
                    try:
                        c_ts = item.get("created_timestamp", time.time())
                        async with poll_sem:
                            track_res = await tc_client.check_job_status_with_cadence(session, j_id, c_ts)
                        curr_status = track_res.get("status")

                        if curr_status in ("SUCCESS", "FAILED"):
                            logging.info(f"Tech Crawler job {j_id} for {d} resolved with status: {curr_status}")
                            if len(orig_row) < TOTAL_SCHEMA_COLUMNS:
                                orig_row.extend([""] * (TOTAL_SCHEMA_COLUMNS - len(orig_row)))
                            orig_row[COL_SCRAPING_STATUS] = curr_status
                            orig_row[COL_SCRAPING_TYPE] = "Tech Crawler"
                            LOCAL_CACHE.save_record(d, {
                                "tc_job_id": j_id,
                                "tc_status": curr_status,
                                "scraping_type": "Tech Crawler",
                                "tc_final_url": track_res.get("final_url", ""),
                                "tc_s3_html": track_res.get("s3_html", ""),
                                "tc_s3_markdown": track_res.get("s3_markdown", ""),
                                "tc_http_status": str(track_res.get("http_status", "")),
                                "tc_signals": str(track_res.get("signals", "")),
                            })
                            await Integrated_Process_domain(
                                session, d, r_num, client, poll_exec_sem, orig_row,
                                SHEET_ID, EXTRACTING_SHEET_NAME,
                                cache_id_IF_Prediction, token_IF_Prediction,
                                date_IF_Prediction, status_IF_Prediction,
                                exp_date_IF_Prediction, config_funnel_prompt,
                                config_funnel_id_prompt, config_funnel_name_prompt,
                                config_funnel_name_Feed_Cached_prompt,
                                config_funnel_name_Feed_Cached_API_Token,
                                config_funnel_name_Feed_Cached_Model,
                                config_funnel_name_Feed_Cached_Gen_Date,
                                config_funnel_name_Feed_Cached_Final_Status,
                                token_rotator,
                                created_timestamp=c_ts,
                                mode=mode
                            )
                            processed += 1
                            success_count += 1
                            return None
                        return item
                    except Exception as err:
                        logging.error(f"Error polling job {j_id} for {d}: {err}")
                        return item

                poll_results = await asyncio.gather(
                    *(_poll_and_process_one(it) for it in pending_tech_crawler_jobs),
                    return_exceptions=True,
                )
                for orig_it, pr in zip(pending_tech_crawler_jobs, poll_results):
                    if isinstance(pr, Exception):
                        still_pending.append(orig_it)
                    elif pr is not None:
                        still_pending.append(pr)

                pending_tech_crawler_jobs = still_pending
                update_progress_file(
                    processed, total_domains, success_count, fail_count,
                    phase="Tech Crawler Polling & Processing",
                    stage_details=f"Parallel poll round complete ({len(pending_tech_crawler_jobs)} still pending)",
                    pending_tc=len(pending_tech_crawler_jobs),
                    mode=mode
                )
                if pending_tech_crawler_jobs:
                    retry_wait_sec = 900  # Constant 15 minutes per user directive

        # Pre-exit 100% Completeness Audit Sweep: catch any domain that still lacks both a
        # terminal scraping rejection and a NIM attempt before 23:00 IST scraping cutoff.
        if not is_5am_ist_cutoff() and not is_pre_cutoff_window() and not is_nim_drain_cutoff_window() and not os.path.exists(STOP_FILE):
            stragglers = []
            seen_stragglers = set()
            for idx_s, r_s in enumerate(pf_data):
                if not r_s or not r_s[0] or is_row_fully_completed(r_s):
                    continue
                ds = safe_str(r_s[0]).strip().lower()
                if not ds or ds in seen_stragglers:
                    continue
                seen_stragglers.add(ds)
                cs = LOCAL_CACHE.get_record(ds) if 'LOCAL_CACHE' in globals() else None
                cs = cs if isinstance(cs, dict) else {}
                st_cl = safe_str(cs.get("engineClearedStatus")).strip().upper()
                st_nim = safe_str(cs.get("summary_status")).strip().upper()
                if st_cl in TERMINAL_SKIP_STATUSES or st_nim in ("SUCCESS", "NO_CONTENT", "FAILED_NO_CONTENT"):
                    continue
                stragglers.append((start_row_num + idx_s, r_s, ds))
            if stragglers:
                logging.info(f"🔍 [Completeness Sweep] Catching {len(stragglers)} remaining unprocessed domains to reach 100% Processed...")
                comp_sem = asyncio.Semaphore(max(8, min(24, num_nim_workers)))

                async def _finish_straggler(r_num_s, r_data_s, d_str_s):
                    # Do NOT acquire comp_sem here — Integrated_Process_domain acquires it internally (avoid re-entrant deadlock)
                    if is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(STOP_FILE):
                        return
                    try:
                        await Integrated_Process_domain(
                            session, d_str_s, r_num_s, client, comp_sem, r_data_s,
                            SHEET_ID, EXTRACTING_SHEET_NAME,
                            cache_id_IF_Prediction, token_IF_Prediction,
                            date_IF_Prediction, status_IF_Prediction,
                            exp_date_IF_Prediction, config_funnel_prompt,
                            config_funnel_id_prompt, config_funnel_name_prompt,
                            config_funnel_name_Feed_Cached_prompt,
                            config_funnel_name_Feed_Cached_API_Token,
                            config_funnel_name_Feed_Cached_Model,
                            config_funnel_name_Feed_Cached_Gen_Date,
                            config_funnel_name_Feed_Cached_Final_Status,
                            token_rotator,
                            mode=mode,
                        )
                    except Exception as sc_err:
                        logging.debug(f"Completeness sweep error for {d_str_s}: {sc_err}")

                await asyncio.gather(*(_finish_straggler(rn, rd, ds) for rn, rd, ds in stragglers), return_exceptions=True)

#**************************** Domain Rejection + Tagging *********************************

SNOOZE_DURATION = 10
To_Review_TAG_NAME = "domainformanualreview"
COMMENT = "This is a Write API Movement by Gemini"

# Helper: IST time
def get_ist_timestamp():
    try:
        return datetime.datetime.now(IST).strftime("%d/%b/%Y  %H:%M:%S")
    except Exception:
        return datetime.datetime.utcnow().strftime("%d/%b/%Y  %H:%M:%S")

# Async version of your domain logic
async def Process_Review_domain(session, row, row_number, client, semaphore, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet=False):
    try:
        async with semaphore:
            domain = row[0]
            domain_profile_id = row[10]
            filter_group_id = row[4]
            filter_id = row[6]
            cf_central_fid = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None else get_central_funnel_id()
            source_funnel_id = row[2]
            if not source_funnel_id or safe_str(source_funnel_id).strip() in ("", "-"):
                source_funnel_id = cf_central_fid

            output_data_if = row[OP_IDX_IF_NUM] if len(row) > OP_IDX_IF_NUM else ""
            industry_funnel_id = row[OP_IDX_IF_ID] if len(row) > OP_IDX_IF_ID else ""
            publish_funnel_id = row[COL_PUBLISH_FUNNEL_ID] if len(row) > COL_PUBLISH_FUNNEL_ID else ""
            existing_bb = row[OP_IDX_HASHTAGS_ADDED] if len(row) > OP_IDX_HASHTAGS_ADDED else ""
            existing_cpt = row[OP_IDX_ELIGIBLE_CPT] if len(row) > OP_IDX_ELIGIBLE_CPT else ""
            tagStatusForIF = "YES" if "bu_llm_industry_prediction" in str(existing_bb) else ""
            tagStatusForPF = "YES" if "bu_llm_feed_prediction" in str(existing_bb) else ""
            tagStatusForReview = "YES" if "domainformanualreview" in str(existing_bb) else ""
            cf_if_status = row[OP_IDX_CF_IF_STATUS] if len(row) > OP_IDX_CF_IF_STATUS else ""
            cf_if_time = ""
            if_pf_status = row[OP_IDX_IF_PF_STATUS] if len(row) > OP_IDX_IF_PF_STATUS else ""
            if_pf_time = ""

            c_rec_rev = LOCAL_CACHE.get_record(str(domain or "").strip().lower()) if 'LOCAL_CACHE' in globals() else None
            tc_status_val = str(row[COL_SCRAPING_STATUS]).strip().upper() if len(row) > COL_SCRAPING_STATUS else ""
            raw_data_val = str((c_rec_rev or {}).get("scrappingBeautySoup") or "").strip()
            is_truly_unscrapable = (tc_status_val == "FAILED" and not raw_data_val)

            terminal_action = classify_terminal_if_action(output_data_if)
            tag_status_review = tagStatusForReview
            cf_terminal_set = {"DONE", "MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER", "SKIPPED_UNASSIGNABLE"}
            cf_up_init = str(cf_if_status).strip().upper()
            _row_already_done = (is_row_fully_completed(row) and not is_row_hashtags_missing(row))
            _cf_already_terminal = (
                cf_up_init in cf_terminal_set
                or str(tagStatusForIF).strip().upper() == "YES"
                or str(tagStatusForPF).strip().upper() == "YES"
                or str(tagStatusForReview).strip().upper() == "YES"
            )

            # Only acquire a Tracxn rate-limit token when an API call will actually be made
            TOKEN = None
            if not _row_already_done and (not _cf_already_terminal or is_row_hashtags_missing(row)):
                if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
                    TOKEN = await TRACXN_CLIENT._acquire_token()
                elif 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
                    TOKEN = await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()
                else:
                    TOKEN = Tracxn_API_Token

            if _row_already_done:
                pass
            elif _cf_already_terminal:
                pass
            elif is_truly_unscrapable and not is_p0_payload(row):
                # Non-P0 unable to scrape -> MOVE_INTO CF + assign + snooze 30 days with exact reason
                if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
                    res_sn = await TRACXN_CLIENT.snooze_domain_safe(
                        session, domain_profile_id, source_funnel_id, filter_group_id, filter_id,
                        "Unable to scrape website - snoozed for 30 days", token=TOKEN, snooze_days="30"
                    )
                    res_sn_up = str(res_sn or "").strip().upper()
                    if res_sn_up in ("YES", "TRUE"):
                        cf_if_status = "SNOOZED"
                    elif res_sn_up == "UNASSIGNABLE":
                        cf_if_status = "SKIPPED_UNASSIGNABLE"
                    else:
                        cf_if_status = ""
                else:
                    cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, "SNOOZED", "Unable to scrape website - snoozed for 30 days", TOKEN, session=session)
                    if cf_if_status == "TRUE":
                        cf_if_status = "SNOOZED"
                cf_if_time = get_ist_timestamp()
                if cf_if_status == "SNOOZED":
                    tag_status_review = await ensure_domain_hashtags_with_retry(domain, To_Review_TAG_NAME, token=TOKEN, session=session)
            elif source_funnel_id and terminal_action:
                cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, terminal_action, COMMENT, TOKEN, session=session)
                cf_if_time = get_ist_timestamp()
                if cf_if_status == "TRUE":
                    cf_if_status = terminal_action
            else:
                # Domain was scraped successfully, in-flight, or had transient write API error:
                # DO NOT SNOOZE! Preserve for retry.
                logging.info(f"Process_Review_Caller: Preserving {domain} for retry (not unscrapable). Bypassing snooze.")

            valid_movement_terminals = {"DONE", "YES", "TRUE", "MOVED", "MOVED_OUT", "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"}
            def _is_valid_ts_movement(s: str) -> bool:
                s = str(s).strip()
                return len(s) >= 8 and (":" in s or "/" in s or "-" in s) and s.upper() not in valid_movement_terminals and not s.startswith("http")

            pf_val = str(if_pf_status).strip().upper()
            cf_val = str(cf_if_status).strip().upper()
            is_moved_row = (
                cf_val in valid_movement_terminals or
                pf_val in valid_movement_terminals or
                _is_valid_ts_movement(cf_if_time) or
                _is_valid_ts_movement(if_pf_time)
            )

            from fwd_engine.ai.prompt_store import resolve_feed_check_tag
            _rev_bb_tags = [t.strip() for t in str(existing_bb).split(",") if t.strip()]
            _rev_fc_tag = resolve_feed_check_tag(
                _RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else None,
                safe_str(row[COL_FEED_NAME]).strip() if len(row) > COL_FEED_NAME else "",
                safe_str(row[COL_FEED_ID]).strip() if len(row) > COL_FEED_ID else "",
                safe_str(row[COL_FEED_VERIFICATION]).strip() if len(row) > COL_FEED_VERIFICATION else "",
            )
            _rev_extra_st: Dict[str, str] = {}
            existing_disc = "YES" if "bu_llm_discovery_processing" in str(existing_bb) else ""
            tagStatusForIF, tagStatusForPF, tag_status_discovery, discovery_bq = await sync_post_movement_hashtags_async(
                domain,
                cf_if_status,
                if_pf_status,
                tagStatusForIF,
                tagStatusForPF,
                existing_disc,
                industry_funnel_id=industry_funnel_id,
                output_data_if=output_data_if,
                token=TOKEN,
                session=session,
                is_moved=is_moved_row,
                feed_check_tag=_rev_fc_tag,
                existing_hashtags=_rev_bb_tags,
                extra_tag_status_out=_rev_extra_st,
            )
            if not discovery_bq and existing_disc and not is_moved_row:
                discovery_bq = existing_disc

            # Operations 62-col review slice: Cols 45-49 (AS-AW, indices 44-48)
            bb_tags = list(_rev_bb_tags)
            if str(tag_status_review).strip().upper() == "YES" and "domainformanualreview" not in [t.lower() for t in bb_tags]:
                bb_tags.append("domainformanualreview")
            if _rev_fc_tag and str(_rev_extra_st.get("feed_check_tag") or "").strip().upper() in ("YES", "TRUE") and _rev_fc_tag.lower() not in [t.lower() for t in bb_tags]:
                bb_tags.append(_rev_fc_tag)
            output_row = [
                cf_if_status,
                cf_if_time or (safe_str(row[COL_CF_IF_TIME]) if len(row) > COL_CF_IF_TIME else ""),
                if_pf_status,
                if_pf_time or (safe_str(row[COL_IF_PF_TIME]) if len(row) > COL_IF_PF_TIME else ""),
                ", ".join(bb_tags),
            ]
            write_start = COL_WRITE_API_STATUS + 1

            if write_to_sheet:
                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, [output_row], row_number, write_start)
            return output_row
    except Exception as e:
        logging.error(f"Error processing row {row_number}: {e}")
        return None


# Entry point
async def Process_Review_Caller(client, mainheaders, SHEET_ID, EXTRACTING_SHEET_NAME, start_row_num=3, mode="full"):
    if os.path.exists(STOP_FILE):
        logging.info("Stop requested before Process_Review_Caller. Skipping.")
        return

    pf_data = await read_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, start_row=start_row_num)
    semaphore = asyncio.Semaphore(MAX_WORKERS)
    batch_size = BATCH_SIZE
    domains_batches = [pf_data[i:i + batch_size] for i in range(0, len(pf_data), batch_size)]

    total_review_domains = len(pf_data)
    review_processed = 0
    review_success = 0
    review_fail = 0

    prev_prog = {}
    if os.path.exists(PROGRESS_FILE):
        try:
            with open(PROGRESS_FILE, 'r') as f:
                prev_prog = json.load(f)
        except Exception:
            pass
    base_tracxn = prev_prog.get('tracxn_count', 0)
    base_gemini = prev_prog.get('gemini_count', 0)
    base_nim = prev_prog.get('nim_count', 0)
    base_scraped = prev_prog.get('scraped_count', 0)
    base_tc_success = prev_prog.get('tc_success', 0)

    update_progress_file(
        review_processed, total_review_domains, review_success, review_fail,
        phase="Phase 4: Review Write APIs",
        stage_details=f"Starting review processing of {total_review_domains} domains...",
        pending_tc=0,
        mode=mode,
        scraped_count=base_scraped,
        tc_success=base_tc_success,
        nim_count=base_nim,
        gemini_count=base_gemini,
        tracxn_count=base_tracxn + review_success
    )

    connector = aiohttp.TCPConnector(
        limit=100,
        limit_per_host=25,
        ttl_dns_cache=300,
        ssl=get_nim_ssl_context(),
    )
    async with aiohttp.ClientSession(headers=mainheaders, connector=connector) as session:
        for batch_index, batch in enumerate(domains_batches):
            if is_5am_ist_cutoff() or is_tracxn_write_cutoff_window():
                logging.warning("⏰ 23:45 IST Tracxn API cutoff reached during Process_Review_Caller. Halting.")
                break
            if os.path.exists(STOP_FILE):
                logging.info("Stop requested during Process_Review_Caller. Halting.")
                break

            await SYSTEM_HEALTH.wait_for_resources()

            tasks_with_index = []
            start_row = start_row_num + batch_index * batch_size  # Adjust for writing

            for row_index, row in enumerate(batch):
                if row and row[0]:
                    tc_chk = safe_str(row[COL_SCRAPING_STATUS]).strip().upper() if len(row) > COL_SCRAPING_STATUS else ""
                    c_chk = LOCAL_CACHE.get_record(str(row[0]).strip().lower()) if 'LOCAL_CACHE' in globals() else None
                    raw_chk = safe_str((c_chk or {}).get("scrappingBeautySoup")).strip()
                    if not raw_chk and not tc_chk.startswith("SUCCESS"):
                        tasks_with_index.append((row_index, None))
                        continue
                    task = asyncio.create_task(
                        Process_Review_domain(
                            session, row, start_row + row_index, client, semaphore, SHEET_ID, EXTRACTING_SHEET_NAME, write_to_sheet=False
                        )
                    )
                    tasks_with_index.append((row_index, task))
                else:
                    tasks_with_index.append((row_index, None))

            active_tasks = [t for _, t in tasks_with_index if t is not None]
            if active_tasks:
                await asyncio.gather(*active_tasks, return_exceptions=True)

            batch_output_rows = []
            expected_rev_cols = 5

            for row_index, task in tasks_with_index:
                orig_row = batch[row_index] if row_index < len(batch) else []
                raw_slice = orig_row[COL_WRITE_API_STATUS : COL_HASHTAGS_ADDED + 1] if len(orig_row) > COL_WRITE_API_STATUS else []
                orig_slice = raw_slice + [""] * max(0, expected_rev_cols - len(raw_slice))

                if task is None:
                    batch_output_rows.append(orig_slice)
                else:
                    try:
                        res = task.result() if task.done() and not task.cancelled() else None
                    except Exception as err:
                        res = err

                    if isinstance(res, Exception) or res is None:
                        review_fail += 1
                        batch_output_rows.append(orig_slice)
                    else:
                        review_success += 1
                        slice_to_write = res[-expected_rev_cols:]
                        if len(slice_to_write) < expected_rev_cols:
                            slice_to_write = slice_to_write + [""] * (expected_rev_cols - len(slice_to_write))
                        elif len(slice_to_write) > expected_rev_cols:
                            slice_to_write = slice_to_write[:expected_rev_cols]
                        batch_output_rows.append(slice_to_write)
                review_processed += 1

            if batch_output_rows:
                write_col_rev = COL_WRITE_API_STATUS + 1
                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, batch_output_rows, start_row, write_col_rev)

            update_progress_file(
                review_processed, total_review_domains, review_success, review_fail,
                phase="Phase 4: Review Write APIs",
                stage_details=f"Batch {batch_index + 1}/{len(domains_batches)}: {review_processed}/{total_review_domains} domains checked",
                pending_tc=0,
                mode=mode,
                scraped_count=base_scraped,
                tc_success=base_tc_success,
                nim_count=base_nim,
                gemini_count=base_gemini,
                tracxn_count=base_tracxn + review_success
            )
            logging.info(f"Completed review batch {batch_index + 1}/{len(domains_batches)} with {len(batch)} domains.")
            trim_memory()

#********************************************************************************************

async def Execute_Phase4_Ingestion_Write_APIs(client, mainheaders, SHEET_ID, EXTRACTING_SHEET_NAME, start_row_num=3):
    """Executes CF->IF and IF->PF Write APIs + Hashtags for rows that have predictions but uncommitted write APIs."""
    if os.path.exists(STOP_FILE):
        return

    pf_data = await read_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, start_row=start_row_num)
    total = len(pf_data)
    semaphore = asyncio.Semaphore(MAX_WORKERS)
    batch_size = BATCH_SIZE
    batches = [pf_data[i:i + batch_size] for i in range(0, total, batch_size)]

    processed = 0
    success = 0
    fail = 0

    prev_prog = {}
    if os.path.exists(PROGRESS_FILE):
        try:
            with open(PROGRESS_FILE, 'r') as f:
                prev_prog = json.load(f)
        except Exception:
            pass
    base_tracxn = prev_prog.get('tracxn_count', 0)
    base_gemini = prev_prog.get('gemini_count', 0)
    base_nim = prev_prog.get('nim_count', 0)
    base_scraped = prev_prog.get('scraped_count', 0)
    base_tc_success = prev_prog.get('tc_success', 0)

    update_progress_file(
        0, total, 0, 0,
        phase="Phase 4: Ingestion Write APIs",
        stage_details=f"Executing Tracxn Ingestion Write APIs for {total} rows...",
        pending_tc=0,
        mode="phase4",
        scraped_count=base_scraped,
        tc_success=base_tc_success,
        nim_count=base_nim,
        gemini_count=base_gemini,
        tracxn_count=base_tracxn
    )

    connector = aiohttp.TCPConnector(limit=100, limit_per_host=25, ttl_dns_cache=300, ssl=get_nim_ssl_context())
    async with aiohttp.ClientSession(headers=mainheaders, connector=connector) as session:
        for b_idx, batch in enumerate(batches):
            if is_5am_ist_cutoff() or is_tracxn_write_cutoff_window():
                logging.warning("⏰ 23:45 IST Tracxn API cutoff reached during Phase 4 Ingestion. Halting.")
                break
            if os.path.exists(STOP_FILE):
                break
            tasks = []
            start_row = start_row_num + b_idx * batch_size

            async def _process_row_ingestion(row, r_num):
                async with semaphore:
                    if not row or not row[0]:
                        return None
                    domain = row[0]
                    row, _ = LOCAL_CACHE.hydrate_row_from_cache(domain, row)
                    domain_profile_id = row[10] if len(row) > 10 else ""
                    filter_group_id = row[4] if len(row) > 4 else ""
                    filter_id = row[6] if len(row) > 6 else ""
                    cf_central_fid = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None else get_central_funnel_id()
                    source_funnel_id = row[2] if len(row) > 2 else ""
                    if not source_funnel_id or safe_str(source_funnel_id).strip() in ("", "-"):
                        source_funnel_id = cf_central_fid

                    output_data_if = row[COL_IF_NUM] if len(row) > COL_IF_NUM else ""
                    industry_funnel_id = row[COL_IF_ID] if len(row) > COL_IF_ID else ""
                    output_data_if_validation = ""
                    publish_funnel_id = row[COL_PUBLISH_FUNNEL_ID] if len(row) > COL_PUBLISH_FUNNEL_ID else ""
                    cf_if_status = row[COL_WRITE_API_STATUS] if len(row) > COL_WRITE_API_STATUS else ""
                    cf_if_time = ""
                    if_pf_status = row[COL_WRITE_API_PF_STATUS] if len(row) > COL_WRITE_API_PF_STATUS else ""
                    if_pf_time = ""
                    ht_val = str(row[COL_HASHTAGS_ADDED]) if len(row) > COL_HASHTAGS_ADDED else ""
                    tag_status_if = "YES" if "bu_llm_industry_prediction" in ht_val else ""
                    tag_status_pf = "YES" if "bu_llm_feed_prediction" in ht_val else ""
                    tag_status_review = "YES" if "domainformanualreview" in ht_val else ""
                    tag_status_discovery = "YES" if "bu_llm_discovery_processing" in ht_val else ""

                    # If already fully moved AND all required hashtags are present, skip calling Tracxn APIs (and do NOT burn a token!)
                    cf_terminal_set = {"DONE", "MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER", "SKIPPED_UNASSIGNABLE"}
                    cf_st_up = str(cf_if_status).strip().upper()
                    pf_st_up = str(if_pf_status).strip().upper()

                    if (cf_st_up in cf_terminal_set or cf_st_up == "DONE") and (pf_st_up == "DONE" or not publish_funnel_id) and not is_row_hashtags_missing(row):
                        return [cf_if_status, cf_if_time, if_pf_status, if_pf_time, ht_val]

                    token = None
                    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
                        token = await TRACXN_CLIENT._acquire_token()
                    elif 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
                        token = await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()
                    comment = "This is a Write API Movement by Gemini"
                    tag_name_if = "bu_llm_industry_prediction"
                    tag_name_pf = "bu_llm_feed_prediction"
                    if_pf_action = "MOVED_OUT"

                    terminal_action = classify_terminal_if_action(output_data_if)

                    # CF -> IF Write API
                    if cf_st_up in cf_terminal_set:
                        if cf_st_up == "DONE":
                            cf_if_status = "DONE"
                    elif EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and output_data_if_validation and "Yes" not in output_data_if_validation:
                        if source_funnel_id:
                            cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, "MARKED_FOR_LATER", Wrong_Validation_COMMENT, token, session=session)
                            cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                            if cf_if_status == "TRUE":
                                cf_if_status = "MARKED_FOR_LATER"
                                tag_status_if = await ensure_domain_hashtags_with_retry(domain, Wrong_Validated_IF_Tag_Name, token=token, session=session)
                    elif (
                        (EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and "Yes" in output_data_if_validation)
                        or (EXTRACTING_SHEET_NAME != CF_EXTRACTING_SHEET_NAME)
                        or (EXTRACTING_SHEET_NAME == CF_EXTRACTING_SHEET_NAME and not industry_funnel_id and bool(terminal_action))
                    ):
                        if source_funnel_id and industry_funnel_id:
                            cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, industry_funnel_id, "MOVED_OUT", comment, token, session=session)
                            cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                            if cf_if_status == "TRUE":
                                cf_if_status = "DONE"
                        elif source_funnel_id and not industry_funnel_id and terminal_action:
                            cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, terminal_action, comment, token, session=session)
                            cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                            if cf_if_status == "TRUE":
                                cf_if_status = terminal_action
                        elif source_funnel_id:
                            cf_if_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, source_funnel_id, filter_group_id, filter_id, source_funnel_id, "SNOOZED", comment, token, session=session)
                            cf_if_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                            if cf_if_status == "TRUE":
                                cf_if_status = "SNOOZED"

                    # IF -> PF Write API (only when CF -> IF movement succeeded)
                    if str(if_pf_status).strip().upper() == "DONE":
                        if_pf_status = "DONE"
                    elif str(cf_if_status).strip().upper() in ("DONE", "TRUE") and industry_funnel_id and publish_funnel_id:
                        if_pf_status = await WriteAPI_Domain_Funnel_async(domain_profile_id, industry_funnel_id, None, None, publish_funnel_id, if_pf_action, comment, token, session=session, is_pf_move=True)
                        if_pf_time = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
                        if if_pf_status == "TRUE":
                            if_pf_status = "DONE"

                    valid_movement_terminals = {"DONE", "YES", "TRUE", "MOVED", "MOVED_OUT", "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"}
                    def _is_valid_ts_movement(s: str) -> bool:
                        s = str(s).strip()
                        return len(s) >= 8 and (":" in s or "/" in s or "-" in s) and s.upper() not in valid_movement_terminals and not s.startswith("http")

                    cf_val = str(cf_if_status).strip().upper()
                    pf_val = str(if_pf_status).strip().upper()
                    is_moved_ingest = (
                        cf_val in valid_movement_terminals or
                        pf_val in valid_movement_terminals or
                        _is_valid_ts_movement(cf_if_time) or
                        _is_valid_ts_movement(if_pf_time)
                    )

                    # Post-movement hashtags sync (with full token retries)
                    from fwd_engine.ai.prompt_store import resolve_feed_check_tag
                    _ing_existing_tags = [t.strip() for t in str(ht_val).split(",") if t.strip()]
                    _ing_fc_tag = resolve_feed_check_tag(
                        _RUN_CACHE.get("centralised_prompts") if isinstance(_RUN_CACHE, dict) else None,
                        safe_str(row[COL_FEED_NAME]).strip() if len(row) > COL_FEED_NAME else "",
                        safe_str(row[COL_FEED_ID]).strip() if len(row) > COL_FEED_ID else "",
                        safe_str(row[COL_FEED_VERIFICATION]).strip() if len(row) > COL_FEED_VERIFICATION else "",
                    )
                    _ing_extra_st: Dict[str, str] = {}
                    tag_status_if, tag_status_pf, tag_status_discovery, discovery_bq = await sync_post_movement_hashtags_async(
                        domain,
                        cf_if_status,
                        if_pf_status,
                        tag_status_if,
                        tag_status_pf,
                        tag_status_discovery,
                        industry_funnel_id=industry_funnel_id,
                        output_data_if=output_data_if,
                        token=token,
                        session=session,
                        is_moved=is_moved_ingest,
                        feed_check_tag=_ing_fc_tag,
                        existing_hashtags=_ing_existing_tags,
                        extra_tag_status_out=_ing_extra_st,
                    )
                    synced_tags_list = []
                    if str(tag_status_if).strip().upper() in ("YES", "TRUE"):
                        synced_tags_list.append("bu_llm_industry_prediction")
                    if str(tag_status_pf).strip().upper() in ("YES", "TRUE"):
                        synced_tags_list.append("bu_llm_feed_prediction")
                    if str(discovery_bq).strip().lower() == "yes":
                        synced_tags_list.append("bu_llm_discovery_processing")
                    if _ing_fc_tag and str(_ing_extra_st.get("feed_check_tag") or "").strip().upper() in ("YES", "TRUE") and _ing_fc_tag.lower() not in [t.lower() for t in synced_tags_list]:
                        synced_tags_list.append(_ing_fc_tag)
                    res_write = [cf_if_status, cf_if_time, if_pf_status, if_pf_time, ", ".join(synced_tags_list)]
                    LOCAL_CACHE.save_record(domain, {
                        "cf_if_status": cf_if_status,
                        "cf_if_time": cf_if_time,
                        "if_pf_status": if_pf_status,
                        "if_pf_time": if_pf_time,
                        "tag_status_if": tag_status_if,
                        "tag_status_pf": tag_status_pf,
                        "discovery_bq": discovery_bq,
                        "combined_hashtags": ", ".join(synced_tags_list),
                        "updated_at": datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                    })
                    return res_write

            for r_idx, row in enumerate(batch):
                tasks.append(asyncio.create_task(_process_row_ingestion(row, start_row + r_idx)))

            b_results = await asyncio.gather(*tasks, return_exceptions=True)
            batch_write = []
            for r in b_results:
                processed += 1
                if isinstance(r, Exception) or r is None:
                    fail += 1
                    batch_write.append([""] * 5)
                else:
                    success += 1
                    batch_write.append(r)

            if batch_write:
                write_col_ing = COL_WRITE_API_STATUS + 1
                await write_sheet_data(client, SHEET_ID, EXTRACTING_SHEET_NAME, batch_write, start_row, write_col_ing)

            update_progress_file(
                processed, total, success, fail,
                phase="Phase 4: Ingestion Write APIs",
                stage_details=f"Batch {b_idx + 1}/{len(batches)}: {processed}/{total} rows processed",
                pending_tc=0,
                mode="phase4",
                scraped_count=base_scraped,
                tc_success=base_tc_success,
                nim_count=base_nim,
                gemini_count=base_gemini,
                tracxn_count=base_tracxn + success
            )

# Async task wrapper
def task():
    try:
        asyncio.run(main())
    except Exception as e:
        logging.error(f"Scheduled task error: {e}")


async def _run_pipeline_core(start_row: int = None, mode: str = None, sheet_id: str = None):
    try:
        start_row_arg = start_row if start_row is not None else (int(sys.argv[1]) if len(sys.argv) > 1 and sys.argv[1].isdigit() else 3)
        mode_arg = mode if mode is not None else ("full" if len(sys.argv) <= 2 or sys.argv[2].startswith("--") else sys.argv[2])
        custom_sheet_id = sheet_id
        if custom_sheet_id is None and "--sheet_id" in sys.argv:
            idx = sys.argv.index("--sheet_id")
            if idx + 1 < len(sys.argv):
                custom_sheet_id = sys.argv[idx + 1]

        active_sheet_id = custom_sheet_id or CF_SHEET_ID
        logging.info(f"Discovery Engine Pipeline starting: start_row={start_row_arg}, mode={mode_arg}, sheet_id={active_sheet_id}")

        try:
            curr_state = EXEC_TRACKER.get_state()
            if curr_state.get("active_pid") != os.getpid():
                EXEC_TRACKER.record_start(
                    sheet=os.path.basename(BASE_DIR),
                    sheet_id=active_sheet_id,
                    start_row=start_row_arg,
                    mode=mode_arg,
                    pid=os.getpid()
                )
        except Exception:
            pass

        if is_5am_ist_cutoff():
            logging.warning("⏰ 11:30 PM IST daily cutoff active. Pipeline execution halted during daily domain refresh window.")
            try:
                EXEC_TRACKER.record_5am_cutoff()
            except Exception:
                pass
            sys.exit(0)

        client = await get_gspread_client()
        gc = get_gspread_client_General()

        if gc is None:
            gc = get_gspread_client()

        # Initialize Once-Per-Run Local Config Cache (downloads config once from Google Sheets)
        run_cfg = await asyncio.to_thread(load_or_refresh_run_config, gc, True)

        # Bind runtime multi-token replacement configs, summary prompt, and IF base prompt from live Config Sheet
        global replacable_char, replacable_char_Domain, summery_base_prompt, if_pred_base_prompt
        if run_cfg.get("basic_config"):
            cfg_rc = run_cfg["basic_config"].get("Replacable_Charecter")
            cfg_rc_dom = run_cfg["basic_config"].get("Replacable_Charecter_Domain")
            cfg_sum_prompt = run_cfg["basic_config"].get("Basic_Prompt_Summery")
            cfg_if_prompt = run_cfg["basic_config"].get("Basic_Prompt_IF_Predctn")
            if cfg_rc:
                replacable_char = cfg_rc
            if cfg_rc_dom:
                replacable_char_Domain = cfg_rc_dom
            if cfg_sum_prompt:
                summery_base_prompt = cfg_sum_prompt
            if cfg_if_prompt:
                if_pred_base_prompt = cfg_if_prompt
            logging.info(f"Loaded multi-token configs: replacable_char='{replacable_char}', replacable_char_Domain='{replacable_char_Domain}'")

        cache_id_IF_Prediction = run_cfg.get("cache_id_IF_Prediction")
        token_IF_Prediction = run_cfg.get("token_IF_Prediction")
        date_IF_Prediction = run_cfg.get("date_IF_Prediction")
        status_IF_Prediction = run_cfg.get("status_IF_Prediction")
        exp_date_IF_Prediction = run_cfg.get("exp_date_IF_Prediction")

        logging.info("***************** IF Prediction - Cache ID Retrieved *******************")
        logging.info(f"Cache ID: {cache_id_IF_Prediction} (Status: {status_IF_Prediction}, Date: {date_IF_Prediction})")
        
        # Proactively validate Cache ID with Gemini API: check validity and remaining hours.
        # If missing, invalid, or expiring in < 18 hours, immediately create a fresh 24h cache!
        cache_id_IF_Prediction, was_regen = ensure_valid_gemini_cache(
            gc=gc,
            current_cache_id=cache_id_IF_Prediction,
            prompt_text=if_pred_base_prompt,
            gemini_token=token_IF_Prediction,
            min_hours_required=18.0,
        )
        if cache_id_IF_Prediction:
            status_IF_Prediction = "Success"
            logging.info(f"✅ Utilizing active Gemini Cache ID: {cache_id_IF_Prediction} for Industry Funnel predictions.")
        else:
            logging.warning("⚠️ No valid Gemini Cache ID available. Falling back to direct Gemini_API_ASYNC predictions.")

        # Config - Funnel Wise Prompts
        config_funnel_prompt = Return_Base_Prompt_FunnelWise(gc)
        config_funnel_id_prompt = config_funnel_prompt["FunnelIdPromptMap"]
        config_funnel_name_prompt = config_funnel_prompt["FunnelNamePromptMap"]
        config_funnel_name_Feed_Cached_prompt = config_funnel_prompt["Feed_cache_Id"]
        config_funnel_name_Feed_Cached_API_Token = config_funnel_prompt["Feed_cache_Info_API_Token"]
        config_funnel_name_Feed_Cached_Model = config_funnel_prompt["Feed_cache_Info_Model"]
        config_funnel_name_Feed_Cached_Gen_Date = config_funnel_prompt["Feed_cache_Info_Gen_Date"]
        config_funnel_name_Feed_Cached_Final_Status = config_funnel_prompt["Feed_cache_Info_Final_Status"]

        # Config - Feed Wise Funnel Info
        global config_feed_num_funnel_map, config_feed_name_funnel_map
        config_feed_wise_funnel = Return_Funnel_FeedWise(gc)
        config_feed_num_funnel_map = config_feed_wise_funnel["FeedNumFunnelMap"]
        config_feed_name_funnel_map = config_feed_wise_funnel["FeedNameFunnelMap"]

        # Caller - NIM Model Detail & Tokens (Direct from sharded pool)
        unique_tokens = list(NIM_HARDCODED_KEYS)
        model_to_pick = settings.Nvidia_Base_Model

        token_rotator = NIM_KEY_MANAGER or NIMKeyManager(unique_tokens)
        logging.info(f"NIMKeyManager initialized with {token_rotator.total_tokens} keys from environment.")

        # Pre-flight validate and prune invalid/expired tokens for Tracxn and NIM APIs
        logging.info("Starting pre-flight validation of Tracxn API tokens...")
        await TRACXN_KEY_MANAGER.validate_and_prune_all_tokens()
        logging.info("Starting pre-flight validation of NVIDIA NIM API keys...")
        await token_rotator.validate_and_prune_all_keys()
        if 'NIM_KEY_MANAGER' in globals() and NIM_KEY_MANAGER is not None:
            NIM_KEY_MANAGER.keys = list(token_rotator.keys)
            NIM_KEY_MANAGER.invalid_keys = set(token_rotator.invalid_keys)
        for _stage_name in ("NIM_SD_LD_KEY_MANAGER", "NIM_IF_KEY_MANAGER", "NIM_FEED_KEY_MANAGER"):
            _smgr = globals().get(_stage_name)
            if _smgr is not None and _smgr is not token_rotator and getattr(_smgr, "keys", None):
                try:
                    await _smgr.validate_and_prune_all_keys()
                except Exception as _sv_err:
                    logging.warning(f"Pre-flight validation warning for {_stage_name}: {_sv_err}")

        if model_to_pick:
            global Nvidia_Base_Model
            Nvidia_Base_Model = model_to_pick

        # Extraction & Prediction Phase
        if mode_arg != "phase4":
            try:
                await Integrated_Extract_domains(
                    client,
                    active_sheet_id,
                    CF_EXTRACTING_SHEET_NAME,
                    cache_id_IF_Prediction,
                    token_IF_Prediction,
                    date_IF_Prediction,
                    status_IF_Prediction,
                    exp_date_IF_Prediction,
                    config_funnel_prompt,
                    config_funnel_id_prompt,
                    config_funnel_name_prompt,
                    config_funnel_name_Feed_Cached_prompt,
                    config_funnel_name_Feed_Cached_API_Token,
                    config_funnel_name_Feed_Cached_Model,
                    config_funnel_name_Feed_Cached_Gen_Date,
                    config_funnel_name_Feed_Cached_Final_Status,
                    token_rotator=token_rotator,
                    start_row_num=start_row_arg,
                    mode=mode_arg
                )
                logging.info(f"Integrated_Extract_domains phase ({mode_arg}) completed.")
            except Exception as e:
                logging.error(f"Error in Integrated_Extract_domains: {e}")
                raise
        else:
            logging.info("Phase 4 mode: skipping Integrated_Extract_domains phase.")

        # Phase 4 Ingestion Write APIs
        if mode_arg == "phase4" and not os.path.exists(STOP_FILE):
            logging.info("***************** Phase 4: Ingestion Write APIs Started *******************")
            try:
                await Execute_Phase4_Ingestion_Write_APIs(client, mainheaders, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row_num=start_row_arg)
                logging.info("Execute_Phase4_Ingestion_Write_APIs completed.")
            except Exception as e:
                logging.error(f"Error in Execute_Phase4_Ingestion_Write_APIs: {e}")
                raise

        # Review & Rejection Write API Phase
        if mode_arg in ("full", "phase4") and not os.path.exists(STOP_FILE):
            logging.info("***************** Review & Write API Phase Started *******************")
            try:
                await Process_Review_Caller(client, mainheaders, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row_num=start_row_arg, mode=mode_arg)
                logging.info("Process_Review_Caller phase completed.")
            except Exception as e:
                logging.error(f"Error in Process_Review_Caller: {e}")
                raise

        # Post-Pass-1 2-Tier Idle Recovery Loop (runs until nightly cutoffs):
        #   Tier 1 (up to 23:30 IST): Retry ALL domains with scraped data where NIM failed at any stage
        #                             (respecting terminal states & Gemini Feed Check retry constraints).
        #   Tier 2 (after Tier 1 == 0 AND before 23:00 IST): Re-attempt recoverable scraping failures via
        #                             WaterfallScraper in strict recoverability priority (1: timeout/5xx ->
        #                             2: WAF/403/429 -> 3: thin JS shell <400c; never DNS/parked/redirect/404).
        recovery_aborted = False
        FLUSH_FILE_CORE = os.path.join(_SHEET_DIR if _SHEET_DIR else BASE_DIR, ".flush_requested")

        async def _finalize_to_be_checked_rows(rec_sess, rows_snapshot):
            """Flips any remaining Pass-1 'TO BE CHECKED' rows to 'NOT WORKING' (+ 30d Non-P0 snooze / P0 Discovery - Manual)."""
            from fwd_engine.ai.recovery_scheduler import collect_to_be_checked_rows
            tbc_rows = collect_to_be_checked_rows(
                rows_snapshot,
                start_row_num=start_row_arg,
                get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
            )
            if not tbc_rows:
                return 0
            logging.info(f"🏁 [Two-Stage Col T Finalizer] Finalizing {len(tbc_rows)} remaining 'TO BE CHECKED' rows -> 'NOT WORKING'...")
            now_fin_ts = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
            can_sn = (
                os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").lower() == "true"
                and not is_tracxn_write_cutoff_window()
                and not is_5am_ist_cutoff()
                and 'TRACXN_CLIENT' in globals()
                and TRACXN_CLIENT is not None
            )
            fin_ranges = []
            sn_sem = asyncio.Semaphore(10)

            async def _fin_one(item):
                dom_f = item["domain"]
                r_num_f = item["row_num"]
                row_f = item["row"]
                is_p0_f = is_p0_payload(row_f)
                man_f = "Discovery - Manual" if is_p0_f else ""
                sn_st = ""
                if not is_p0_f and can_sn:
                    dpid_f = safe_str(row_f[10]).strip() if len(row_f) > 10 else ""
                    if dpid_f:
                        src_f = safe_str(row_f[2]).strip() if len(row_f) > 2 else ""
                        if not src_f or src_f == "-":
                            src_f = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id())
                        fg_f = safe_str(row_f[4]).strip() if len(row_f) > 4 else ""
                        fi_f = safe_str(row_f[6]).strip() if len(row_f) > 6 else ""
                        async with sn_sem:
                            try:
                                tok_f = await TRACXN_CLIENT._acquire_token()
                                res_f = await TRACXN_CLIENT.snooze_domain_safe(
                                    rec_sess, dpid_f, src_f, fg_f, fi_f,
                                    "Unable to scrape website after Tier 2 recovery - snoozed for 30 days",
                                    token=tok_f, snooze_days="30",
                                )
                                res_u = str(res_f).strip().upper()
                                if res_u in ("YES", "TRUE"):
                                    sn_st = "SNOOZED"
                                elif res_u == "UNASSIGNABLE":
                                    sn_st = "SKIPPED_UNASSIGNABLE"
                            except Exception as sn_e:
                                logging.debug(f"Finalize TO BE CHECKED snooze warning for {dom_f}: {sn_e}")
                rec_upd = {"engineClearedStatus": "NOT WORKING", "updated_at": now_fin_ts}
                if sn_st:
                    rec_upd["cf_if_status"] = sn_st
                    rec_upd["cf_if_time"] = now_fin_ts
                if man_f:
                    rec_upd["manual_team"] = man_f
                LOCAL_CACHE.save_record(dom_f, rec_upd)
                fin_ranges.append((r_num_f, COL_CRAWLING_STATUS + 1, [["NOT WORKING"]]))
                if sn_st:
                    fin_ranges.append((r_num_f, COL_WRITE_API_STATUS + 1, [[sn_st, now_fin_ts]]))
                if man_f:
                    fin_ranges.append((r_num_f, COL_MANUAL_WORK + 1, [[man_f]]))

            await asyncio.gather(*(_fin_one(it) for it in tbc_rows), return_exceptions=True)
            if fin_ranges:
                try:
                    await batch_write_sheet_ranges(client, active_sheet_id, CF_EXTRACTING_SHEET_NAME, fin_ranges)
                except Exception as fw_err:
                    logging.warning(f"Two-stage Col T batch finalization write warning: {fw_err}")
            return len(tbc_rows)

        if not os.path.exists(STOP_FILE) and mode_arg in ("full", "phase2", "phase3"):
            from fwd_engine.ai.recovery_scheduler import (
                select_nim_recovery_candidates,
                select_priority_scrape_recovery_candidates,
            )

            max_nim_attempts = max(0, int(os.getenv("POST_PASS1_MAX_NIM_ATTEMPTS", "20") or 20))
            max_gemini_attempts = max(1, int(os.getenv("POST_PASS1_MAX_GEMINI_ATTEMPTS", "5") or 5))
            nim_cooldown_every = max(1, int(os.getenv("POST_PASS1_NIM_COOLDOWN_EVERY", "5") or 5))
            nim_cooldown_sec = max(30, int(os.getenv("POST_PASS1_NIM_COOLDOWN_SEC", "600") or 600))
            max_stagnant_nim = max(1, int(os.getenv("POST_PASS1_MAX_STAGNANT_NIM_ROUNDS", "3") or 3))
            stagnant_backoff_sec = max(30, int(os.getenv("POST_PASS1_STAGNANT_BACKOFF_SEC", "300") or 300))
            max_scrape_attempts = max(1, int(os.getenv("POST_PASS1_MAX_SCRAPE_ATTEMPTS", "2") or 2))
            scrape_chunk_size = max(10, int(os.getenv("POST_PASS1_SCRAPE_CHUNK_SIZE", "40") or 40))

            nim_attempts_map: Dict[str, int] = {}
            gemini_attempts_map: Dict[str, int] = {}
            nim_cooldown_map: Dict[str, float] = {}
            scrape_attempts_map: Dict[str, int] = {}
            stagnant_nim_rounds = 0
            any_recovered_since_review = False
            recovery_cycle = 0
            last_pf_rec: List[List[Any]] = []

            rec_connector = aiohttp.TCPConnector(limit=100, ttl_dns_cache=300, ssl=False)
            async with aiohttp.ClientSession(connector=rec_connector) as rec_session:
                while not os.path.exists(STOP_FILE) and not is_5am_ist_cutoff() and not is_nim_drain_cutoff_window() and not os.path.exists(FLUSH_FILE_CORE):
                    recovery_cycle += 1
                    pf_rec = None
                    for _rd_try in range(1, 4):
                        try:
                            pf_rec = await read_sheet_data(client, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row=start_row_arg)
                            break
                        except Exception as e_rf:
                            logging.warning(
                                f"Could not read sheet data for Post-Pass-1 recovery cycle {recovery_cycle} "
                                f"(attempt {_rd_try}/3): {e_rf}"
                            )
                            if _rd_try < 3:
                                await asyncio.sleep(5 * _rd_try)
                    if pf_rec is None:
                        recovery_aborted = True
                        break
                    if not pf_rec:
                        recovery_aborted = True
                        break
                    last_pf_rec = pf_rec

                    # --- TIER 1: NIM Recovery on all scraped domains where NIM failed at any stage ---
                    nim_cands = select_nim_recovery_candidates(
                        pf_rec,
                        start_row_num=start_row_arg,
                        get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
                        attempts_map=nim_attempts_map,
                        max_attempts=max_nim_attempts,
                        max_gemini_attempts=max_gemini_attempts,
                        gemini_attempts_map=gemini_attempts_map,
                        cooldown_map=nim_cooldown_map,
                        now_ts=time.time(),
                    )

                    if nim_cands:
                        if stagnant_nim_rounds >= max_stagnant_nim:
                            # Do NOT fall prematurely into Tier 2 or Completed while NIM candidates remain!
                            # Back off cleanly (default 5 min) so transient NIM provider outages can clear before 23:30 IST.
                            logging.info(
                                f"⏳ [Post-Pass-1 Tier 1] {len(nim_cands)} NIM candidate(s) still pending after "
                                f"{stagnant_nim_rounds} stagnant rounds. Backing off {stagnant_backoff_sec}s before retrying Tier 1..."
                            )
                            for _ in range(stagnant_backoff_sec):
                                if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE_CORE):
                                    break
                                await asyncio.sleep(1)
                            stagnant_nim_rounds = 0
                            continue

                        stage_counts: Dict[str, int] = {}
                        for _c in nim_cands:
                            stage_counts[_c["stage"]] = stage_counts.get(_c["stage"], 0) + 1
                        logging.info(
                            f"🔄 [Post-Pass-1 Tier 1 NIM Recovery | Cycle {recovery_cycle}] "
                            f"Retrying {len(nim_cands)} scraped domains with NIM/downstream failures ({stage_counts})..."
                        )
                        update_progress_file(
                            0, len(pf_rec), 0, 0,
                            phase=f"Post-Pass-1 Tier 1: NIM Recovery ({len(nim_cands)} remaining)",
                            stage_details=f"Tier 1 NIM Recovery cycle {recovery_cycle}: {stage_counts}",
                            mode=mode_arg,
                            force=True,
                        )
                        nim_sem_rec = asyncio.Semaphore(max(6, min(18, len(nim_cands))))

                        async def _run_tier1_one(cand: Dict[str, Any]):
                            if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE_CORE):
                                return
                            dom_c = cand["domain"]
                            if cand.get("stage") == "post_nim_feed_check":
                                gemini_attempts_map[dom_c] = gemini_attempts_map.get(dom_c, 0) + 1
                            else:
                                prev_cnt = nim_attempts_map.get(dom_c, 0) + 1
                                nim_attempts_map[dom_c] = prev_cnt
                                if (
                                    prev_cnt % nim_cooldown_every == 0
                                    and (max_nim_attempts == 0 or prev_cnt < max_nim_attempts)
                                ):
                                    nim_cooldown_map[dom_c] = time.time() + nim_cooldown_sec
                            try:
                                await Integrated_Process_domain(
                                    rec_session,
                                    cand["row"][0],
                                    cand["row_num"],
                                    client,
                                    nim_sem_rec,
                                    list(cand["row"]),
                                    active_sheet_id,
                                    CF_EXTRACTING_SHEET_NAME,
                                    cache_id_IF_Prediction,
                                    token_IF_Prediction,
                                    date_IF_Prediction,
                                    status_IF_Prediction,
                                    exp_date_IF_Prediction,
                                    config_funnel_prompt,
                                    config_funnel_id_prompt,
                                    config_funnel_name_prompt,
                                    config_funnel_name_Feed_Cached_prompt,
                                    config_funnel_name_Feed_Cached_API_Token,
                                    config_funnel_name_Feed_Cached_Model,
                                    config_funnel_name_Feed_Cached_Gen_Date,
                                    config_funnel_name_Feed_Cached_Final_Status,
                                    token_rotator,
                                    mode=mode_arg,
                                    write_to_sheet=True,
                                    force_rescrape=False,
                                )
                            except Exception as t1_err:
                                logging.warning(f"Tier 1 NIM recovery error for {dom_c}: {t1_err}")

                        await asyncio.gather(*(_run_tier1_one(c) for c in nim_cands), return_exceptions=True)
                        any_recovered_since_review = True

                        # Re-evaluate how many NIM candidates actually progressed
                        try:
                            pf_after_t1 = await read_sheet_data(client, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row=start_row_arg)
                        except Exception:
                            pf_after_t1 = pf_rec
                        remaining_t1 = select_nim_recovery_candidates(
                            pf_after_t1,
                            start_row_num=start_row_arg,
                            get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
                            attempts_map=nim_attempts_map,
                            max_attempts=max_nim_attempts,
                            max_gemini_attempts=max_gemini_attempts,
                            gemini_attempts_map=gemini_attempts_map,
                            cooldown_map=nim_cooldown_map,
                            now_ts=time.time(),
                        )
                        if len(remaining_t1) < len(nim_cands):
                            stagnant_nim_rounds = 0
                            logging.info(
                                f"✅ [Post-Pass-1 Tier 1] Recovered {len(nim_cands) - len(remaining_t1)}/{len(nim_cands)} domains "
                                f"({len(remaining_t1)} remaining)."
                            )
                        else:
                            stagnant_nim_rounds += 1
                            cooldown_s = min(120, 30 * stagnant_nim_rounds)
                            logging.info(
                                f"⏳ [Post-Pass-1 Tier 1] Stagnant round {stagnant_nim_rounds}/{max_stagnant_nim} "
                                f"({len(remaining_t1)} still pending). Cooling down {cooldown_s}s..."
                            )
                            for _ in range(cooldown_s):
                                if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE_CORE):
                                    break
                                await asyncio.sleep(1)
                        continue

                    # --- TIER 2: Priority Waterfall Re-Scrape Recovery (ONLY after Tier 1 is empty & before 23:00 IST) ---
                    if is_pre_cutoff_window() or mode_arg != "full":
                        await _finalize_to_be_checked_rows(rec_session, pf_rec)
                        cooling_after_scrape = select_nim_recovery_candidates(
                            pf_rec,
                            start_row_num=start_row_arg,
                            get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
                            attempts_map=nim_attempts_map,
                            max_attempts=max_nim_attempts,
                            max_gemini_attempts=max_gemini_attempts,
                            gemini_attempts_map=gemini_attempts_map,
                            cooldown_map=None,
                        )
                        if mode_arg == "full" and cooling_after_scrape and not is_nim_drain_cutoff_window() and not is_5am_ist_cutoff():
                            now_c = time.time()
                            next_wake = min(
                                (float(nim_cooldown_map.get(c["domain"], now_c + 60.0)) for c in cooling_after_scrape),
                                default=now_c + 60.0,
                            )
                            sleep_c = max(1, min(60, int(next_wake - now_c) + 1))
                            logging.info(
                                f"⏳ [Post-Pass-1 Tier 1] Scraping cutoff reached; waiting {sleep_c}s for "
                                f"{len(cooling_after_scrape)} cooling NIM candidate(s) before 23:30 IST..."
                            )
                            for _ in range(sleep_c):
                                if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE_CORE):
                                    break
                                await asyncio.sleep(1)
                            continue
                        logging.info(
                            "🏁 [Post-Pass-1 Recovery] Tier 1 complete and scraping cutoff active (or non-full mode). Finalizing TO BE CHECKED rows."
                        )
                        break

                    scrape_cands = select_priority_scrape_recovery_candidates(
                        pf_rec,
                        start_row_num=start_row_arg,
                        get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
                        attempts_map=scrape_attempts_map,
                        max_attempts=max_scrape_attempts,
                    )
                    if not scrape_cands:
                        cooling_t1 = select_nim_recovery_candidates(
                            pf_rec,
                            start_row_num=start_row_arg,
                            get_cache=lambda d: LOCAL_CACHE.get_record(d) if 'LOCAL_CACHE' in globals() else None,
                            attempts_map=nim_attempts_map,
                            max_attempts=max_nim_attempts,
                            max_gemini_attempts=max_gemini_attempts,
                            gemini_attempts_map=gemini_attempts_map,
                            cooldown_map=None,
                        )
                        if cooling_t1 and not is_nim_drain_cutoff_window() and not is_5am_ist_cutoff():
                            now_c = time.time()
                            next_wake = min(
                                (float(nim_cooldown_map.get(c["domain"], now_c + 60.0)) for c in cooling_t1),
                                default=now_c + 60.0,
                            )
                            sleep_c = max(1, min(60, int(next_wake - now_c) + 1))
                            logging.info(
                                f"⏳ [Post-Pass-1 Tier 1] {len(cooling_t1)} NIM candidate(s) cooling down (Tier 2 empty). "
                                f"Waiting {sleep_c}s before resuming retries..."
                            )
                            for _ in range(sleep_c):
                                if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_nim_drain_cutoff_window() or os.path.exists(FLUSH_FILE_CORE):
                                    break
                                await asyncio.sleep(1)
                            continue
                        logging.info("🏁 [Post-Pass-1 Recovery] Both Tier 1 (NIM) and Tier 2 (Waterfall) have 0 recoverable candidates. Finalizing TO BE CHECKED rows.")
                        await _finalize_to_be_checked_rows(rec_session, pf_rec)
                        break

                    chunk = scrape_cands[:scrape_chunk_size]
                    prio_counts: Dict[int, int] = {}
                    for _sc in chunk:
                        prio_counts[_sc["priority"]] = prio_counts.get(_sc["priority"], 0) + 1
                    logging.info(
                        f"🌊 [Post-Pass-1 Tier 2 Priority Waterfall Recovery | Cycle {recovery_cycle}] "
                        f"Re-scraping chunk of {len(chunk)}/{len(scrape_cands)} domains (priorities={prio_counts})..."
                    )
                    update_progress_file(
                        0, len(pf_rec), 0, 0,
                        phase=f"Post-Pass-1 Tier 2: Priority Waterfall Recovery ({len(scrape_cands)} eligible)",
                        stage_details=f"Tier 2 chunk {len(chunk)}/{len(scrape_cands)} | priorities {prio_counts}",
                        mode=mode_arg,
                        force=True,
                    )
                    t2_sem = asyncio.Semaphore(max(4, min(12, len(chunk))))

                    async def _run_tier2_one(cand: Dict[str, Any]):
                        if os.path.exists(STOP_FILE) or is_5am_ist_cutoff() or is_pre_cutoff_window():
                            return
                        dom_c = cand["domain"]
                        scrape_attempts_map[dom_c] = scrape_attempts_map.get(dom_c, 0) + 1
                        try:
                            await Integrated_Process_domain(
                                rec_session,
                                cand["row"][0],
                                cand["row_num"],
                                client,
                                t2_sem,
                                list(cand["row"]),
                                active_sheet_id,
                                CF_EXTRACTING_SHEET_NAME,
                                cache_id_IF_Prediction,
                                token_IF_Prediction,
                                date_IF_Prediction,
                                status_IF_Prediction,
                                exp_date_IF_Prediction,
                                config_funnel_prompt,
                                config_funnel_id_prompt,
                                config_funnel_name_prompt,
                                config_funnel_name_Feed_Cached_prompt,
                                config_funnel_name_Feed_Cached_API_Token,
                                config_funnel_name_Feed_Cached_Model,
                                config_funnel_name_Feed_Cached_Gen_Date,
                                config_funnel_name_Feed_Cached_Final_Status,
                                token_rotator,
                                mode="full",
                                write_to_sheet=True,
                                force_rescrape=True,
                            )
                        except Exception as t2_err:
                            logging.warning(f"Tier 2 Waterfall recovery error for {dom_c}: {t2_err}")

                    await asyncio.gather(*(_run_tier2_one(c) for c in chunk), return_exceptions=True)
                    any_recovered_since_review = True
                    # Reset NIM stagnation counter so any newly scraped domains that hit NIM failures get Tier 1 priority next
                    stagnant_nim_rounds = 0
                    await asyncio.sleep(2)

                # If exited recovery loop on 23:00+ cutoff without finalizing TO BE CHECKED, finalize cleanly before exit
                if last_pf_rec and is_pre_cutoff_window() and not os.path.exists(STOP_FILE) and not is_5am_ist_cutoff():
                    try:
                        await _finalize_to_be_checked_rows(rec_session, last_pf_rec)
                    except Exception as fin_ex:
                        logging.warning(f"Post-cutoff TO BE CHECKED finalization warning: {fin_ex}")

            if any_recovered_since_review and not os.path.exists(STOP_FILE) and not is_5am_ist_cutoff() and not is_tracxn_write_cutoff_window():
                try:
                    await Process_Review_Caller(client, mainheaders, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row_num=start_row_arg, mode=mode_arg)
                except Exception as e_rev_rec:
                    logging.warning(f"Post-Pass-1 final Process_Review_Caller warning: {e_rev_rec}")

        # Dynamic Completion Metric Calculation — Zero Hardcoded Values, Zero False Completions
        fin_tc_scraped = 0
        try:
            pf_final = await read_sheet_data(client, active_sheet_id, CF_EXTRACTING_SHEET_NAME, start_row=start_row_arg)
            fin_tc_failed = 0
            fin_nim_succ = 0
            fin_nim_nocontent = 0
            fin_total = 0
            for r in pf_final:
                if not r or not safe_str(r[0]).strip():
                    continue
                fin_total += 1
                dom_k = safe_str(r[0]).strip().lower()
                c_rec = LOCAL_CACHE.get_record(dom_k) if 'LOCAL_CACHE' in globals() else None
                st_tc = (safe_str(r[COL_SCRAPING_STATUS]) if len(r) > COL_SCRAPING_STATUS else str((c_rec or {}).get("tc_status") or "")).strip().upper()
                raw_c = str((c_rec or {}).get("scrappingBeautySoup") or "").strip()
                if st_tc.startswith("SUCCESS") or raw_c:
                    fin_tc_scraped += 1
                elif st_tc == "FAILED":
                    fin_tc_failed += 1
                sum_st = str((c_rec or {}).get("summary_status") or "").strip().upper()
                if sum_st == "SUCCESS" or (len(r) > COL_LD and len(safe_str(r[COL_LD]).strip()) > 10):
                    fin_nim_succ += 1
                elif sum_st in ("NO_CONTENT", "FAILED_NO_CONTENT"):
                    fin_nim_nocontent += 1
            fin_tc = min(fin_total, fin_tc_scraped + fin_tc_failed)
            fin_nim = min(fin_tc_scraped, fin_nim_succ + fin_nim_nocontent)

            fin_gem_if = sum(1 for r in pf_final if r and safe_str(r[0]).strip() and len(r) > OP_IDX_IF_NUM and safe_str(r[OP_IDX_IF_NUM]).strip())
            fin_gem_feed = sum(1 for r in pf_final if r and safe_str(r[0]).strip() and len(r) > OP_IDX_FEED_NUM and safe_str(r[OP_IDX_FEED_NUM]).strip())
            fin_gem = min(fin_nim_succ, max(fin_gem_if, fin_gem_feed))

            fin_tracxn = min(fin_gem, sum(1 for r in pf_final if r and safe_str(r[0]).strip() and is_row_fully_completed(r)))
            fin_eligible = sum(1 for r in pf_final if r and safe_str(r[0]).strip() and is_row_eligible_for_next_dept(r))
        except Exception as fin_rd_err:
            logging.warning(f"Final read_sheet_data failed ({fin_rd_err}); preserving prior .progress.json counts instead of zeroing.")
            prev_p = {}
            try:
                if os.path.exists(PROGRESS_FILE):
                    with open(PROGRESS_FILE, "r", encoding="utf-8") as _pf:
                        prev_p = json.load(_pf)
            except Exception:
                pass
            fin_tc = int(prev_p.get("scraped_count", 0) or 0)
            fin_tc_scraped = int(prev_p.get("tc_success", fin_tc) or 0)
            fin_nim = int(prev_p.get("nim_count", 0) or 0)
            fin_gem = int(prev_p.get("gemini_count", 0) or 0)
            fin_tracxn = int(prev_p.get("tracxn_count", 0) or 0)
            fin_eligible = int(prev_p.get("eligible_completed", 0) or 0)
            fin_total = int(prev_p.get("total", 0) or 0)
            recovery_aborted = True

        had_stop = os.path.exists(STOP_FILE)
        had_cutoff = (
            is_5am_ist_cutoff()
            or is_nim_drain_cutoff_window()
            or is_tracxn_write_cutoff_window()
            or os.path.exists(FLUSH_FILE_CORE)
        )

        if had_stop:
            update_progress_file(
                fin_tracxn, fin_total, fin_tc_scraped, 0,
                phase="Stopped",
                stage_details=f"Pipeline stopped by user request ({fin_tracxn}/{fin_total} moved).",
                pending_tc=0,
                mode=mode_arg,
                scraped_count=fin_tc,
                tc_success=fin_tc_scraped,
                nim_count=fin_nim,
                gemini_count=fin_gem,
                tracxn_count=fin_tracxn,
                eligible_completed=fin_eligible,
                force=True,
            )
            try:
                EXEC_TRACKER.record_user_stop()
            except Exception:
                pass
            logging.info("FWD Engine Pipeline stopped cleanly via .stop_requested (NOT marked Completed).")
        elif had_cutoff:
            update_progress_file(
                fin_tracxn, fin_total, fin_tc_scraped, 0,
                phase="Cutoff Paused",
                stage_details=f"Pipeline halted at nightly cutoff ({fin_tracxn}/{fin_total} moved).",
                pending_tc=0,
                mode=mode_arg,
                scraped_count=fin_tc,
                tc_success=fin_tc_scraped,
                nim_count=fin_nim,
                gemini_count=fin_gem,
                tracxn_count=fin_tracxn,
                eligible_completed=fin_eligible,
                force=True,
            )
            try:
                EXEC_TRACKER.record_5am_cutoff()
            except Exception:
                pass
            logging.info("FWD Engine Pipeline paused at nightly cutoff (NOT marked Completed).")
        elif fin_total <= 0 or recovery_aborted:
            logging.error(
                f"🚫 Refusing to stamp Completed (fin_total={fin_total}, recovery_aborted={recovery_aborted}). "
                "Exiting with code 2 so supervisor/guardian retries cleanly."
            )
            update_progress_file(
                fin_tracxn, fin_total, fin_tc_scraped, 0,
                phase="Failed",
                stage_details=f"Incomplete/aborted run (total={fin_total}, recovery_aborted={recovery_aborted}); awaiting retry.",
                pending_tc=0,
                mode=mode_arg,
                scraped_count=fin_tc,
                tc_success=fin_tc_scraped,
                nim_count=fin_nim,
                gemini_count=fin_gem,
                tracxn_count=fin_tracxn,
                eligible_completed=fin_eligible,
                force=True,
            )
            sys.exit(2)
        else:
            update_progress_file(
                fin_tracxn, fin_total, fin_tc_scraped, 0,
                phase="Completed",
                stage_details=f"All pipeline phases completed ({fin_tracxn}/{fin_total} domains moved).",
                pending_tc=0,
                mode=mode_arg,
                scraped_count=fin_tc,
                tc_success=fin_tc_scraped,
                nim_count=fin_nim,
                gemini_count=fin_gem,
                tracxn_count=fin_tracxn,
                eligible_completed=fin_eligible,
                force=True,
            )
            try:
                EXEC_TRACKER.record_completion()
            except Exception:
                pass
            logging.info("FWD Engine Pipeline completed successfully.")
    except SystemExit:
        raise
    except Exception as e:
        logging.error(f"Fatal error in main(): {e}")
        sys.exit(1)
    finally:
        try:
            await asyncio.to_thread(flush_redirecting_buffer)
        except Exception:
            pass
        try:
            await close_all_browser_pools()
        except Exception:
            pass
        try:
            if 'LOCAL_CACHE' in globals() and LOCAL_CACHE is not None:
                LOCAL_CACHE.close()
        except Exception:
            pass

async def run_engine_for_sheet(
    sheet_num: int = 1,
    sheet_dir: str = None,
    start_row: int = None,
    mode: str = None,
    sheet_id: str = None,
    service_name: Optional[str] = None,
    full_name: Optional[str] = None,
):
    """
    Primary orchestrator for running the discovery pipeline for any designated sheet (Sheet 1..4).
    Enforces strict single-instance execution per sheet via cross-process fcntl.flock (.pipeline.lock)
    before configuring sheet context, cache, circuit breaker, sharded NIM keys, and workers.
    """
    target_dir = sheet_dir or _get_canonical_sheet_dir(sheet_num, ensure_exists=True)
    os.makedirs(target_dir, exist_ok=True)
    lock_path = os.path.join(target_dir, ".pipeline.lock")
    lock_fd = None
    if fcntl is not None:
        try:
            lock_fd = open(lock_path, "a+", encoding="utf-8")
            fcntl.flock(lock_fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock_fd.seek(0)
            lock_fd.truncate()
            lock_fd.write(f"{os.getpid()}\n")
            lock_fd.flush()
        except BlockingIOError:
            existing_pid = ""
            try:
                lock_fd.seek(0)
                existing_pid = lock_fd.read().strip()
            except Exception:
                pass
            try:
                lock_fd.close()
            except Exception:
                pass
            logging.critical(
                f"🚫 [Single-Instance Lock] Another main.py process (PID={existing_pid or '?'}) already holds "
                f"{lock_path} for Sheet {sheet_num}. Refusing duplicate launch and exiting cleanly."
            )
            return None
        except Exception as lk_err:
            logging.warning(f"Could not acquire .pipeline.lock ({lock_path}): {lk_err}")
            if lock_fd is not None:
                try:
                    lock_fd.close()
                except Exception:
                    pass
                lock_fd = None

    try:
        configure_engine(sheet_num=sheet_num, sheet_dir=sheet_dir, sheet_id=sheet_id)
        return await _run_pipeline_core(start_row=start_row, mode=mode, sheet_id=sheet_id)
    finally:
        if lock_fd is not None:
            try:
                fcntl.flock(lock_fd.fileno(), fcntl.LOCK_UN)
            except Exception:
                pass
            try:
                lock_fd.close()
            except Exception:
                pass

async def main():
    await run_engine_for_sheet(sheet_num=CURRENT_SHEET_NUM)

if __name__ == "__main__":
    asyncio.run(main())
