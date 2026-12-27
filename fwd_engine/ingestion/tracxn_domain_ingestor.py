import os
import sys
import json
import csv
import time
import logging
import datetime
import asyncio
from typing import List, Dict, Any, Optional, Set, Tuple
import requests
import gspread
from google.oauth2.service_account import Credentials
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

load_dotenv(os.path.join(BASE_DIR, ".env"))

from fwd_engine.core.key_manager import TracxnKeyManager
from fwd_engine.reporting.gsheet_circuit_breaker import is_csv_only_mode, set_csv_only_mode, is_doc_too_large_error
from fwd_engine.ingestion.domain_filter_validator import is_domain_leaked, batch_validate_domains
from fwd_engine.reporting.daily_lifecycle import get_effective_budget, classify_filter_category
from fwd_engine.ingestion.dynamic_domain_fetcher import DynamicDomainFetcher

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger("TracxnDomainIngestor")

SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive"
]

from fwd_engine.core.llm_config import get_backlog_funnel_id, get_central_funnel_id, get_tracxn_request_source
from fwd_engine.core.sheet_registry import get_main_sheet_id, get_sheet_str

TARGET_SHEETS = [
    {
        "sheet_num": n,
        "sheet_id": get_main_sheet_id(n),
        "name": f"FWD Engine {n} - Processing Team",
    }
    for n in (1, 2, 3, 4)
]

FUNNELS = [
    {"name": "CENTRAL FUNNEL", "id": get_central_funnel_id()},
    {"name": "Central Funnel (Backlog)", "id": get_backlog_funnel_id()}
]

TRACXN_API_URL = "https://platform.tracxn.com/api/2.2/domains"
_use_backup_sa = False


def _parse_sa_json(raw: str) -> Dict[str, Any]:
    s = str(raw or "").strip()
    if (s.startswith("'") and s.endswith("'")) or (s.startswith('"') and s.endswith('"')):
        s = s[1:-1].strip()
    data = json.loads(s)
    if "private_key" in data and isinstance(data["private_key"], str):
        data["private_key"] = data["private_key"].replace("\\n", "\n")
    return data


def get_gspread_client(use_backup: Optional[bool] = None):
    global _use_backup_sa
    primary = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
    backup = os.getenv("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON", "").strip()
    pick_backup = _use_backup_sa if use_backup is None else use_backup
    chosen = (backup or primary) if pick_backup else (primary or backup)
    creds_dict = _parse_sa_json(chosen)
    creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
    return gspread.authorize(creds)


def rotate_gspread_service_account() -> bool:
    global _use_backup_sa
    primary = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "").strip()
    backup = os.getenv("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON", "").strip()
    if primary and backup:
        _use_backup_sa = not _use_backup_sa
        logger.warning(f"Rotating Google Service Account (use_backup={_use_backup_sa})")
        return True
    return False


def retry_call(fn, max_retries=10, delay=5, on_rate_limit=None):
    for attempt in range(1, max_retries + 1):
        try:
            return fn()
        except Exception as e:
            err_str = str(e)
            is_perm = isinstance(e, PermissionError) or any(c in err_str for c in ("[403]", "[404]", "PERMISSION_DENIED", "NOT_FOUND"))
            if is_perm or attempt == max_retries:
                raise
            sleep_time = delay
            if "Quota exceeded" in err_str or "429" in err_str:
                if on_rate_limit:
                    try:
                        on_rate_limit()
                    except Exception:
                        pass
                sleep_time = max(delay, 25)
                logger.warning(f"Rate limit / 429 hit (attempt {attempt}/{max_retries}). Sleeping {sleep_time}s...")
            else:
                logger.warning(f"API call failed (attempt {attempt}/{max_retries}): {e}. Retrying in {sleep_time}s...")
            time.sleep(sleep_time)
            delay = min(delay * 2, 60)

class TracxnDomainIngestor:
    def __init__(self, key_manager: Optional[TracxnKeyManager] = None):
        self.key_manager = key_manager or TracxnKeyManager()
        self.gc = get_gspread_client()
        self._http_session = requests.Session()

    def close(self) -> None:
        if getattr(self, "_http_session", None) is not None:
            try:
                self._http_session.close()
            except Exception:
                pass
            self._http_session = None
        gc = getattr(self, "gc", None)
        if gc is not None:
            try:
                sess = getattr(getattr(gc, "http_client", None), "session", None)
                if sess is not None and hasattr(sess, "close"):
                    sess.close()
            except Exception:
                pass

    def fetch_tracxn_domains(
        self,
        payload: Dict[str, Any],
        max_results: Optional[int] = None,
        start_offset: int = 0,
        *,
        max_records: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Calls Tracxn API using token rotation from TracxnKeyManager (with bounded 429/401/403 retry caps).
        Fetches up to max_results companies in pages of 100.
        """
        limit_n = max_results if max_results is not None else (max_records if max_records is not None else 100)
        results = []
        total_coverage = 0
        from_offset = start_offset
        exc_retries = 0
        rate_limit_retries = 0
        auth_retries = 0
        max_rate_retries = 8
        max_auth_retries = 8
        km = getattr(self, "key_manager", None) or getattr(self, "token_manager", None)
        http_post = self._http_session.post if getattr(self, "_http_session", None) is not None else requests.post

        while len(results) < limit_n:
            page_payload = dict(payload)
            page_size = min(100, limit_n - len(results))
            page_payload["from"] = from_offset
            page_payload["size"] = page_size

            token = km.get_next_token() if km else ""
            if not token:
                logger.error("No active Tracxn token available!")
                break

            headers = {
                "Content-Type": "application/json",
                "accessToken": token,
                "X-Request-Source": get_tracxn_request_source("Domain Ingestion")
            }

            try:
                resp = http_post(TRACXN_API_URL, json=page_payload, headers=headers, timeout=30)
                if resp.status_code == 200:
                    data = resp.json()
                    total_coverage = data.get("total_count", total_coverage)
                    page_items = data.get("result", [])
                    if not page_items:
                        break
                    results.extend(page_items)
                    from_offset += page_size
                    rate_limit_retries = 0
                    auth_retries = 0
                    if from_offset >= total_coverage:
                        break
                elif resp.status_code == 403:
                    is_unauth = False
                    try:
                        err_data = resp.json()
                        if err_data.get("errorCode") == 403000000 or "unauthorized" in str(err_data.get("message", "")).lower():
                            is_unauth = True
                    except Exception:
                        if "unauthorized" in resp.text.lower():
                            is_unauth = True

                    if is_unauth and page_payload.get("dataset") != "search":
                        logger.info(f"Tracxn 403000000 unauthorized dataset error on '{page_payload.get('dataset')}'. Falling back to 'search' without penalizing token.")
                        payload["dataset"] = "search"
                        page_payload["dataset"] = "search"
                        continue

                    if km:
                        km.handle_http_error(token, resp.status_code)
                    auth_retries += 1
                    logger.warning(f"Tracxn token invalid/expired (status {resp.status_code}, attempt {auth_retries}/{max_auth_retries}). Rotating token...")
                    if auth_retries >= max_auth_retries:
                        break
                    continue
                elif resp.status_code == 401:
                    if km:
                        km.handle_http_error(token, resp.status_code)
                    auth_retries += 1
                    logger.warning(f"Tracxn token invalid/expired (status {resp.status_code}, attempt {auth_retries}/{max_auth_retries}). Rotating token...")
                    if auth_retries >= max_auth_retries:
                        break
                    continue
                elif resp.status_code == 429:
                    if km:
                        km.handle_http_error(token, resp.status_code)
                    rate_limit_retries += 1
                    logger.warning(f"Tracxn rate limit 429 hit (attempt {rate_limit_retries}/{max_rate_retries}). Rotating token...")
                    if rate_limit_retries >= max_rate_retries:
                        logger.error(f"Aborting Tracxn fetch after {max_rate_retries} consecutive HTTP 429 responses.")
                        break
                    time.sleep(2)
                    continue
                elif resp.status_code in (500, 502, 503, 504):
                    exc_retries += 1
                    logger.warning(f"Tracxn transient HTTP {resp.status_code} (attempt {exc_retries}/4); retrying...")
                    if exc_retries >= 4:
                        break
                    time.sleep(2 * exc_retries)
                    continue
                else:
                    if km:
                        km.handle_http_error(token, resp.status_code)
                    logger.warning(f"Tracxn error status {resp.status_code}: {resp.text[:200]}")
                    break
            except Exception as e:
                exc_retries += 1
                logger.error(f"Tracxn request exception (attempt {exc_retries}/3): {e}")
                if "timeout" in str(e).lower() and payload.get("dataset") != "search":
                    logger.info("Tracxn timeout hit; falling back to dataset='search'...")
                    payload["dataset"] = "search"
                    page_payload["dataset"] = "search"
                if exc_retries >= 3:
                    logger.warning(f"Exceeded 3 retry attempts on Tracxn API. Breaking.")
                    break
                time.sleep(2)
                continue

        return {"total_coverage": total_coverage, "items": results[:limit_n]}

    def parse_company_to_62col(
        self,
        company: Dict[str, Any],
        funnel_name: str,
        funnel_id: str,
        filter_group_name: str,
        filter_group_id: str,
        filter_name: str,
        filter_id: str,
        payload_str: str,
        added_time_str: str,
    ) -> List[Any]:
        from fwd_engine.core.schema_constants import build_op_company_row

        return build_op_company_row(
            company=company,
            funnel_name=funnel_name,
            funnel_id=funnel_id,
            filter_group_name=filter_group_name,
            filter_group_id=filter_group_id,
            filter_name=filter_name,
            filter_id=filter_id,
            payload_str=payload_str,
            added_time_str=added_time_str,
        )

    parse_company_to_57col = parse_company_to_62col
    parse_company_to_67col = parse_company_to_62col

    def repopulate_clean_domains(
        self,
        fetch_fn,
        budget: int,
        fleet_seen: Set[str],
        daily_seen: Set[str],
        filter_metadata: Dict[str, Any],
        max_loop_iterations: int = 20,
        historical_seen: Optional[Set[str]] = None
    ) -> List[List[Any]]:
        """
        Executes the self-healing ingestion loop:
        1. Ingests domains from fetch_fn.
        2. Evaluates the 3 criteria (sameAs, status == PUBLISHED, feeds tagged) -> removes invalid.
        3. Evaluates duplicates (intra-batch, fleet_seen from prior sheets, daily_seen, 7-day historical_seen) -> removes duplicates.
        4. Repopulates the removed count from fetch_fn.
        5. Loops steps 2-4 until budget is fulfilled with 100% clean, unique domains.
        """
        clean_rows: List[List[Any]] = []
        clean_domains: Set[str] = set()
        offset = 0
        loop_count = 0

        while len(clean_rows) < budget and loop_count < max_loop_iterations:
            loop_count += 1
            needed = budget - len(clean_rows)
            page_size = max(needed, 100)
            items = fetch_fn(page_size, offset)
            if not items:
                break
            # Sharded Elasticsearch pagination invariant: ALWAYS advance by requested page_size, NEVER len(items)!
            offset += page_size

            for item in items:
                dom = (item.get("domain") or "").strip().lower()
                if not dom or "." not in dom:
                    continue

                # Step 2: Check 3 criteria
                is_leaked, reason = is_domain_leaked(item)
                if is_leaked:
                    logger.info(f"Purging leaked domain '{dom}' (Reason: {reason})")
                    continue

                # Step 3: Check duplicates (fleet, today's daily, 7-day history)
                if dom in clean_domains or dom in fleet_seen or dom in daily_seen or (historical_seen and dom in historical_seen):
                    logger.info(f"Purging duplicate domain '{dom}' (already in active fleet or 7-day history)")
                    continue

                # Step 4: Add clean row
                clean_domains.add(dom)
                row_57 = self.parse_company_to_57col(
                    company=item,
                    funnel_name=filter_metadata.get("funnel_name", ""),
                    funnel_id=filter_metadata.get("funnel_id", ""),
                    filter_group_name=filter_metadata.get("filter_group_name", ""),
                    filter_group_id=filter_metadata.get("filter_group_id", ""),
                    filter_name=filter_metadata.get("filter_name", ""),
                    filter_id=filter_metadata.get("filter_id", ""),
                    payload_str=filter_metadata.get("payload_str", ""),
                    added_time_str=filter_metadata.get("added_time_str", "")
                )
                clean_rows.append(row_57)
                if len(clean_rows) >= budget:
                    break

        return clean_rows

    def audit_and_repopulate_rows(
        self,
        candidate_rows: List[List[Any]],
        fetch_replacement_fn,
        target_budget: int,
        fleet_seen: Set[str],
        daily_seen: Set[str],
        filter_metadata: Dict[str, Any],
        max_loop_iterations: int = 20,
        historical_seen: Optional[Set[str]] = None
    ) -> List[List[Any]]:
        """
        Post-ingestion validation, deduplication, and self-healing repopulation:
        1. Checks all candidate rows for the 3 criteria (via batch_validate_domains).
        2. Discards leaked rows and duplicate rows (including 7-day historical).
        3. Fetches replacement domains using fetch_replacement_fn.
        4. Validates replacements against the 3 criteria and duplicates.
        5. Loops until target_budget of 100% clean, verified, non-duplicate rows is reached.
        """
        # Step 1: Batch validate initial candidates
        candidate_domains = [r[0].strip().lower() for r in candidate_rows if r and r[0]]
        val_map = batch_validate_domains(candidate_domains)

        clean_rows: List[List[Any]] = []
        clean_domains: Set[str] = set()

        for r in candidate_rows:
            if not r or not r[0]:
                continue
            dom = r[0].strip().lower()
            is_leaked, reason = val_map.get(dom, (False, ""))
            if is_leaked:
                logger.info(f"Post-ingestion audit purged leaked domain '{dom}' (Reason: {reason})")
                continue
            if dom in clean_domains or dom in fleet_seen or dom in daily_seen or (historical_seen and dom in historical_seen):
                logger.info(f"Post-ingestion audit purged duplicate domain '{dom}' (already in fleet or 7-day history)")
                continue
            clean_domains.add(dom)
            clean_rows.append(r)

        # Step 2: Repopulate if short of budget
        loop_count = 0
        while len(clean_rows) < target_budget and loop_count < max_loop_iterations:
            loop_count += 1
            needed = target_budget - len(clean_rows)
            rep_items = fetch_replacement_fn(needed, filter_metadata)
            if not rep_items:
                break

            potential_candidates = []
            for item in rep_items:
                dom = (item.get("domain") or "").strip().lower()
                if not dom or "." not in dom:
                    continue
                is_leaked, reason = is_domain_leaked(item)
                if is_leaked:
                    logger.info(f"Purging leaked replacement domain '{dom}' (Reason: {reason})")
                    continue
                if dom in clean_domains or dom in fleet_seen or dom in daily_seen or (historical_seen and dom in historical_seen):
                    logger.info(f"Purging duplicate replacement domain '{dom}'")
                    continue
                potential_candidates.append(item)

            if not potential_candidates:
                continue

            # Batch validate remaining candidates
            rep_doms = [(it.get("domain") or "").strip().lower() for it in potential_candidates]
            rep_val_map = batch_validate_domains(rep_doms)

            for item in potential_candidates:
                dom = (item.get("domain") or "").strip().lower()
                is_leaked, reason = rep_val_map.get(dom, (False, ""))
                if is_leaked:
                    logger.info(f"Purging leaked replacement domain '{dom}' after validation (Reason: {reason})")
                    continue
                if dom in clean_domains:
                    continue

                clean_domains.add(dom)
                row_57 = self.parse_company_to_57col(
                    company=item,
                    funnel_name=filter_metadata.get("funnel_name", ""),
                    funnel_id=filter_metadata.get("funnel_id", ""),
                    filter_group_name=filter_metadata.get("filter_group_name", ""),
                    filter_group_id=filter_metadata.get("filter_group_id", ""),
                    filter_name=filter_metadata.get("filter_name", ""),
                    filter_id=filter_metadata.get("filter_id", ""),
                    payload_str=filter_metadata.get("payload_str", ""),
                    added_time_str=filter_metadata.get("added_time_str", "")
                )
                clean_rows.append(row_57)
                if len(clean_rows) >= target_budget:
                    break

        return clean_rows

    def ingest_domains_for_sheet(self, sheet_cfg: Dict[str, Any], clear_first: bool = True, fleet_seen: Optional[Set[str]] = None) -> int:
        s_name = sheet_cfg["name"]
        s_id = sheet_cfg["sheet_id"]
        if fleet_seen is None:
            fleet_seen = set()
        logger.info(f"\n==========================================")
        logger.info(f"[{s_name}] Ingesting fresh domains (Sheet ID: {s_id}, fleet_seen: {len(fleet_seen)})...")
        logger.info(f"==========================================")

        sh = retry_call(lambda: self.gc.open_by_key(s_id))

        # 1. Read Payload Tab (from master 'Production Budget Allocation' for Main Fleet, or local tab fallback)
        from fwd_engine.ingestion.budget_allocator import load_payload_rows_for_sheet
        try:
            payload_rows, source_desc = retry_call(
                lambda: load_payload_rows_for_sheet(
                    self.gc, s_id, s_name, sheet_cfg.get("sheet_num"), raise_on_error=True
                )
            )
            logger.info(f"[{s_name}] Payloads loaded successfully from {source_desc} ({len(payload_rows)-2} definition rows)")
        except Exception as e:
            logger.error(f"[{s_name}] Failed to load payloads: {e}")
            return 0

        if len(payload_rows) < 3:
            logger.warning(f"[{s_name}] No payload definitions in '{source_desc}'.")
            return 0

        # Get Database Worksheet
        try:
            db_ws = sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
        except Exception:
            db_ws = sh.get_worksheet(0)

        # Resolve local sheet directory & sheet_num cleanly (never silently default Sheets 2..4 to 1!)
        from fwd_engine.core.paths import get_sheet_dir, get_sheet_num_from_dir, get_sheet_rel_dir, resolve_sheet_dir
        from fwd_engine.ingestion.fleet_deduplicator import TARGET_SHEETS as FLEET_TARGET_SHEETS
        folder = sheet_cfg.get("folder")
        resolved_num = sheet_cfg.get("sheet_num")
        for ts in FLEET_TARGET_SHEETS:
            if ts.get("id") == s_id or ts.get("sheet_id") == s_id:
                if not folder:
                    folder = ts.get("folder") or (get_sheet_rel_dir(ts["num"]) if ts.get("num") else None)
                if not resolved_num and ts.get("num"):
                    resolved_num = ts["num"]
                break
        if not folder and resolved_num:
            folder = get_sheet_rel_dir(int(resolved_num))
        sheet_dir = resolve_sheet_dir(folder) if folder else None

        use_csv_only = is_csv_only_mode(sheet_dir) if sheet_dir else False

        # Ensure sheet uses 49-col A..AW schema before clearing/writing
        if not use_csv_only and db_ws is not None:
            import asyncio
            from fwd_engine.core.schema_constants import ensure_operations_49col_schema
            try:
                asyncio.run(ensure_operations_49col_schema(db_ws))
            except Exception as mig_err:
                logger.warning(f"[{s_name}] 49-col schema check warning: {mig_err}")

        # Capture THIS sheet's currently running domains BEFORE clearing so next-day live ingest
        # never re-picks currently running domains!
        running_before_clear: Set[str] = set()
        if not use_csv_only and db_ws is not None:
            try:
                for _d in retry_call(lambda: db_ws.col_values(1), max_retries=2, delay=1)[2:]:
                    if _d and _d.strip():
                        running_before_clear.add(_d.strip().lower())
            except Exception as _rce:
                logger.debug(f"[{s_name}] Could not snapshot pre-clear running domains: {_rce}")
        if sheet_dir:
            from fwd_engine.core.local_cache import iter_cached_domains
            running_before_clear.update(iter_cached_domains(sheet_dir))
            _local_sheet_csv = os.path.join(sheet_dir, "local_sheet.csv")
            if os.path.exists(_local_sheet_csv):
                try:
                    with open(_local_sheet_csv, "r", encoding="utf-8", errors="ignore") as _rf:
                        for _r in csv.reader(_rf):
                            if _r and _r[0].strip() and "." in _r[0] and _r[0].strip().lower() != "domain":
                                running_before_clear.add(_r[0].strip().lower())
                except Exception:
                    pass

        # 2. DEFERRED CLEAR POLICY:
        # DO NOT clear Google Sheet A3:BJ here! Clearing happens ONLY right before uploading
        # `new_rows_57` (after preceding-sheet serial wait, cross-sheet/OR dedup, Tracxn fetch,
        # and validation all succeed with >0 clean rows), so sheets are NEVER wiped empty on error or wait!

        # 3. Process each payload row
        # Strictly enforce unique domain ingestion: load today's daily processed registry
        # and active domains in other fleet sheets before fetching to avoid double processing
        from fwd_engine.ingestion.fleet_deduplicator import (
            DailyProcessedRegistry,
            TARGET_SHEETS as FLEET_TARGET_SHEETS,
            clean_and_deduplicate_all_sheets,
            fetch_fleet_peer_historical_domains,
            load_or_sheet_domains,
        )
        from fwd_engine.ingestion.fleet_orchestrator import get_auth_headers, get_node_url, is_node_local
        import requests as _req

        registry = DailyProcessedRegistry()
        daily_seen = registry.get_daily_processed()
        historical_seen = set()  # 7-day historical exclusion removed per user directive
        logger.info(f"[{s_name}] Loaded {len(daily_seen)} domains from today's registry (7-day historical exclusion disabled).")

        cross_sheet_seen = set()
        main_sheets = [
            {"id": get_main_sheet_id(n), "name": f"Main Sheet {n} (FWD Engine {n})", "num": n}
            for n in (1, 2, 3, 4)
            if get_main_sheet_id(n)
        ]
        seen_sids = {s_id}
        all_other_sheets = []
        for s_cfg in list(FLEET_TARGET_SHEETS) + main_sheets:
            sid = s_cfg.get("id")
            if sid and sid not in seen_sids:
                seen_sids.add(sid)
                all_other_sheets.append(s_cfg)

        # Resolve sheet number for staggered cross-sheet dedup ordering (Sheet 1 -> 2 -> 3 -> 4)
        cur_sheet_num = resolved_num or sheet_cfg.get("sheet_num")
        if not cur_sheet_num and folder:
            cur_sheet_num = get_sheet_num_from_dir(folder)
        try:
            cur_sheet_num = int(cur_sheet_num or 1)
        except Exception:
            cur_sheet_num = 1

        if clear_first and cur_sheet_num > 1 and os.getenv("ENABLE_STAGGERED_INGESTION", "true").lower() in ("1", "true", "yes"):
            ist_now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
            today_ist_date = ist_now.date()
            today_iso = ist_now.strftime("%Y-%m-%d")
            sid_to_snum = {
                get_main_sheet_id(n): n
                for n in range(1, cur_sheet_num)
                if get_main_sheet_id(n) and get_main_sheet_id(n) != s_id
            }
            preceding_ids = list(sid_to_snum.keys())

            def _read_sheet_domain_count(target_sid: str) -> int:
                o_sh = retry_call(lambda: self.gc.open_by_key(target_sid), max_retries=3, delay=2)
                try:
                    o_ws = o_sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
                except Exception:
                    o_ws = o_sh.get_worksheet(0)
                col_a = retry_call(lambda: o_ws.col_values(1), max_retries=3, delay=2)
                return max(0, sum(1 for d in col_a[2:] if d and d.strip()))

            def _is_preceding_sheet_stale(target_sid: str) -> bool:
                p_num = sid_to_snum.get(target_sid)
                now_live = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
                in_rollover = (now_live.hour == 0 and now_live.minute < 59)
                if p_num:
                    if is_node_local(p_num):
                        # Same-host sibling: check local .ingested_{today}.done disk marker
                        sibling_marker = os.path.join(get_sheet_dir(p_num), "Logs", f".ingested_{today_iso}.done")
                        if not os.path.exists(sibling_marker):
                            return True
                    else:
                        # Cross-host peer: poll remote /discovery/status (NEVER local disk for a remote sheet!)
                        try:
                            st_resp = _req.get(
                                f"{get_node_url(p_num)}/discovery/status",
                                headers=get_auth_headers(),
                                timeout=30,
                            )
                            if st_resp.status_code == 200:
                                st_d = st_resp.json()
                                if str(st_d.get("current_task") or "").strip().lower() == "clear_and_fetch":
                                    return True
                                if str(st_d.get("ingested_date_ist") or "").strip() != today_iso:
                                    return True
                                if int(st_d.get("progress_total") or 0) <= 0:
                                    return True
                                return False
                            return True  # Fail-closed on non-200
                        except Exception:
                            return True  # Fail-closed on timeout/network error
                # Fallback GSheet stale-date check on Engine Pick Time (R3:R7)
                try:
                    o_sh = retry_call(lambda: self.gc.open_by_key(target_sid), max_retries=3, delay=2)
                    try:
                        o_ws = o_sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
                    except Exception:
                        o_ws = o_sh.get_worksheet(0)
                    r_vals = retry_call(lambda: o_ws.get("R3:R7"), max_retries=3, delay=2) or []
                    for row_r in r_vals:
                        raw_ts = str(row_r[0]).strip() if row_r and row_r[0] else ""
                        if not raw_ts:
                            continue
                        date_part = raw_ts.split()[0].strip()
                        for fmt in ("%d/%b/%Y", "%Y-%m-%d", "%d-%m-%Y"):
                            try:
                                parsed_d = datetime.datetime.strptime(date_part, fmt).date()
                                if parsed_d < today_ist_date:
                                    return True
                                break
                            except ValueError:
                                continue
                except Exception:
                    return True if in_rollover else False
                return False

            # Strict Hard-Abort Serial Wait: if preceding sheet(s) fail to populate, abort with 0 rows!
            preceding_ready = wait_for_preceding_sheets_populated(
                sheet_num=cur_sheet_num,
                preceding_sheet_ids=preceding_ids,
                read_row_count_fn=_read_sheet_domain_count,
                is_stale_fn=_is_preceding_sheet_stale,
                poll_interval_sec=float(os.getenv("INGESTION_STAGGER_POLL_SEC", "35")),
                max_wait_sec=float(os.getenv("INGESTION_STAGGER_MAX_WAIT_SEC", str(2700 * (cur_sheet_num - 1)))),
            )
            if not preceding_ready:
                logger.error(
                    f"🚨 [{s_name}] [Strict Hard Abort] Preceding sheet(s) failed to populate within deadline! "
                    "Aborting ingestion with 0 rows (Daily Guardian will auto-retry once preceding sheet recovers)."
                )
                return 0
            # Reload daily_seen AFTER waiting so same-desktop sibling's freshly ingested domains are included!
            daily_seen = registry.get_daily_processed()

        for other_s in all_other_sheets:
            try:
                other_sh = retry_call(lambda sid=other_s["id"]: self.gc.open_by_key(sid), max_retries=4, delay=2)
                try:
                    other_ws = other_sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
                except Exception:
                    other_ws = other_sh.get_worksheet(0)
                col_a = retry_call(lambda: other_ws.col_values(1), max_retries=4, delay=2)
                for d in col_a[2:]:
                    if d and d.strip():
                        cross_sheet_seen.add(d.strip().lower())
            except Exception as ex:
                logger.error(f"🚨 [{s_name}] [Fail-Closed] Could not load domains from {other_s['name']} for dedup: {ex}. Aborting.")
                return 0
        # Also include peer desktop 1-day historical domains & local sibling local_sheet.csv (covers CSV-only peers)
        try:
            cross_sheet_seen.update(fetch_fleet_peer_historical_domains(days=1))
        except Exception:
            pass
        for sib_n in (1, 2, 3, 4):
            if sib_n != cur_sheet_num and is_node_local(sib_n):
                sib_csv = os.path.join(get_sheet_dir(sib_n), "local_sheet.csv")
                if os.path.exists(sib_csv):
                    try:
                        with open(sib_csv, "r", encoding="utf-8", errors="ignore") as _sf:
                            for _r in csv.reader(_sf):
                                if _r and _r[0].strip() and "." in _r[0] and _r[0].strip().lower() != "domain":
                                    cross_sheet_seen.add(_r[0].strip().lower())
                    except Exception:
                        pass
        cross_sheet_seen.update(running_before_clear)
        logger.info(f"[{s_name}] Loaded {len(cross_sheet_seen)} active/pre-clear domains from fleet sheets to exclude.")

        try:
            or_sheet_seen = load_or_sheet_domains(gc=self.gc, raise_on_error=True)
            if or_sheet_seen:
                cross_sheet_seen.update(or_sheet_seen)
                logger.info(f"[{s_name}] Loaded {len(or_sheet_seen)} domains from OR Engine sheet to exclude.")
        except Exception as oe:
            logger.error(f"🚨 [{s_name}] [Fail-Closed] Could not load OR Engine sheet domains: {oe}. Aborting.")
            return 0

        from fwd_engine.ingestion.budget_allocator import (
            compute_clear_all_sheet_quota,
            compute_shortfall_backfill_allocations,
        )

        new_rows_57 = []
        clear_all_added = 0
        domain_seen = set(daily_seen) | set(historical_seen) | cross_sheet_seen | fleet_seen
        added_time_str = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
        surplus_candidates: List[Dict[str, Any]] = []

        total_sheet_budget = 0
        for idx_b in range(2, len(payload_rows)):
            pr_b = payload_rows[idx_b]
            if pr_b and pr_b[0] and len(pr_b) > 5:
                bs = pr_b[5].replace(",", "").strip()
                if bs.isdigit():
                    total_sheet_budget += int(bs)

        # Row 0 & 1 are headers, payload data starts at row index 2 (Row 3/4)
        for idx in range(2, len(payload_rows)):
            p_row = payload_rows[idx]
            if not p_row or not p_row[0]:
                continue

            filter_group_name = p_row[0]
            filter_name = p_row[1] if len(p_row) > 1 else ""
            filter_id = p_row[2] if len(p_row) > 2 else ""
            raw_payload = p_row[10] if len(p_row) > 10 and p_row[10] else (p_row[3] if len(p_row) > 3 else "")
            filter_group_id = p_row[4] if len(p_row) > 4 else ""

            custom_payload_template = None
            if raw_payload and raw_payload.strip():
                try:
                    parsed_p = json.loads(raw_payload.strip())
                    if isinstance(parsed_p, dict):
                        custom_payload_template = parsed_p
                        logger.info(f"[{s_name}] Using dynamic sheet payload from tab for '{filter_name}' ({len(raw_payload)} chars)")
                except Exception as pe:
                    logger.warning(f"[{s_name}] Could not parse JSON payload from sheet for '{filter_name}': {pe}")

            funnel_selection = p_row[7] if len(p_row) > 7 else "All"
            active_funnels = []
            if "All" in funnel_selection or not funnel_selection:
                active_funnels = FUNNELS
            else:
                active_funnels = [f for f in FUNNELS if f["name"] == funnel_selection or f["id"] == funnel_selection]
                if not active_funnels:
                    active_funnels = FUNNELS

            budget_str = p_row[5].replace(",", "").strip() if len(p_row) > 5 else ""
            is_clear_all = (budget_str == "")
            if budget_str:
                try:
                    budget = int(budget_str)
                except ValueError:
                    budget = 0

                if budget <= 0:
                    logger.info(f"[{s_name}] Skipping payload '{filter_name}' (explicit budget 0)")
                    continue

                effective_b = get_effective_budget(
                    budget,
                    filter_group_name=filter_group_name,
                    filter_name=filter_name,
                    payload_str=raw_payload,
                )
                if effective_b != budget:
                    cat = classify_filter_category(filter_group_name, filter_name, raw_payload)
                    logger.info(f"[{s_name}] 🏖️ Weekend 10k fleet policy applied: {budget} -> {effective_b} for '{filter_name}' (category: {cat})")
                budget = effective_b
            else:
                if cur_sheet_num >= 4:
                    budget = float("inf")
                    logger.info(f"[{s_name}] Clear-All Sheet 4 sweep: clearing ALL remaining domains for '{filter_name}'.")
                else:
                    probe_cov = -1
                    try:
                        pf = DynamicDomainFetcher(key_manager=self.key_manager)
                        try:
                            if custom_payload_template:
                                probe_cov = pf.probe_total_coverage(custom_payload_template)
                            else:
                                probe_cov = sum(
                                    max(0, pf.probe_total_coverage({
                                        "filter": {"funnelId": [fn["id"]], "funnelFilterId": [filter_id]},
                                        "datatype": "companies",
                                        "dataset": "funnelassignment",
                                    }))
                                    for fn in active_funnels
                                )
                        finally:
                            pf.close()
                    except Exception:
                        probe_cov = -1
                    budget = compute_clear_all_sheet_quota(
                        sheet_num=cur_sheet_num,
                        total_coverage=probe_cov,
                        already_claimed_for_payload=0,
                        total_sheets=4,
                        fallback_slice=max(250, (total_sheet_budget or 7500) // 4),
                    )
                    logger.info(
                        f"[{s_name}] Clear-All 1/4 slice for '{filter_name}' (coverage={probe_cov}) -> quota={budget}."
                    )
                if budget <= 0:
                    continue

            logger.info(f"[{s_name}] Processing payload '{filter_name}' (Filter ID: {filter_id}, Budget: {budget})")

            cf_coverage = 0
            backlog_coverage = 0
            domain_added_count = 0

            for funnel in active_funnels:
                f_name = funnel["name"]
                f_id = funnel["id"]

                if custom_payload_template:
                    query_payload = json.loads(json.dumps(custom_payload_template))
                    payload_str = raw_payload.strip()
                else:
                    query_payload = {
                        "sort": [{"sortField": "funnelStatusUpdatedDate", "order": "ASC"}],
                        "filter": {
                            "funnelId": [f_id],
                            "funnelFilterId": [filter_id]
                        },
                        "from": 0,
                        "size": 100,
                        "datatype": "companies",
                        "dataset": "funnelassignment"
                    }
                    payload_str = json.dumps(query_payload)

                # If assigned budget is already satisfied from previous funnels,
                # do a lightweight coverage query (size=1) solely to update metadata
                if domain_added_count >= budget:
                    cov_res = self.fetch_tracxn_domains(query_payload, max_results=1)
                    cov = cov_res.get("total_coverage", 0)
                    if f_id == get_central_funnel_id():
                        cf_coverage = cov
                    else:
                        backlog_coverage = cov
                    continue

                needed_for_funnel = budget - domain_added_count
                fetcher = DynamicDomainFetcher(
                    key_manager=self.key_manager,
                    stagnation_item_threshold=2500,
                    max_window_coverage=85000,
                )

                def accept_item_fn(item: Dict[str, Any]) -> bool:
                    nonlocal domain_added_count, clear_all_added
                    dom = (item.get("domain") or "").strip().lower()
                    if not dom or "." not in dom:
                        return False

                    # Step 2: Check 3 criteria in-flight
                    is_leaked, reason = is_domain_leaked(item)
                    if is_leaked:
                        logger.info(f"[{s_name}] Purging leaked domain '{dom}' in-flight (Reason: {reason})")
                        return False

                    # Step 3: Check duplicates (fleet, daily, intra-batch)
                    if dom in domain_seen:
                        return False

                    domain_seen.add(dom)
                    row_57 = self.parse_company_to_57col(
                        company=item,
                        funnel_name=f_name,
                        funnel_id=f_id,
                        filter_group_name=filter_group_name,
                        filter_group_id=filter_group_id,
                        filter_name=filter_name,
                        filter_id=filter_id,
                        payload_str=payload_str,
                        added_time_str=added_time_str
                    )
                    new_rows_57.append(row_57)
                    domain_added_count += 1
                    if is_clear_all:
                        clear_all_added += 1
                    return True

                try:
                    fetch_res = fetcher.fetch_for_budget(
                        base_payload=query_payload,
                        budget=needed_for_funnel,
                        accept_item_fn=accept_item_fn,
                        source_label=s_name,
                        filter_name=filter_name,
                    )
                finally:
                    fetcher.close()

                funnel_coverage = fetch_res.total_coverage
                if f_id == get_central_funnel_id():
                    cf_coverage = funnel_coverage
                else:
                    backlog_coverage = funnel_coverage

                if custom_payload_template and "funnelId" not in custom_payload_template.get("filter", {}):
                    break

            if not is_clear_all and domain_added_count >= budget:
                surplus_candidates.append({
                    "key": f"{idx}:{filter_id or filter_name}",
                    "weight": max(1, int(budget)),
                    "filter_group_name": filter_group_name,
                    "filter_group_id": filter_group_id,
                    "filter_name": filter_name,
                    "filter_id": filter_id,
                    "raw_payload": raw_payload,
                    "custom_payload_template": custom_payload_template,
                    "active_funnels": active_funnels,
                })

            # Update coverage in payload tab if local payload worksheet exists
            payload_ws = locals().get("payload_ws")
            if payload_ws:
                payload_row_num = idx + 1
                update_range = f"O{payload_row_num}:Q{payload_row_num}"
                try:
                    retry_call(lambda: payload_ws.update(
                        range_name=update_range,
                        values=[[cf_coverage, backlog_coverage, domain_added_count]]
                    ), max_retries=2, delay=1)
                except Exception as e:
                    logger.warning(f"[{s_name}] Could not update payload coverage cells: {e}")

        # Pass 2: Automatic Shortfall Backfill if budgeted payloads under-delivered
        budgeted_added = len(new_rows_57) - clear_all_added
        deficit = max(0, total_sheet_budget - budgeted_added)
        backfill_round = 0
        while deficit > 0 and surplus_candidates and backfill_round < 3:
            backfill_round += 1
            allocs = compute_shortfall_backfill_allocations(
                deficit, [(c["key"], c["weight"]) for c in surplus_candidates]
            )
            if not allocs:
                break
            logger.info(
                f"🔄 [{s_name}] Live Ingestion Shortfall Backfill Round {backfill_round}: "
                f"deficit={deficit} across {len(allocs)} surplus payload(s)..."
            )
            round_added = 0
            next_surplus: List[Dict[str, Any]] = []
            for cand in surplus_candidates:
                extra_need = allocs.get(cand["key"], 0)
                if extra_need <= 0:
                    next_surplus.append(cand)
                    continue
                rem_need = max(0, total_sheet_budget - (len(new_rows_57) - clear_all_added))
                if rem_need <= 0:
                    break
                ask = min(extra_need, rem_need)
                got_cand = 0
                for funnel in cand["active_funnels"]:
                    if got_cand >= ask:
                        break
                    f_name = funnel["name"]
                    f_id = funnel["id"]
                    if cand["custom_payload_template"]:
                        qp = json.loads(json.dumps(cand["custom_payload_template"]))
                        p_str = cand["raw_payload"].strip()
                    else:
                        qp = {
                            "sort": [{"sortField": "funnelStatusUpdatedDate", "order": "ASC"}],
                            "filter": {"funnelId": [f_id], "funnelFilterId": [cand["filter_id"]]},
                            "from": 0,
                            "size": 100,
                            "datatype": "companies",
                            "dataset": "funnelassignment",
                        }
                        p_str = json.dumps(qp)
                    bf_fetcher = DynamicDomainFetcher(
                        key_manager=self.key_manager,
                        stagnation_item_threshold=2500,
                        max_window_coverage=85000,
                    )

                    def _accept_bf(item: Dict[str, Any]) -> bool:
                        nonlocal got_cand
                        if got_cand >= ask or (len(new_rows_57) - clear_all_added) >= total_sheet_budget:
                            return False
                        dom = (item.get("domain") or "").strip().lower()
                        if not dom or "." not in dom or dom in domain_seen:
                            return False
                        is_l, _ = is_domain_leaked(item)
                        if is_l:
                            return False
                        domain_seen.add(dom)
                        new_rows_57.append(self.parse_company_to_57col(
                            company=item,
                            funnel_name=f_name,
                            funnel_id=f_id,
                            filter_group_name=cand["filter_group_name"],
                            filter_group_id=cand["filter_group_id"],
                            filter_name=cand["filter_name"],
                            filter_id=cand["filter_id"],
                            payload_str=p_str,
                            added_time_str=added_time_str,
                        ))
                        got_cand += 1
                        return True

                    try:
                        bf_fetcher.fetch_for_budget(
                            base_payload=qp,
                            budget=ask - got_cand,
                            accept_item_fn=_accept_bf,
                            source_label=s_name,
                            filter_name=cand["filter_name"],
                        )
                    finally:
                        bf_fetcher.close()
                    if cand["custom_payload_template"] and "funnelId" not in cand["custom_payload_template"].get("filter", {}):
                        break
                round_added += got_cand
                if got_cand >= ask:
                    next_surplus.append(cand)
            surplus_candidates = next_surplus
            if round_added <= 0:
                break
            budgeted_added = len(new_rows_57) - clear_all_added
            deficit = max(0, total_sheet_budget - budgeted_added)

        # 4. Post-Ingestion Audit & Criteria Verification across candidate rows
        if new_rows_57:
            logger.info(f"[{s_name}] Running post-ingestion verification across {len(new_rows_57)} candidate domains...")
            candidate_domains = [r[0].strip().lower() for r in new_rows_57 if r and r[0]]
            val_map = batch_validate_domains(candidate_domains)

            verified_rows = []
            leaked_purged = 0
            dups_purged = 0
            sheet_clean_doms = set()

            for r in new_rows_57:
                dom = r[0].strip().lower()
                is_leaked, reason = val_map.get(dom, (False, ""))
                if is_leaked:
                    logger.warning(f"[{s_name}] Post-ingestion audit purged leaked domain '{dom}' (Reason: {reason})")
                    leaked_purged += 1
                    continue
                if dom in sheet_clean_doms or dom in fleet_seen or dom in daily_seen or dom in cross_sheet_seen or (historical_seen and dom in historical_seen):
                    logger.warning(f"[{s_name}] Post-ingestion audit purged duplicate domain '{dom}'")
                    dups_purged += 1
                    continue
                sheet_clean_doms.add(dom)
                verified_rows.append(r)

            logger.info(f"[{s_name}] Post-ingestion audit complete: {len(verified_rows)} verified clean, {leaked_purged} leaked purged, {dups_purged} duplicates purged.")
            new_rows_57 = verified_rows
            fleet_seen.update(sheet_clean_doms)

        # 5. DEFERRED CLEAR + Write new domains ONLY now that len(new_rows_57) > 0 is confirmed!
        if new_rows_57:
            total_new = len(new_rows_57)
            logger.info(f"[{s_name}] Total unique domains collected: {total_new}. Executing deferred clear + upload...")

            if not use_csv_only:
                try:
                    # Archive existing non-empty sheet rows before any non-midnight clear (MIS preservation!)
                    if clear_first and sheet_dir:
                        ist_now_c = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
                        if ist_now_c.hour > 0 or ist_now_c.minute >= 30:
                            try:
                                prev_vals = retry_call(lambda: db_ws.get_all_values(), max_retries=2, delay=1)
                                if len(prev_vals) > 2:
                                    logs_d_b = os.path.join(sheet_dir, "Logs")
                                    os.makedirs(logs_d_b, exist_ok=True)
                                    bk_path = os.path.join(
                                        logs_d_b,
                                        f"midday_preclear_{ist_now_c.strftime('%Y-%m-%d_%H%M%S')}.csv",
                                    )
                                    with open(bk_path, "w", encoding="utf-8", newline="") as bf:
                                        csv.writer(bf).writerows(prev_vals[2:])
                                    logger.info(f"[{s_name}] 🛡️ Archived {len(prev_vals)-2} pre-clear rows -> {bk_path}")
                            except Exception as bk_e:
                                logger.warning(f"[{s_name}] Mid-day pre-clear backup skipped: {bk_e}")

                    if clear_first:
                        last_row = db_ws.row_count
                        if last_row > 2:
                            logger.info(f"[{s_name}] Deferred clear: clearing Row 3..{last_row}...")
                            retry_call(lambda: db_ws.batch_clear([f"A3:BJ{last_row}"]), max_retries=6, delay=2)

                    from fwd_engine.core.schema_constants import TOTAL_SCHEMA_COLUMNS
                    target_needed_rows = total_new + 10
                    if db_ws.row_count < target_needed_rows:
                        retry_call(lambda: db_ws.resize(rows=target_needed_rows, cols=TOTAL_SCHEMA_COLUMNS), max_retries=6, delay=2)

                    CHUNK_SIZE = 500
                    for start_idx in range(0, total_new, CHUNK_SIZE):
                        chunk = new_rows_57[start_idx : start_idx + CHUNK_SIZE]
                        write_start_row = 3 + start_idx
                        write_end_row = write_start_row + len(chunk) - 1
                        target_range = f"A{write_start_row}:BJ{write_end_row}"
                        logger.info(f"[{s_name}] Writing chunk {target_range} ({len(chunk)} rows)...")
                        retry_call(lambda rn=target_range, ch=chunk: db_ws.update(range_name=rn, values=ch), max_retries=8, delay=2)
                        time.sleep(1.5)

                    logger.info(f"[{s_name}] ✅ Ingestion complete! Added {total_new} domains to {db_ws.title}.")
                except Exception as we:
                    from fwd_engine.reporting.gsheet_circuit_breaker import is_doc_too_large_error
                    if is_doc_too_large_error(we):
                        logger.critical(f"[{s_name}] 🚨 Sheet doc-too-large ({we})! Switching to CSV-only mode.")
                        use_csv_only = True
                        if sheet_dir:
                            set_csv_only_mode(sheet_dir, True)
                    else:
                        logger.error(f"[{s_name}] ❌ Transient Google Sheet error during upload ({we}); aborting for retry.")
                        return 0

            # Always atomically persist local_sheet.csv in BOTH normal & CSV-only modes!
            if sheet_dir:
                import tempfile as _tempfile
                local_sheet_csv = os.path.join(sheet_dir, "local_sheet.csv")
                fd, tmp_csv = _tempfile.mkstemp(dir=sheet_dir, prefix=".local_sheet_tmp_")
                try:
                    with os.fdopen(fd, "w", encoding="utf-8", newline="") as f_out:
                        writer = csv.writer(f_out)
                        writer.writerows(new_rows_57)
                    os.replace(tmp_csv, local_sheet_csv)
                except Exception:
                    if os.path.exists(tmp_csv):
                        try:
                            os.remove(tmp_csv)
                        except OSError:
                            pass
                    if use_csv_only:
                        raise

                # Write .ingested_{today_ist}.done marker in BOTH normal & CSV-only modes!
                try:
                    _ist_done = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
                    _logs_d = os.path.join(sheet_dir, "Logs")
                    os.makedirs(_logs_d, exist_ok=True)
                    _marker_p = os.path.join(_logs_d, f".ingested_{_ist_done.strftime('%Y-%m-%d')}.done")
                    with open(_marker_p, "w", encoding="utf-8") as _mf:
                        _mf.write(f"count={total_new},csv_only={use_csv_only},at={_ist_done.strftime('%Y-%m-%d %H:%M:%S IST')}\n")
                except Exception:
                    pass

            # Record daily processed domains ONLY AFTER sheet/CSV write succeeded!
            new_clean_doms = [r[0].strip().lower() for r in new_rows_57 if r and r[0]]
            if new_clean_doms:
                try:
                    registry.record_daily_processed(new_clean_doms)
                    logger.info(f"[{s_name}] 📝 Recorded {len(new_clean_doms)} unique domains into daily processed registry.")
                except Exception as rpe:
                    logger.warning(f"[{s_name}] Could not record ingested domains into daily registry: {rpe}")

            return total_new
        else:
            logger.info(f"[{s_name}] No new domains returned for active payloads.")
            return 0

    def start_discovery_engine_all_sheets(self, clear_first: bool = True, start_tc_jobs: bool = False) -> Dict[str, int]:
        """
        Executes sequential clearing of rows 3+ and fresh Tracxn domain ingestion across all 4 target sheets:
        1. Ingests domains for Sheet 1.
        2. Evaluates the 3 criteria (sameAs, status == PUBLISHED, feeds tagged) -> removes invalid.
        3. Evaluates duplicates -> removes duplicates.
        4. Repopulates until required number of domains matching all criteria are found.
        5. Passes verified clean domains into fleet_seen for Sheet 2.
        6. Optionally triggers background Tech Crawler Job ID creation.
        7. Repeats for Sheet 2 -> Sheet 3 -> Sheet 4.
        """
        summary = {}
        fleet_seen: Set[str] = set()

        for s_cfg in TARGET_SHEETS:
            s_name = s_cfg["name"]
            logger.info(f"\n==========================================")
            logger.info(f"[{s_name}] Ingesting fresh domains with sequential fleet handoff ({len(fleet_seen)} domains in fleet_seen)...")
            logger.info(f"==========================================")
            count = self.ingest_domains_for_sheet(s_cfg, clear_first=clear_first, fleet_seen=fleet_seen)
            summary[s_name] = count

            if start_tc_jobs:
                logger.info(f"[{s_name}] Initiating background Tech Crawler Job ID creation...")
                try:
                    from fwd_engine.ingestion.fleet_orchestrator import dispatch_job_generation_task
                    from fwd_engine.ingestion.advance_precrawl import spawn_advance_precrawl_subprocess
                    sheet_num = s_cfg.get("sheet_num", 1)
                    try:
                        loop = asyncio.get_running_loop()
                        loop.create_task(dispatch_job_generation_task(sheet_num))
                    except RuntimeError:
                        # Never use asyncio.run(dispatch_job_generation_task) which cancels detached task on loop exit
                        from fwd_engine.core.paths import get_sheet_rel_dir
                        spawn_advance_precrawl_subprocess(get_sheet_rel_dir(sheet_num), sheet_num=sheet_num)
                except Exception as te:
                    logger.warning(f"[{s_name}] Could not trigger background TC job generation: {te}")

        logger.info("\n==========================================")
        logger.info("🎉 All 4 Sheets Ingestion Summary:")
        for name, cnt in summary.items():
            logger.info(f"  - {name}: {cnt} domains")
        logger.info("==========================================")
        return summary

if __name__ == "__main__":
    ingestor = TracxnDomainIngestor()
    ingestor.start_discovery_engine_all_sheets(clear_first=True)


def wait_for_preceding_sheets_populated(
    sheet_num: int,
    preceding_sheet_ids: List[str],
    read_row_count_fn,
    poll_interval_sec: float = 15.0,
    max_wait_sec: float = 480.0,
    is_stale_fn=None,
) -> bool:
    """
    Waits until all preceding fleet sheets (Sheet 1..sheet_num-1) have non-empty,
    non-stale domain rows populated and stabilized across at least two consecutive polls
    before this sheet reads `cross_sheet_seen`.
    Prevents both the midnight concurrent clear-then-read race and unblocking on stale
    yesterday rows while a preceding sheet is still finishing its midnight snapshot.
    """
    if sheet_num <= 1 or not preceding_sheet_ids:
        return True

    deadline = time.monotonic() + max(0.0, float(max_wait_sec))
    pending = list(preceding_sheet_ids)
    last_counts: Dict[str, int] = {}
    while pending:
        still_waiting = []
        for sid in pending:
            try:
                cnt = int(read_row_count_fn(sid) or 0)
            except Exception as exc:
                logger.warning(f"[Sheet {sheet_num}] Could not check preceding sheet {sid} row count: {exc}")
                cnt = 0
            stale = False
            if is_stale_fn is not None and cnt > 0:
                try:
                    stale = bool(is_stale_fn(sid))
                except Exception as st_exc:
                    # Fail-closed: treat stale check exception as stale (keep waiting) rather than unblocking early!
                    logger.warning(f"[Sheet {sheet_num}] Stale check error for {sid} (failing closed): {st_exc}")
                    stale = True
            if stale:
                last_counts.pop(sid, None)
                still_waiting.append(sid)
                continue
            prev_cnt = last_counts.get(sid, -1)
            last_counts[sid] = cnt
            # Strictly require a non-zero, non-stale count confirmed identically across >= 2 consecutive polls
            # (prev_cnt < 0 ALWAYS waits for at least one confirmation poll so chunk #1 never unblocks early).
            if cnt <= 0 or prev_cnt < 0 or cnt != prev_cnt:
                still_waiting.append(sid)
        if not still_waiting:
            logger.info(
                f"✅ [Staggered Ingestion] Sheet {sheet_num}: all {len(preceding_sheet_ids)} "
                f"preceding sheet(s) populated & stable; proceeding to cross-sheet dedup fetch."
            )
            return True
        if time.monotonic() >= deadline:
            logger.warning(
                f"⚠️ [Staggered Ingestion] Sheet {sheet_num}: timed out after {max_wait_sec:.0f}s "
                f"waiting for {len(still_waiting)} preceding sheet(s); proceeding anyway."
            )
            return False
        pending = still_waiting
        logger.info(
            f"⏳ [Staggered Ingestion] Sheet {sheet_num} waiting {poll_interval_sec:.0f}s for "
            f"{len(pending)} preceding sheet(s) to finish populating..."
        )
        time.sleep(max(0.01, float(poll_interval_sec)))
    return True
