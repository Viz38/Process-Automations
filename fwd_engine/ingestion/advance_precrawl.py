import os
import sys
import json
import csv
import time
import asyncio
import logging
import datetime
from typing import List, Dict, Any, Optional, Set, Tuple
import aiohttp
import requests
import gspread
from google.oauth2.service_account import Credentials
import subprocess
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

load_dotenv(os.path.join(BASE_DIR, ".env"))

from fwd_engine.core.key_manager import TracxnKeyManager
from fwd_engine.scraping.tech_crawler import TechCrawlerClient
from fwd_engine.core.storage_cleaner import clean_old_storage
from fwd_engine.reporting.gsheet_circuit_breaker import is_csv_only_mode, set_csv_only_mode, is_doc_too_large_error
from fwd_engine.ingestion.domain_filter_validator import is_domain_leaked, batch_validate_domains
from fwd_engine.reporting.daily_lifecycle import get_effective_budget, classify_filter_category
from fwd_engine.core.local_cache import get_now_ist, is_5am_ist_cutoff, is_pid_alive, LocalSheetCache
from fwd_engine.reporting.dashboard_metrics import load_cache_map
from fwd_engine.ingestion.dynamic_domain_fetcher import DynamicDomainFetcher
from fwd_engine.core.schema_constants import (
    COL_CRAWLING_STATUS,
    COL_DOMAIN_PROFILE_ID,
    COL_ERROR_REASON,
    COL_FILTER_GROUP_NAME,
    COL_FILTER_NAME,
    COL_SCRAPING_PICK_TIME,
    COL_SCRAPING_STATUS,
    COL_SCRAPING_TYPE,
    COL_TC_FINAL_URL,
    COL_TC_JOB_GEN_TIME,
    COL_TC_JOB_ID,
    COL_TC_STATUS,
    COL_TC_URL,
    TOTAL_SCHEMA_COLUMNS,
    auto_upgrade_csv_to_62col,
    build_op_company_row,
    convert_legacy_row_to_62col,
    sanitize_precrawl_row_to_op,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("AdvancePreCrawl")

SCOPES = ["https://www.googleapis.com/auth/spreadsheets", "https://www.googleapis.com/auth/drive"]

from fwd_engine.core.paths import get_sheet_dir, get_sheet_num_from_dir, get_sheet_rel_dir, resolve_runtime_root, resolve_sheet_dir
from fwd_engine.core.sheet_registry import get_main_sheet_id, get_sheet_str

TARGET_SHEETS = [
    {"num": 1, "id": get_main_sheet_id(1), "name": "Sheet 1 (FWD-1)", "folder": get_sheet_rel_dir(1)},
    {"num": 2, "id": get_main_sheet_id(2), "name": "Sheet 2 (FWD-2)", "folder": get_sheet_rel_dir(2)},
    {"num": 3, "id": get_main_sheet_id(3), "name": "Sheet 3 (FWD-3)", "folder": get_sheet_rel_dir(3)},
    {"num": 4, "id": get_main_sheet_id(4), "name": "Sheet 4 (FWD-4)", "folder": get_sheet_rel_dir(4)},
]

from fwd_engine.core.llm_config import get_backlog_funnel_id, get_central_funnel_id

FUNNELS = [
    {"name": "CENTRAL FUNNEL", "id": get_central_funnel_id()},
    {"name": "Central Funnel (Backlog)", "id": get_backlog_funnel_id()}
]

TRACXN_API_URL = "https://platform.tracxn.com/api/2.2/domains"

def get_gspread_client():
    creds_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    if not creds_json:
        creds_json = os.getenv("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON")
    creds_dict = json.loads(creds_json)
    creds = Credentials.from_service_account_info(creds_dict, scopes=SCOPES)
    return gspread.authorize(creds)

def retry_call(fn, max_retries=10, delay=5):
    for attempt in range(1, max_retries + 1):
        try:
            return fn()
        except Exception as e:
            err_str = str(e)
            if attempt == max_retries:
                raise
            sleep_time = delay
            if "Quota exceeded" in err_str or "429" in err_str:
                sleep_time = max(delay, 25)
                logger.warning(f"Rate limit / 429 hit (attempt {attempt}/{max_retries}). Sleeping {sleep_time}s...")
            else:
                logger.warning(f"API call failed (attempt {attempt}/{max_retries}): {e}. Retrying in {sleep_time}s...")
            time.sleep(sleep_time)
            delay = min(delay * 2, 60)

def parse_company_to_62col(
    company: Dict[str, Any],
    filter_group_name: str,
    filter_group_id: str,
    filter_name: str,
    filter_id: str,
    payload_str: str,
    funnel_name: str,
    funnel_id: str,
    added_time_str: str,
) -> List[str]:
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

def initialize_fleet_exclusion_pool(gc=None, for_sheet_num: Optional[int] = None) -> Set[str]:
    from fwd_engine.ingestion.fleet_deduplicator import (
        DailyProcessedRegistry,
        TARGET_SHEETS as FLEET_TARGET_SHEETS,
        fetch_fleet_peer_historical_domains,
        load_or_sheet_domains,
    )
    from fwd_engine.ingestion.fleet_orchestrator import get_node_url

    pool = set()
    try:
        registry = DailyProcessedRegistry()
        today_doms = registry.get_daily_processed()
        pool.update(today_doms)
        tomorrow_str = (get_now_ist() + datetime.timedelta(days=1)).strftime("%Y-%m-%d")
        tomorrow_doms = (
            registry.get_daily_processed(date_str=tomorrow_str, allow_bootstrap=False)
            if for_sheet_num is None
            else set()
        )
        pool.update(tomorrow_doms)
        logger.info(
            f"Loaded {len(today_doms)} today + {len(tomorrow_doms)} tomorrow ({tomorrow_str}) "
            "domains from daily registry to exclude (7-day historical exclusion disabled)"
        )
    except Exception as re:
        logger.warning(f"Could not load daily registry (today/tomorrow): {re}")

    if gc is None:
        try:
            gc = get_gspread_client()
        except Exception as ge:
            logger.warning(f"Could not get gspread client for fleet exclusion (continuing with disk+peer pools): {ge}")
            gc = None

    if gc is not None:
        try:
            or_domains = load_or_sheet_domains(gc=gc)
            if or_domains:
                pool.update(or_domains)
                logger.info(f"Loaded {len(or_domains)} domains from OR Engine sheet to exclude from advance pre-crawl")
        except Exception as oe:
            logger.warning(f"Could not load OR Engine sheet domains for exclusion: {oe}")

        for s_target in FLEET_TARGET_SHEETS:
            try:
                target_sh = retry_call(lambda sid=s_target["id"]: gc.open_by_key(sid), max_retries=4, delay=2)
                try:
                    target_db_ws = retry_call(lambda: target_sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME")), max_retries=2, delay=1)
                except Exception:
                    target_db_ws = retry_call(lambda: target_sh.get_worksheet(0), max_retries=2, delay=1)
                col_a_vals = retry_call(lambda: target_db_ws.col_values(1), max_retries=4, delay=2)
                for d in col_a_vals[2:]:
                    d_clean = d.strip().lower()
                    if d_clean:
                        pool.add(d_clean)
            except Exception as ee:
                logger.warning(f"Could not load active domains from {s_target['name']} for exclusion: {ee}")

    # Also include currently running local_sheet.csv & SQLite/CSV discovery cache on this host
    # (skip for_sheet_num's own next_day_pre_crawl.csv during self-heal so it doesn't self-exclude!)
    from fwd_engine.core.local_cache import iter_cached_domains
    for s_target in TARGET_SHEETS:
        s_dir = resolve_sheet_dir(s_target["folder"], root_dir=resolve_runtime_root(BASE_DIR))
        s_num_t = int(s_target.get("num") or 0)
        pool.update(iter_cached_domains(s_dir))
        csv_list = [os.path.join(s_dir, "local_sheet.csv")]
        if for_sheet_num is None or s_num_t != int(for_sheet_num):
            csv_list.append(os.path.join(s_dir, "next_day_pre_crawl.csv"))
        for running_csv in csv_list:
            if os.path.exists(running_csv):
                try:
                    with open(running_csv, "r", encoding="utf-8", errors="ignore") as f_run:
                        for row in csv.reader(f_run):
                            if row and row[0].strip():
                                d_low = row[0].strip().lower()
                                if "." in d_low and d_low != "domain":
                                    pool.add(d_low)
                except Exception as pe:
                    logger.warning(f"Could not read running CSV {running_csv}: {pe}")

    auth_header = build_fleet_relay_headers()
    for s_num in (1, 2, 3, 4):
        if for_sheet_num is not None and int(for_sheet_num) == s_num:
            continue
        ep = f"{get_node_url(s_num)}/fleet/staged-domains"
        for attempt in range(1, 4):
            try:
                resp = requests.get(ep, headers=auth_header, timeout=45)
                if resp.status_code == 200:
                    doms = resp.json().get("domains", [])
                    for d in doms:
                        if d and isinstance(d, str):
                            pool.add(d.strip().lower())
                    break
                logger.warning(f"Peer staged-domains {ep} returned HTTP {resp.status_code} (attempt {attempt}/3)")
            except Exception as ee:
                logger.warning(f"Could not fetch staged domains from {ep} (attempt {attempt}/3): {ee}")
            if attempt < 3:
                time.sleep(2.0 * attempt)

    # Also merge peer desktop today/yesterday historical registries (days=1) so
    # Desktop-5080 and Desktop-5321 never pick up overlapping domains across hosts.
    try:
        peer_hist = fetch_fleet_peer_historical_domains(days=1)
        if peer_hist:
            pool.update(peer_hist)
            logger.info(f"Merged {len(peer_hist)} peer historical domains (days=1) into pre-crawl exclusion pool.")
    except Exception as phe:
        logger.warning(f"Could not merge peer historical domains into exclusion pool: {phe}")

    logger.info(f"Total {len(pool)} active fleet + daily + tomorrow staged domains in exclusion pool")
    return pool

def fetch_domains_for_sheet(
    sheet_id: str,
    target_count: Optional[int] = None,
    key_manager: Optional[TracxnKeyManager] = None,
    shared_exclusion_set: Optional[Set[str]] = None,
    combined_sheet_nums: Optional[List[int]] = None,
) -> List[List[str]]:
    """
    Fetches unique candidate domains from Tracxn API across master payloads.
    Supports both single-sheet fetch (`combined_sheet_nums=None`) and combined desktop-pair
    fetch (`combined_sheet_nums=[1,2]` or `[3,4]`) pooling all 8 host Tracxn tokens and
    using Clear-All 1/2 slicing on Desktop-5080 / inf sweep on Desktop-5321.
    """
    s_name = sheet_id
    cur_sheet_num = 1
    for ts in TARGET_SHEETS:
        if ts.get("id") == sheet_id:
            s_name = ts.get("name", sheet_id)
            cur_sheet_num = int(ts.get("num", 1) or 1)
            break

    eff_sheet_nums = sorted({int(n) for n in combined_sheet_nums}) if combined_sheet_nums else [cur_sheet_num]
    is_desktop_pair = len(eff_sheet_nums) > 1
    if is_desktop_pair:
        s_name = f"Desktop Batch Sheets {eff_sheet_nums}"

    if key_manager is not None:
        km = key_manager
    elif is_desktop_pair:
        from fwd_engine.core.key_manager import get_desktop_tracxn_tokens
        desktop_tokens = get_desktop_tracxn_tokens(eff_sheet_nums)
        km = TracxnKeyManager(tokens=desktop_tokens) if desktop_tokens else TracxnKeyManager()
    else:
        km = TracxnKeyManager(sheet_num=cur_sheet_num)
    gc = get_gspread_client()
    sh = retry_call(lambda: gc.open_by_key(sheet_id))

    # Read Payloads (from master 'Production Budget Allocation' for Main Fleet, or local tab fallback)
    from fwd_engine.ingestion.budget_allocator import (
        compute_clear_all_desktop_quota,
        compute_clear_all_sheet_quota,
        compute_shortfall_backfill_allocations,
        load_payload_rows_for_sheet,
    )
    payload_rows, source_desc = retry_call(
        lambda: load_payload_rows_for_sheet(gc, sheet_id, s_name, raise_on_error=True, budget_context="precrawl")
    )
    # When fetching for a desktop pair (e.g. [1,2]), sum each sibling sheet's exact per-payload budget
    if is_desktop_pair:
        combined_rows = [list(r) for r in payload_rows]
        for sib_num in eff_sheet_nums[1:]:
            sib_target = next((ts for ts in TARGET_SHEETS if int(ts["num"]) == sib_num), None)
            if not sib_target or not sib_target.get("id"):
                continue
            sib_rows, _ = retry_call(
                lambda tid=sib_target["id"], sn=sib_target["name"]: load_payload_rows_for_sheet(
                    gc, tid, sn, raise_on_error=True, budget_context="precrawl"
                )
            )
            for r_idx in range(2, min(len(combined_rows), len(sib_rows))):
                b1 = combined_rows[r_idx][5].replace(",", "").strip() if len(combined_rows[r_idx]) > 5 else ""
                b2 = sib_rows[r_idx][5].replace(",", "").strip() if len(sib_rows[r_idx]) > 5 else ""
                if b1.isdigit() and b2.isdigit():
                    combined_rows[r_idx][5] = str(int(b1) + int(b2))
        payload_rows = combined_rows
    logger.info(f"[{s_name}] Pre-crawl payloads loaded from {source_desc} ({len(payload_rows)-2} definition rows)")

    # Calculate total budget from payload tab if target_count is default or None
    # Advance pre-crawl prepares domains for the NEXT day's run (tomorrow in IST)
    target_run_date = (get_now_ist() + datetime.timedelta(days=1)).date()
    total_payload_budget = 0
    has_any_clear_all = False
    for idx in range(2, len(payload_rows)):
        p_row = payload_rows[idx]
        if not p_row or not p_row[0]:
            continue
        b_str = p_row[5].replace(",", "").strip() if len(p_row) > 5 else ""
        if b_str == "":
            has_any_clear_all = True
        elif b_str.isdigit():
            fg_name = p_row[0]
            f_name = p_row[1] if len(p_row) > 1 else ""
            p_payload = p_row[10].strip() if len(p_row) > 10 and p_row[10] else (p_row[3].strip() if len(p_row) > 3 and p_row[3] else "")
            total_payload_budget += get_effective_budget(
                int(b_str),
                target_date=target_run_date,
                filter_group_name=fg_name,
                filter_name=f_name,
                payload_str=p_payload,
            )

    if target_count is not None and target_count > 0 and target_count != 15000:
        effective_target_count = target_count
    elif total_payload_budget > 0:
        effective_target_count = total_payload_budget
    else:
        effective_target_count = get_effective_budget(target_count or 15000, target_date=target_run_date)

    logger.info(
        f"Target count for sheet {sheet_id} (Sheet {cur_sheet_num}, target date {target_run_date.strftime('%A, %b %d')}): "
        f"{effective_target_count} domains (Payload defined total: {total_payload_budget})"
    )

    # Best-effort per-filter claimed counts from preceding sheets for balanced Clear-All slicing
    claimed_by_filter_id: Dict[str, int] = {}
    min_eff_sheet = min(eff_sheet_nums)
    if has_any_clear_all and min_eff_sheet > 1:
        from fwd_engine.ingestion.fleet_orchestrator import get_node_url
        auth_h = build_fleet_relay_headers()
        for prev_n in range(1, min_eff_sheet):
            ep = f"{get_node_url(prev_n)}/fleet/staged-domains"
            for attempt in range(1, 4):
                try:
                    resp = requests.get(ep, headers=auth_h, timeout=30)
                    if resp.status_code == 200:
                        c_map = resp.json().get("counts_by_filter_id") or {}
                        if isinstance(c_map, dict):
                            for fid_k, cnt_v in c_map.items():
                                claimed_by_filter_id[str(fid_k)] = claimed_by_filter_id.get(str(fid_k), 0) + int(cnt_v or 0)
                        break
                except Exception:
                    if attempt < 3:
                        time.sleep(2.0 * attempt)

    # If shared_exclusion_set is provided, use it directly (it gets updated in place as domains are accepted)
    if shared_exclusion_set is not None:
        existing_sheet_domains = shared_exclusion_set
    else:
        existing_sheet_domains = initialize_fleet_exclusion_pool(gc)

    new_rows_57 = []
    clear_all_added = 0
    domain_seen = set()
    added_time_str = datetime.datetime.now().strftime("%d/%b/%Y  %H:%M:%S")
    surplus_candidates: List[Dict[str, Any]] = []

    def _run_payload_fetch(
        *,
        filter_group_name: str,
        filter_group_id: str,
        filter_name: str,
        filter_id: str,
        raw_payload_str: str,
        custom_payload_template: Optional[Dict[str, Any]],
        active_funnels: List[Dict[str, str]],
        target_budget: float,
        is_clear_all_flag: bool,
    ) -> int:
        nonlocal clear_all_added
        domain_added_count = 0
        for funnel in active_funnels:
            if domain_added_count >= target_budget or (
                not is_clear_all_flag and (len(new_rows_57) - clear_all_added) >= effective_target_count
            ):
                break

            f_name = funnel["name"]
            f_id = funnel["id"]

            if custom_payload_template:
                query_payload = json.loads(json.dumps(custom_payload_template))
                payload_str = raw_payload_str
            else:
                query_payload = {
                    "sort": [{"sortField": "funnelStatusUpdatedDate", "order": "ASC"}],
                    "filter": {"funnelId": [f_id], "funnelFilterId": [filter_id]},
                    "from": 0,
                    "size": 100,
                    "datatype": "companies",
                    "dataset": "funnelassignment"
                }
                payload_str = json.dumps(query_payload)

            needed_for_budget = target_budget - domain_added_count
            if not is_clear_all_flag:
                sheet_remaining = effective_target_count - (len(new_rows_57) - clear_all_added)
                needed_for_budget = min(needed_for_budget, max(sheet_remaining, 0))

            if needed_for_budget <= 0:
                break

            fetcher = DynamicDomainFetcher(
                key_manager=km,
                stagnation_item_threshold=2500,
                max_window_coverage=85000,
            )

            def accept_precrawl_item(item: Dict[str, Any]) -> bool:
                nonlocal domain_added_count, clear_all_added
                if domain_added_count >= target_budget:
                    return False
                if not is_clear_all_flag and (len(new_rows_57) - clear_all_added) >= effective_target_count:
                    return False

                dom = (item.get("domain") or "").strip().lower()
                if not dom or "." not in dom:
                    return False

                # Check 3 criteria in-flight
                is_leaked, reason = is_domain_leaked(item)
                if is_leaked:
                    logger.info(f"Purging leaked domain '{dom}' in advance pre-crawl (Reason: {reason})")
                    return False

                if dom in domain_seen or dom in existing_sheet_domains:
                    return False

                domain_seen.add(dom)
                existing_sheet_domains.add(dom)
                row_57 = parse_company_to_57col(
                    company=item,
                    filter_group_name=filter_group_name,
                    filter_group_id=filter_group_id,
                    filter_name=filter_name,
                    filter_id=filter_id,
                    payload_str=payload_str,
                    funnel_name=f_name,
                    funnel_id=f_id,
                    added_time_str=added_time_str
                )
                new_rows_57.append(row_57)
                domain_added_count += 1
                if is_clear_all_flag:
                    clear_all_added += 1

                if domain_added_count % 1000 == 0:
                    logger.info(
                        f"  --> Fetched {domain_added_count}/{target_budget} domains for '{filter_name}' "
                        f"({len(new_rows_57)}/{effective_target_count} total for sheet, clear-all={clear_all_added})..."
                    )

                return True

            try:
                fetcher.fetch_for_budget(
                    base_payload=query_payload,
                    budget=needed_for_budget,
                    accept_item_fn=accept_precrawl_item,
                    source_label=s_name,
                    filter_name=filter_name,
                )
            finally:
                fetcher.close()

            if custom_payload_template and "funnelId" not in custom_payload_template.get("filter", {}):
                break
        return domain_added_count

    for idx in range(2, len(payload_rows)):
        p_row = payload_rows[idx]
        if not p_row or not p_row[0]:
            continue

        filter_group_name = p_row[0]
        filter_name = p_row[1] if len(p_row) > 1 else ""
        filter_id = p_row[2] if len(p_row) > 2 else ""
        filter_group_id = p_row[4] if len(p_row) > 4 else ""

        budget_str = p_row[5].replace(",", "").strip() if len(p_row) > 5 else ""
        is_clear_all = (budget_str == "")
        if not is_clear_all and (len(new_rows_57) - clear_all_added) >= effective_target_count:
            continue

        raw_payload_str = (
            p_row[10].strip() if len(p_row) > 10 and p_row[10] and p_row[10].strip()
            else (p_row[3].strip() if len(p_row) > 3 and p_row[3] else "")
        )

        custom_payload_template = None
        if raw_payload_str:
            try:
                parsed_p = json.loads(raw_payload_str)
                if isinstance(parsed_p, dict):
                    custom_payload_template = parsed_p
                    logger.info(f"Using dynamic sheet payload from tab for '{filter_name}' ({len(raw_payload_str)} chars)")
            except Exception as pe:
                logger.warning(f"Could not parse JSON payload from sheet for '{filter_name}': {pe}")

        funnel_selection = p_row[7] if len(p_row) > 7 else "All"
        active_funnels = FUNNELS if "All" in funnel_selection or not funnel_selection else [
            f for f in FUNNELS if f["name"] == funnel_selection or f["id"] == funnel_selection
        ]
        if not active_funnels:
            active_funnels = FUNNELS

        if budget_str:
            try:
                budget = int(budget_str)
            except ValueError:
                budget = 0
            if budget <= 0:
                continue
            effective_budget = get_effective_budget(
                budget,
                target_date=target_run_date,
                filter_group_name=filter_group_name,
                filter_name=filter_name,
                payload_str=raw_payload_str,
            )
            if effective_budget != budget:
                cat = classify_filter_category(filter_group_name, filter_name, raw_payload_str)
                logger.info(f"🏖️ Weekend 10k fleet policy applied for tomorrow ({target_run_date.strftime('%A, %b %d')}): {budget} -> {effective_budget} for '{filter_name}' (category: {cat})")
        else:
            # Clear-All slicing across sequential sheets/desktops (Sheet 4 / Desktop-5321 [3,4] sweeps inf)
            if max(eff_sheet_nums) >= 4:
                effective_budget = float("inf")
                logger.info(f"[{s_name} Clear-All Sweep] Clearing ALL remaining domains for '{filter_name}'.")
            else:
                probe_cov = -1
                try:
                    probe_fetcher = DynamicDomainFetcher(key_manager=km)
                    try:
                        if custom_payload_template:
                            probe_cov = probe_fetcher.probe_total_coverage(custom_payload_template)
                        else:
                            probe_cov = sum(
                                max(0, probe_fetcher.probe_total_coverage({
                                    "filter": {"funnelId": [fn["id"]], "funnelFilterId": [filter_id]},
                                    "datatype": "companies",
                                    "dataset": "funnelassignment",
                                }))
                                for fn in active_funnels
                            )
                    finally:
                        probe_fetcher.close()
                except Exception:
                    probe_cov = -1
                prior_claimed = claimed_by_filter_id.get(filter_id, 0) if filter_id else 0
                if is_desktop_pair:
                    effective_budget = compute_clear_all_desktop_quota(
                        sheet_nums=eff_sheet_nums,
                        total_coverage=probe_cov,
                        already_claimed_for_payload=prior_claimed,
                        total_sheets=4,
                        fallback_slice=max(500, effective_target_count // 2),
                    )
                else:
                    effective_budget = compute_clear_all_sheet_quota(
                        sheet_num=cur_sheet_num,
                        total_coverage=probe_cov,
                        already_claimed_for_payload=prior_claimed,
                        total_sheets=4,
                        fallback_slice=max(250, effective_target_count // 4),
                    )
                logger.info(
                    f"[{s_name} Clear-All Slice] '{filter_name}' "
                    f"(coverage={probe_cov}, prior_claimed={prior_claimed}) -> quota={effective_budget}"
                )
            if effective_budget <= 0:
                continue

        added_now = _run_payload_fetch(
            filter_group_name=filter_group_name,
            filter_group_id=filter_group_id,
            filter_name=filter_name,
            filter_id=filter_id,
            raw_payload_str=raw_payload_str,
            custom_payload_template=custom_payload_template,
            active_funnels=active_funnels,
            target_budget=effective_budget,
            is_clear_all_flag=is_clear_all,
        )

        # Track non-exhausted budgeted payloads as backfill candidates if Pass 1 under-delivers
        if not is_clear_all and added_now >= effective_budget:
            surplus_candidates.append({
                "key": f"{idx}:{filter_id or filter_name}",
                "weight": max(1, int(effective_budget)),
                "filter_group_name": filter_group_name,
                "filter_group_id": filter_group_id,
                "filter_name": filter_name,
                "filter_id": filter_id,
                "raw_payload_str": raw_payload_str,
                "custom_payload_template": custom_payload_template,
                "active_funnels": active_funnels,
            })

    # Pass 2: Automatic Shortfall Backfill across non-exhausted active budgeted payloads (up to 3 rounds)
    budgeted_added = len(new_rows_57) - clear_all_added
    deficit = max(0, int(effective_target_count) - budgeted_added)
    backfill_round = 0
    while deficit > 0 and surplus_candidates and backfill_round < 3:
        backfill_round += 1
        allocs = compute_shortfall_backfill_allocations(
            deficit, [(c["key"], c["weight"]) for c in surplus_candidates]
        )
        if not allocs:
            break
        logger.info(
            f"🔄 [{s_name}] Shortfall Backfill Round {backfill_round}: deficit={deficit} across "
            f"{len(allocs)} surplus payload(s)..."
        )
        round_added = 0
        next_surplus: List[Dict[str, Any]] = []
        for cand in surplus_candidates:
            extra_target = allocs.get(cand["key"], 0)
            if extra_target <= 0:
                next_surplus.append(cand)
                continue
            rem_sheet_need = max(0, int(effective_target_count) - (len(new_rows_57) - clear_all_added))
            if rem_sheet_need <= 0:
                break
            ask = min(extra_target, rem_sheet_need)
            got = _run_payload_fetch(
                filter_group_name=cand["filter_group_name"],
                filter_group_id=cand["filter_group_id"],
                filter_name=cand["filter_name"],
                filter_id=cand["filter_id"],
                raw_payload_str=cand["raw_payload_str"],
                custom_payload_template=cand["custom_payload_template"],
                active_funnels=cand["active_funnels"],
                target_budget=ask,
                is_clear_all_flag=False,
            )
            round_added += got
            if got >= ask:
                next_surplus.append(cand)
        surplus_candidates = next_surplus
        if round_added <= 0:
            break
        budgeted_added = len(new_rows_57) - clear_all_added
        deficit = max(0, int(effective_target_count) - budgeted_added)

    if new_rows_57:
        logger.info(f"Auditing {len(new_rows_57)} pre-crawled candidate domains against 3 criteria...")
        doms = [r[0].strip().lower() for r in new_rows_57 if r and r[0]]
        val_workers = min(8, max(4, len(getattr(km, "tokens", []) or []))) if is_desktop_pair else 4
        val_map = batch_validate_domains(doms, key_manager=km, max_workers=val_workers)
        clean_rows = []
        for r in new_rows_57:
            d = r[0].strip().lower()
            is_l, reas = val_map.get(d, (False, ""))
            if is_l:
                logger.warning(f"Purging leaked domain '{d}' in pre-crawl audit ({reas})")
                continue
            clean_rows.append(r)
        new_rows_57 = clean_rows

    logger.info(f"Fetched {len(new_rows_57)} unique domains for {s_name}")
    return new_rows_57


def fetch_domains_for_desktop_pair(
    sheet_nums: List[int],
    shared_exclusion_set: Optional[Set[str]] = None,
    key_manager: Optional[TracxnKeyManager] = None,
) -> Dict[int, List[List[str]]]:
    """
    Desktop-Level Combined Pre-Crawl fetcher (Option A):
    Fetches once across all payloads for `sheet_nums` (e.g. [1,2] on Desktop-5080 or [3,4] on Desktop-5321)
    pooling all 8 host Tracxn tokens, then performs stratified alternating split per payload so every
    sheet gets an equal, balanced, 0-overlap share.
    """
    from fwd_engine.ingestion.budget_allocator import split_rows_stratified_by_payload

    cleaned_nums = sorted({int(n) for n in sheet_nums})
    if not cleaned_nums:
        return {}
    primary_num = cleaned_nums[0]
    primary_target = next((ts for ts in TARGET_SHEETS if int(ts["num"]) == primary_num), None)
    if not primary_target or not primary_target.get("id"):
        logger.error(f"Unknown primary sheet {primary_num} for desktop pair fetch {cleaned_nums}")
        return {n: [] for n in cleaned_nums}

    combined_rows = fetch_domains_for_sheet(
        sheet_id=primary_target["id"],
        target_count=None,
        key_manager=key_manager,
        shared_exclusion_set=shared_exclusion_set,
        combined_sheet_nums=cleaned_nums,
    )
    if not combined_rows:
        return {n: [] for n in cleaned_nums}

    split_map = split_rows_stratified_by_payload(combined_rows, cleaned_nums)
    logger.info(
        f"✂️ [Desktop Combined Split] Split {len(combined_rows)} fetched domains across sheets "
        + ", ".join(f"S{n}={len(split_map.get(n, []))}" for n in cleaned_nums)
    )
    return split_map

async def generate_job_ids_for_rows(
    rows: List[List[str]],
    concurrency: int = 25,
    save_folder: Optional[str] = None,
    max_internal_pages: Optional[int] = None,
) -> List[List[str]]:
    """
    Pre-TC async DNS fast-fail + homepage classification + multi-page Tech Crawler job generation:
      1. Runs Tier -1 async DNS pre-filter (`batch_dns_prefilter`, with `www.` retry) to fast-fail
         confirmed NXDOMAIN domains as `NOT WORKING` with 0 HTTP / TC calls.
      2. Runs `WaterfallScraper.probe_homepage_for_tc()` on DNS-alive homepages:
         - `REDIRECTING` -> skipped from TC and exported to REDIRECTING_SHEET_ID.
         - `PARKED` or confirmed `FAILED_DNS` -> skipped from TC cleanly.
         - `PROBE_FAILED` (DNS alive, local HTTP probe blocked/403) -> STILL submitted to TC
           (`[f"https://{domain}"]`) instead of being falsely killed as `NOT WORKING`!
         - `WORKING` -> in `local_first` mode saves scraped text directly; in `tc_first` mode
           (default) submits homepage + up to `TC_MAX_INTERNAL_PAGES` (default 18) internal pages to TC.
    """
    from fwd_engine.scraping.waterfall_scraper import WaterfallScraper, batch_dns_prefilter
    from fwd_engine.enrichment.redirecting_exporter import push_redirecting_domains_to_sheet

    tc_homepage_only = str(os.getenv("TC_HOMEPAGE_ONLY", "true") or "true").strip().lower() in ("true", "1", "yes")
    if max_internal_pages is None:
        if tc_homepage_only:
            max_internal_pages = 0
        else:
            try:
                max_internal_pages = max(0, int(os.getenv("TC_MAX_INTERNAL_PAGES", "18")))
            except Exception:
                max_internal_pages = 18
    elif tc_homepage_only:
        max_internal_pages = 0
    scraping_strategy = str(os.getenv("SCRAPING_STRATEGY", "tc_first") or "tc_first").strip().lower()
    wf_max_sub = max(0, int(os.getenv("WATERFALL_MAX_SUBPAGES", "18")))
    logger.info(
        f"⚙️ [Advance Pre-Crawl Config] strategy={scraping_strategy} | tc_homepage_only={tc_homepage_only} | "
        f"tc_max_internal_pages={max_internal_pages} | waterfall_max_subpages={wf_max_sub}"
    )

    from fwd_engine.core.local_cache import is_tc_gen_cutoff_window, is_pre_cutoff_window, is_5am_ist_cutoff
    if is_tc_gen_cutoff_window() or is_pre_cutoff_window() or is_5am_ist_cutoff():
        logger.warning("🛑 [Advance Pre-Crawl] Skipping TC Job ID generation inside nightly cutoff window (>=22:45 IST).")
        return rows

    token_manager = TracxnKeyManager()
    tc_client = TechCrawlerClient(token_rotator=token_manager)
    # Use an ISOLATED pre-crawl cache file so tomorrow's domains NEVER pollute today's live discovery_cache.csv!
    precrawl_cache = (
        await asyncio.to_thread(
            LocalSheetCache,
            os.path.join(resolve_sheet_dir(save_folder, root_dir=resolve_runtime_root(BASE_DIR)), "next_day_precrawl_cache.csv"),
        )
        if save_folder
        else None
    )
    redirecting_records: List[Dict[str, str]] = []

    # Tier -1: Async DNS batch pre-filter across all pending domains before HTTP/TC
    pending_doms = []
    for raw_r in rows:
        rr = convert_legacy_row_to_62col(raw_r)
        dom_c = rr[0].strip().lower() if rr and rr[0] else ""
        if dom_c and not str(rr[COL_TC_JOB_ID] or "").strip():
            pending_doms.append(dom_c)
    dns_alive_map: Dict[str, bool] = {}
    if pending_doms:
        try:
            dns_alive_map = await batch_dns_prefilter(pending_doms, concurrency=200, timeout_sec=4.0)
            dead_n = sum(1 for v in dns_alive_map.values() if v is False)
            logger.info(f"⚡ [Advance Pre-Crawl DNS] Fast-failed {dead_n}/{len(dns_alive_map)} confirmed NXDOMAIN domains.")
        except Exception as dns_e:
            logger.warning(f"Advance Pre-Crawl DNS pre-filter skipped: {dns_e}")

    connector = aiohttp.TCPConnector(limit=max(100, concurrency * 4), limit_per_host=8, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=35)

    created_count = 0
    failed_count = 0
    skipped_count = 0
    total = len(rows)

    queue: asyncio.Queue = asyncio.Queue()
    for item in enumerate(rows):
        queue.put_nowait(item)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        async def _worker():
            nonlocal created_count, failed_count, skipped_count
            wf_scraper = WaterfallScraper()
            while True:
                try:
                    item = queue.get_nowait()
                except asyncio.QueueEmpty:
                    break

                try:
                    idx, r = item
                    r = convert_legacy_row_to_62col(r)
                    rows[idx] = r
                    domain = r[0].strip() if r and r[0] else ""
                    if domain:
                        existing_jid = str(r[COL_TC_JOB_ID] or "").strip()
                        cached_rec = precrawl_cache.get_record(domain) if precrawl_cache else None
                        cached_jid = existing_jid or str((cached_rec or {}).get("tc_job_id") or "").strip()
                        if cached_jid and "bu-daily_render_" in cached_jid:
                            skipped_count += 1
                            continue

                        cur_st_up = str(r[COL_TC_STATUS] or "").strip().upper()
                        if cur_st_up.startswith("SUCCESS") or cur_st_up in ("PARKED", "NOT WORKING", "REDIRECTION"):
                            skipped_count += 1
                            continue

                        gen_time = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                        # Fast-fail confirmed NXDOMAIN (apex + www)
                        if dns_alive_map.get(domain.lower()) is False:
                            r[COL_CRAWLING_STATUS] = "DONE"
                            r[COL_TC_JOB_GEN_TIME] = gen_time
                            r[COL_TC_STATUS] = "NOT WORKING"
                            r[COL_ERROR_REASON] = "DNS resolution failed (FAILED_DNS apex + www)"
                            if precrawl_cache:
                                precrawl_cache.save_record(domain, {
                                    "engineClearedStatus": "NOT WORKING",
                                    "tc_status": "FAILED",
                                    "tc_error_code": "FAILED_DNS",
                                    "tc_error_reason": r[COL_ERROR_REASON],
                                    "tc_signals": "WATERFALL_FAILED_FAILED_DNS",
                                    "summary_status": "NO_CONTENT",
                                })
                            failed_count += 1
                            continue

                        await asyncio.sleep(0.04)
                        try:
                            if scraping_strategy in ("local_first", "waterfall_first", "hybrid"):
                                lf_text, lf_meth = await wf_scraper.scrape_domain(session, domain, max_subpages=wf_max_sub)
                                lf_up = str(lf_meth or "").upper()
                                if lf_up == "REDIRECTING":
                                    dest_dom = str(getattr(wf_scraper, "last_final_url", "") or "").strip()
                                    r[COL_CRAWLING_STATUS] = "DONE"
                                    r[COL_TC_JOB_GEN_TIME] = gen_time
                                    r[COL_TC_STATUS] = "REDIRECTION"
                                    r[COL_TC_FINAL_URL] = dest_dom
                                    r[COL_ERROR_REASON] = f"External redirect to {dest_dom}"
                                    redirecting_records.append({
                                        "filter_group_name": str(r[COL_FILTER_GROUP_NAME] or "").strip(),
                                        "sub_filter_name": str(r[COL_FILTER_NAME] or "").strip(),
                                        "primary_domain": dest_dom,
                                        "redirecting_domain": domain,
                                        "redirecting_profile_id": str(r[COL_DOMAIN_PROFILE_ID] or "").strip(),
                                    })
                                    skipped_count += 1
                                    continue
                                if lf_up in ("FAILED_DNS", "PARKED_DOMAIN"):
                                    lbl = "PARKED" if lf_up == "PARKED_DOMAIN" else "NOT WORKING"
                                    r[COL_CRAWLING_STATUS] = "DONE"
                                    r[COL_TC_JOB_GEN_TIME] = gen_time
                                    r[COL_TC_STATUS] = lbl
                                    r[COL_ERROR_REASON] = f"Waterfall {lf_up}"
                                    failed_count += 1
                                    continue
                                if lf_text and len(lf_text.strip()) >= 400:
                                    r[COL_CRAWLING_STATUS] = "DONE"
                                    r[COL_TC_JOB_GEN_TIME] = gen_time
                                    r[COL_TC_STATUS] = f"SUCCESS: {len(lf_text)}"
                                    if precrawl_cache:
                                        precrawl_cache.save_record(domain, {
                                            "engineClearedStatus": "DONE",
                                            "tc_status": r[COL_TC_STATUS],
                                            "tc_signals": f"WATERFALL_{lf_meth}",
                                            "scraping_type": "Waterfall",
                                            "scrappingBeautySoup": lf_text,
                                            "tc_raw_html": getattr(wf_scraper, "last_html", "") or "",
                                            "updated_at": gen_time,
                                        })
                                    created_count += 1
                                    continue
                                # Local Waterfall got <400 chars on DNS-alive site -> escalate to targeted TC fallback
                                urls_to_crawl = [f"https://{domain}"]
                            else:
                                probe_max_internal = 0 if tc_homepage_only else max_internal_pages
                                probe = await wf_scraper.probe_homepage_for_tc(
                                    session, domain, max_internal_pages=probe_max_internal
                                )
                                p_status = probe.get("status", "PROBE_FAILED")

                                if p_status == "REDIRECTING":
                                    dest_dom = str(probe.get("primary_domain") or "").strip()
                                    r[COL_CRAWLING_STATUS] = "DONE"
                                    r[COL_TC_JOB_GEN_TIME] = gen_time
                                    r[COL_TC_STATUS] = "REDIRECTION"
                                    r[COL_TC_FINAL_URL] = dest_dom or str(probe.get("final_url") or "")
                                    r[COL_ERROR_REASON] = str(probe.get("error_reason") or f"External redirect to {dest_dom}")
                                    redirecting_records.append({
                                        "filter_group_name": str(r[COL_FILTER_GROUP_NAME] or "").strip(),
                                        "sub_filter_name": str(r[COL_FILTER_NAME] or "").strip(),
                                        "primary_domain": dest_dom,
                                        "redirecting_domain": domain,
                                        "redirecting_profile_id": str(r[COL_DOMAIN_PROFILE_ID] or "").strip(),
                                    })
                                    if precrawl_cache:
                                        precrawl_cache.save_record(domain, {
                                            "engineClearedStatus": "DONE",
                                            "tc_status": "REDIRECTION",
                                            "tc_final_url": r[COL_TC_FINAL_URL],
                                            "tc_error_reason": r[COL_ERROR_REASON],
                                        })
                                    skipped_count += 1
                                    continue

                                # Only skip TC on confirmed PARKED or confirmed FAILED_DNS — NEVER kill live-DNS PROBE_FAILED sites!
                                if p_status == "PARKED" or (p_status == "NOT_WORKING" and probe.get("dns_failed")):
                                    label = "PARKED" if p_status == "PARKED" else "NOT WORKING"
                                    r[COL_CRAWLING_STATUS] = "DONE"
                                    r[COL_TC_JOB_GEN_TIME] = gen_time
                                    r[COL_TC_STATUS] = label
                                    r[COL_TC_FINAL_URL] = str(probe.get("final_url") or "")
                                    r[COL_ERROR_REASON] = str(probe.get("error_reason") or label)
                                    if precrawl_cache:
                                        precrawl_cache.save_record(domain, {
                                            "engineClearedStatus": label,
                                            "tc_status": "FAILED",
                                            "tc_final_url": r[COL_TC_FINAL_URL],
                                            "tc_error_code": "FAILED_DNS" if probe.get("dns_failed") else "PARKED",
                                            "tc_error_reason": r[COL_ERROR_REASON],
                                            "summary_status": "NO_CONTENT",
                                        })
                                    failed_count += 1
                                    continue

                                # WORKING or live-DNS PROBE_FAILED -> submit to Tech Crawler.
                                # In TC_HOMEPAGE_ONLY mode (default), submit STRICTLY 1 homepage URL to TC;
                                # Day-T Waterfall enriches up to 18 internal sub-pages locally after TC succeeds.
                                if tc_homepage_only:
                                    raw_probe_urls = [u for u in (probe.get("urls") or []) if str(u or "").strip()]
                                    urls_to_crawl = [raw_probe_urls[0]] if raw_probe_urls else [f"https://{domain}"]
                                else:
                                    urls_to_crawl = (probe.get("urls") or [f"https://{domain}"])[: max_internal_pages + 1]

                            raw_jids = await asyncio.gather(
                                *(tc_client.generate_job_id(session, pu) for pu in urls_to_crawl),
                                return_exceptions=True,
                            )
                            t_now = datetime.datetime.now().strftime("%d/%b/%Y %H:%M:%S")
                            job_ids: List[str] = []
                            gen_times: List[str] = []
                            job_statuses: List[str] = []
                            job_urls: List[str] = []
                            for page_u, jid in zip(urls_to_crawl, raw_jids):
                                if isinstance(jid, str) and jid.strip():
                                    job_ids.append(jid.strip())
                                    gen_times.append(t_now)
                                    job_statuses.append("PROCESSING")
                                    job_urls.append(page_u)

                            if job_ids:
                                r[COL_CRAWLING_STATUS] = "DONE"
                                r[COL_TC_JOB_ID] = "\n".join(job_ids)
                                r[COL_TC_JOB_GEN_TIME] = "\n".join(gen_times)
                                r[COL_TC_STATUS] = "\n".join(job_statuses)
                                r[COL_TC_URL] = "\n".join(job_urls)
                                if precrawl_cache:
                                    precrawl_cache.save_record(domain, {
                                        "engineClearedStatus": "DONE",
                                        "tc_job_id": r[COL_TC_JOB_ID],
                                        "tc_job_gen_time": r[COL_TC_JOB_GEN_TIME],
                                        "tc_status": r[COL_TC_STATUS],
                                        "tc_url": r[COL_TC_URL],
                                        "scraping_type": "Tech Crawler",
                                    })
                                created_count += 1
                            else:
                                r[COL_CRAWLING_STATUS] = "DONE"
                                r[COL_TC_JOB_GEN_TIME] = gen_time
                                r[COL_TC_STATUS] = "FAILED"
                                r[COL_ERROR_REASON] = "Tech Crawler job generation failed"
                                failed_count += 1
                        except Exception as e:
                            logger.debug(f"Error probing/generating job IDs for {domain}: {e}")
                            failed_count += 1
                finally:
                    done = created_count + failed_count + skipped_count
                    if done > 0 and (done % 500 == 0 or done == total):
                        logger.info(
                            f"Pre-TC & Multi-Page Job ID Progress: {done}/{total} "
                            f"({created_count} OK, {failed_count} FAIL, {skipped_count} SKIP/REDIR)"
                        )
                        if save_folder and done % 500 == 0:
                            try:
                                await asyncio.to_thread(save_precrawl_to_csv, save_folder, list(rows), False)
                            except Exception as cp_err:
                                logger.debug(f"Checkpoint save skipped: {cp_err}")
                    queue.task_done()

        workers = [asyncio.create_task(_worker()) for _ in range(concurrency)]
        try:
            await queue.join()
        finally:
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            if precrawl_cache is not None:
                try:
                    await asyncio.to_thread(precrawl_cache.close)
                except Exception:
                    pass
            # Close all pooled browsers (Playwright + Camoufox + curl_cffi) so RAM & /tmp profiles are freed immediately
            try:
                from fwd_engine.scraping.waterfall_scraper import close_all_browser_pools
                await close_all_browser_pools()
            except Exception:
                pass

    if redirecting_records:
        try:
            pushed = await asyncio.to_thread(push_redirecting_domains_to_sheet, redirecting_records)
            logger.info(f"Exported {pushed}/{len(redirecting_records)} redirecting domains to Redirecting sheet.")
        except Exception as re_err:
            logger.warning(f"Redirecting sheet export warning: {re_err}")

    logger.info(f"✅ Pre-TC & Multi-Page Job ID Generation Complete: {created_count} OK, {failed_count} failed, {skipped_count} skipped/redirecting out of {total}")
    return rows

def spawn_advance_precrawl_subprocess(folder: str, sheet_num: int, budget: int = 15000) -> int:
    """
    Spawns advance_precrawl.py as a completely detached background subprocess.
    Redirects stdout/stderr to <folder>/Logs/precrawl_run.log and records PID in <folder>/.precrawl.pid.
    Ensures uvicorn event loop is NEVER blocked or starved by batch crawlers.
    Returns the spawned process PID.
    """
    sheet_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    logs_dir = os.path.join(sheet_dir, "Logs")
    os.makedirs(logs_dir, exist_ok=True)
    log_path = os.path.join(logs_dir, "precrawl_run.log")
    pid_path = os.path.join(sheet_dir, ".precrawl.pid")

    cmd = [sys.executable, "-m", "fwd_engine.ingestion.advance_precrawl", str(budget), str(sheet_num)]

    with open(log_path, "a", encoding="utf-8") as log_file:
        log_file.write(f"\n=== LAUNCHING ADVANCE PRE-CRAWL AT {datetime.datetime.now().isoformat()} ===\n")
        log_file.flush()
        process = subprocess.Popen(
            cmd,
            cwd=BASE_DIR,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            start_new_session=True,  # Detached process group
        )

    # Reap child exit status in a lightweight daemon thread so finished pre-crawl subprocesses never become zombies
    import threading
    threading.Thread(target=process.wait, daemon=True).start()

    try:
        with open(pid_path, "w", encoding="utf-8") as pf:
            pf.write(str(process.pid))
    except Exception as e:
        logger.warning(f"Could not write .precrawl.pid: {e}")

    logger.info(f"🚀 Spawned isolated advance pre-crawl subprocess (PID {process.pid}) for {folder} (Budget {budget})")
    return process.pid

def get_precrawl_meta_path(sheet_dir: str) -> str:
    return os.path.join(sheet_dir, ".next_day_pre_crawl.meta.json")


def check_precrawl_csv_target_date(sheet_dir: str, today_ist: Optional[str] = None) -> Tuple[str, str]:
    """
    Verifies whether `<sheet_dir>/next_day_pre_crawl.csv` is meant to be consumed TODAY.
    Returns `(action, reason)` where action is:
      - `"consume"`: target_run_date_ist == today_ist (staged on a prior day for today!)
      - `"preserve_for_tomorrow"`: target_run_date_ist > today_ist (staged TODAY for TOMORROW — DO NOT CONSUME!)
      - `"stale"`: target_run_date_ist < today_ist (older than today — quarantine & live ingest instead)
    """
    today_s = (today_ist or get_now_ist().strftime("%Y-%m-%d")).strip()
    csv_path = os.path.join(sheet_dir, "next_day_pre_crawl.csv")
    meta_path = get_precrawl_meta_path(sheet_dir)
    target_date = ""
    staged_date = ""

    if os.path.exists(meta_path):
        try:
            with open(meta_path, "r", encoding="utf-8") as mf:
                meta = json.load(mf)
            target_date = str(meta.get("target_run_date_ist") or "").strip()
            staged_date = str(meta.get("staged_date_ist") or "").strip()
        except Exception:
            pass

    if not target_date and os.path.exists(csv_path):
        try:
            ist_tz = datetime.timezone(datetime.timedelta(hours=5, minutes=30))
            staged_dt = datetime.datetime.fromtimestamp(os.path.getmtime(csv_path), tz=ist_tz)
            staged_date = staged_dt.strftime("%Y-%m-%d")
            target_date = (staged_dt.date() + datetime.timedelta(days=1)).isoformat()
        except Exception:
            pass

    if not target_date:
        return "consume", "no_date_metadata_legacy"
    if target_date > today_s:
        return "preserve_for_tomorrow", f"staged_on={staged_date},target_run_date={target_date}>today={today_s}"
    if target_date < today_s:
        return "stale", f"staged_on={staged_date},target_run_date={target_date}<today={today_s}"
    return "consume", f"target_run_date={target_date}==today={today_s}"


def save_precrawl_to_csv(folder: str, rows: List[List[str]], record_registry: bool = True) -> str:
    import tempfile as _tempfile
    sheet_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    os.makedirs(sheet_dir, exist_ok=True)
    out_path = os.path.join(sheet_dir, "next_day_pre_crawl.csv")

    fd, tmp_path = _tempfile.mkstemp(dir=sheet_dir, prefix=".precrawl_tmp_")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            for r in rows:
                writer.writerow(sanitize_precrawl_row_to_op(r))
        os.replace(tmp_path, out_path)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise

    now_ist = get_now_ist()
    staged_date_ist = now_ist.strftime("%Y-%m-%d")
    target_run_date_ist = (now_ist.date() + datetime.timedelta(days=1)).isoformat()
    meta_path = get_precrawl_meta_path(sheet_dir)
    try:
        fd_m, tmp_m = _tempfile.mkstemp(dir=sheet_dir, prefix=".precrawl_meta_")
        with os.fdopen(fd_m, "w", encoding="utf-8") as mf:
            json.dump(
                {
                    "folder": folder,
                    "staged_date_ist": staged_date_ist,
                    "target_run_date_ist": target_run_date_ist,
                    "count": len(rows),
                    "updated_at_ist": now_ist.isoformat(),
                },
                mf,
                indent=2,
            )
        os.replace(tmp_m, meta_path)
    except Exception as me:
        logger.warning(f"Could not write pre-crawl sidecar meta {meta_path}: {me}")

    logger.info(f"💾 Saved {len(rows)} pre-crawled domains to {out_path} (target={target_run_date_ist}, {os.path.getsize(out_path) / 1024:.1f} KB)")
    if record_registry:
        try:
            from fwd_engine.ingestion.fleet_deduplicator import DailyProcessedRegistry
            staged_clean = [r[0].strip().lower() for r in rows if r and r[0] and "." in r[0]]
            if staged_clean:
                reg = DailyProcessedRegistry()
                reg.record_daily_processed(staged_clean, date_str=target_run_date_ist)
                logger.info(f"📝 Staged {len(staged_clean)} domains into daily registry for {target_run_date_ist}")
        except Exception as se:
            logger.warning(f"Could not stage domains into daily registry: {se}")
    return out_path

def should_trigger_precrawl_relay(sheet_num: Optional[int]) -> bool:
    """Returns True if Sheet N (1..3) should auto-trigger Sheet N+1 advance pre-crawl."""
    fleet_role = os.getenv("FLEET_ROLE", "operations").strip().lower()
    return fleet_role in ("main", "operations", "") and sheet_num in (1, 2, 3)


def build_fleet_relay_headers() -> Dict[str, str]:
    """Build authenticated Cloudflare Zero Trust + Bearer headers for cross-desktop relay."""
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Authorization": f"Bearer {os.getenv('SERVICE_AUTH_TOKEN', '').strip()}",
    }
    cf_id = os.getenv("CF_ACCESS_CLIENT_ID", "").strip()
    cf_sec = os.getenv("CF_ACCESS_CLIENT_SECRET", "").strip()
    if cf_id and cf_sec:
        headers["CF-Access-Client-Id"] = cf_id
        headers["CF-Access-Client-Secret"] = cf_sec
    return headers


async def run_precrawl_for_sheet(
    target: Dict[str, Any],
    budget: Optional[int] = None,
    shared_exclusion_set: Optional[Set[str]] = None,
    trigger_relay: bool = True,
):
    num = target["num"]
    sheet_id = target["id"]
    folder = target["folder"]
    name = target["name"]

    logger.info(f"\n=======================================================")
    logger.info(f"🚀 Advance Pre-Crawl: {name} (Requested Budget: {budget or 'Dynamic'})")
    logger.info(f"=======================================================")

    t0 = time.time()
    # 1. Fetch domains
    logger.info(f"1. Fetching domains from Tracxn API...")
    rows = await asyncio.to_thread(fetch_domains_for_sheet, sheet_id, budget, None, shared_exclusion_set)

    if not rows:
        logger.warning(f"No domains fetched for {name}!")
        return 0

    # Persist fetched domains before TC job generation so interrupted runs can cleanly resume
    await asyncio.to_thread(save_precrawl_to_csv, folder, rows, True)

    # 2. Concurrently generate Job IDs (checkpointing every 500 rows to next_day_pre_crawl.csv)
    logger.info(f"2. Concurrently generating Tech Crawler Job IDs for {len(rows)} domains...")
    rows_with_jobs = await generate_job_ids_for_rows(rows, concurrency=25, save_folder=folder)

    # 3. Save final rows to local CSV
    await asyncio.to_thread(save_precrawl_to_csv, folder, rows_with_jobs, True)

    elapsed = time.time() - t0
    logger.info(f"🎉 Pre-Crawl for {name} finished in {elapsed/60:.2f} mins ({len(rows_with_jobs)} domains saved).\n")

    # =========================================================================
    # SEQUENTIAL RELAY AUTO-TRIGGER: Sheet 1 -> 2 -> 3 -> 4
    # When Sheet N completes, automatically trigger Sheet N+1 across the fleet.
    # Guarantees 100% strict cross-sheet uniqueness without parallel collision.
    # =========================================================================
    sheet_num = target.get("num")
    if trigger_relay and should_trigger_precrawl_relay(sheet_num):
        next_num = sheet_num + 1
        from fwd_engine.ingestion.fleet_orchestrator import get_node_url
        next_url = f"{get_node_url(next_num)}/discovery/advance-precrawl"
        logger.info(f"🔗 [Sequential Relay] Sheet {sheet_num} pre-crawl finished. Auto-triggering Sheet {next_num} ({next_url})...")
        auth_h = build_fleet_relay_headers()
        for r_att in range(1, 4):
            try:
                async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as relay_sess:
                    async with relay_sess.post(next_url, json={}, headers=auth_h, ssl=False) as resp:
                        await resp.read()
                        if resp.status in (200, 202):
                            logger.info(f"🔗 [Sequential Relay] Sheet {next_num} pre-crawl triggered: HTTP {resp.status}")
                            break
                        logger.warning(f"⚠️ [Sequential Relay] Sheet {next_num} returned HTTP {resp.status} (attempt {r_att}/3)")
            except Exception as e:
                logger.error(f"🚨 [Sequential Relay] Failed to trigger Sheet {next_num} (attempt {r_att}/3): {e}")
            if r_att < 3:
                await asyncio.sleep(3.0 * r_att)

    return len(rows_with_jobs)

async def run_full_advance_precrawl(budget_per_sheet: Optional[int] = None):
    logger.info("==================================================================")
    logger.info(f"🌟 Starting Fleet Advance Pre-Crawl for Tomorrow (Shared Cross-Sheet Exclusion)")
    logger.info("==================================================================")

    # First clean old storage (> 7 days)
    await asyncio.to_thread(clean_old_storage, resolve_runtime_root(BASE_DIR), 7)

    # Initialize shared fleet exclusion pool once across all sheets
    shared_exclusion_pool = await asyncio.to_thread(initialize_fleet_exclusion_pool)

    total_generated = 0
    for target in TARGET_SHEETS:
        cnt = await run_precrawl_for_sheet(
            target,
            budget=budget_per_sheet,
            shared_exclusion_set=shared_exclusion_pool,
            trigger_relay=False,
        )
        total_generated += cnt

    logger.info(f"\n🏆 ALL SHEETS ADVANCE PRE-CRAWL COMPLETE! Total: {total_generated} domains prepared with Job IDs.")
    return total_generated

def get_precrawl_csv_path(folder: str) -> str:
    return os.path.join(resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR)), "next_day_pre_crawl.csv")


def count_precrawl_pending_jobs(csv_path: str) -> int:
    """
    Counts rows in `next_day_pre_crawl.csv` that still need pre-TC probing / TC Job ID
    generation (i.e., non-empty domain, no `bu-daily_render_` Job ID in Col U, and no
    terminal pre-TC status in Col W).
    """
    if not csv_path or not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return 0
    terminal_statuses = {"SUCCESS", "PARKED", "NOT WORKING", "REDIRECTION", "FAILED"}
    pending = 0
    try:
        with open(csv_path, "r", encoding="utf-8", errors="replace", newline="") as f:
            for r in csv.reader(f):
                if not r or not str(r[0] or "").strip():
                    continue
                norm = convert_legacy_row_to_62col(r)
                jid = str(norm[COL_TC_JOB_ID] or "").strip()
                st = str(norm[COL_TC_STATUS] or "").strip().upper()
                if ("bu-daily_render_" in jid) or st.startswith("SUCCESS") or (st in terminal_statuses):
                    continue
                pending += 1
    except Exception as e:
        logger.warning(f"Failed counting pending pre-crawl jobs in {csv_path}: {e}")
    return pending


async def resume_incomplete_precrawl_if_needed(sheet_num: int, folder: str) -> int:
    """
    Startup backward-compatibility & partial-prefetch resume hook:
      1. If `<folder>/next_day_pre_crawl.csv` exists in a legacy 49/57/67-col layout,
         atomically auto-upgrades it in-place to the canonical 62-col (`A..BJ`) layout
         (hydrating `tc_job_id` from `discovery_cache.csv` when available).
      2. If any staged rows still lack TC Job IDs (e.g. desktop restarted mid-way through
         background Job ID generation) and no pre-crawl subprocess is already running,
         resumes background Job ID generation for only the pending rows.
    Returns the number of pending rows scheduled for resume (0 if complete or skipped).
    """
    csv_path = get_precrawl_csv_path(folder)
    if not os.path.exists(csv_path) or os.path.getsize(csv_path) == 0:
        return 0

    sheet_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    def _prep_upgrade_sync():
        cm = load_cache_map(base_dir=sheet_dir)
        return auto_upgrade_csv_to_62col(csv_path, cache_map=cm)
    upgraded, total_rows = await asyncio.to_thread(_prep_upgrade_sync)
    if upgraded:
        logger.info(f"🔄 [Startup Pre-Crawl] Upgraded {csv_path} ({total_rows} rows) to 62-col schema.")

    if is_5am_ist_cutoff():
        logger.info(f"⏰ [Startup Pre-Crawl] Inside cutoff window; deferring partial pre-crawl resume for {folder}.")
        return 0

    pid_path = os.path.join(sheet_dir, ".precrawl.pid")
    if os.path.exists(pid_path):
        try:
            with open(pid_path, "r", encoding="utf-8") as pf:
                existing_pid = int(pf.read().strip())
            if is_pid_alive(existing_pid):
                logger.info(f"ℹ️ [Startup Pre-Crawl] Pre-crawl subprocess PID {existing_pid} already running for {folder}.")
                return 0
        except Exception:
            pass

    pending = await asyncio.to_thread(count_precrawl_pending_jobs, csv_path)
    if pending > 0:
        logger.info(
            f"🚀 [Startup Pre-Crawl] Detected {pending}/{total_rows} staged domains missing TC Job IDs "
            f"in {csv_path}. Resuming background Job ID generation for {folder}..."
        )
        from fwd_engine.ingestion.fleet_orchestrator import dispatch_job_generation_task
        await dispatch_job_generation_task(sheet_num)
    return pending


def load_precrawl_to_sheet(sheet_id: str, folder: str, chunk_size: int = 500) -> int:
    csv_path = get_precrawl_csv_path(folder)
    if not os.path.exists(csv_path):
        logger.warning(f"No advance pre-crawl CSV found at {csv_path}")
        return 0

    sheet_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    today_ist_str = get_now_ist().strftime("%Y-%m-%d")
    pc_action, pc_reason = check_precrawl_csv_target_date(sheet_dir, today_ist=today_ist_str)
    if pc_action == "preserve_for_tomorrow":
        logger.warning(
            f"🛡️ [load_precrawl_to_sheet] Refusing to consume {csv_path} ({pc_reason}): staged for TOMORROW!"
        )
        return 0
    if pc_action == "stale":
        logger.warning(f"🧹 [load_precrawl_to_sheet] Quarantining stale pre-crawl CSV {csv_path} ({pc_reason}).")
        try:
            cache_dir_q = os.path.join(sheet_dir, "Logs", "Cache")
            os.makedirs(cache_dir_q, exist_ok=True)
            os.replace(csv_path, os.path.join(cache_dir_q, f"pre_crawl_stale_{today_ist_str}.csv"))
            mp = get_precrawl_meta_path(sheet_dir)
            if os.path.exists(mp):
                os.remove(mp)
        except Exception:
            pass
        return 0

    cache_map = load_cache_map(base_dir=sheet_dir)
    auto_upgrade_csv_to_62col(csv_path, cache_map=cache_map)
    logger.info(f"Loading advance pre-crawled domains from {csv_path} (folder={folder}, sheet_id={sheet_id})...")
    rows_to_load = []
    with open(csv_path, "r", encoding="utf-8", errors="replace") as f:
        reader = csv.reader(f)
        for r in reader:
            if r and r[0].strip():
                dom_k = r[0].strip().lower()
                rows_to_load.append(sanitize_precrawl_row_to_op(r, cache_rec=cache_map.get(dom_k)))

    if not rows_to_load:
        logger.warning(f"Pre-crawl file {csv_path} is empty!")
        return 0

    # =========================================================================
    # PRE-LOAD GATEKEEPER: Strict Hard-Abort Serial Wait + Cross-Sheet/OR/Leak Dedup
    # =========================================================================
    logger.info(f"🛡️ [Pre-Load Gatekeeper] Auditing {len(rows_to_load)} staged pre-crawl rows for {folder} before sheet loading...")

    from fwd_engine.ingestion.fleet_deduplicator import (
        DailyProcessedRegistry,
        TARGET_SHEETS as FLEET_TARGET_SHEETS,
        load_or_sheet_domains,
    )
    from fwd_engine.ingestion.fleet_orchestrator import get_auth_headers, get_node_url, is_node_local
    from fwd_engine.core.sheet_registry import get_main_sheet_id
    from fwd_engine.ingestion.tracxn_domain_ingestor import wait_for_preceding_sheets_populated

    registry = DailyProcessedRegistry()
    exclude_set: Set[str] = set()
    gc_gate = get_gspread_client()
    cur_sheet_num = get_sheet_num_from_dir(folder)

    if cur_sheet_num > 1 and os.getenv("ENABLE_STAGGERED_INGESTION", "true").lower() in ("1", "true", "yes"):
        today_ist_date = get_now_ist().date()
        today_iso = today_ist_date.strftime("%Y-%m-%d")
        sid_to_snum = {
            get_main_sheet_id(n): n
            for n in range(1, cur_sheet_num)
            if get_main_sheet_id(n) and get_main_sheet_id(n) != sheet_id
        }
        preceding_ids = list(sid_to_snum.keys())

        def _read_precrawl_sheet_count(target_sid: str) -> int:
            o_sh = retry_call(lambda: gc_gate.open_by_key(target_sid), max_retries=3, delay=2)
            try:
                o_ws = o_sh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
            except Exception:
                o_ws = o_sh.get_worksheet(0)
            col_a = retry_call(lambda: o_ws.col_values(1), max_retries=3, delay=2)
            return max(0, sum(1 for d in col_a[2:] if d and d.strip()))

        def _is_precrawl_preceding_stale(target_sid: str) -> bool:
            p_num = sid_to_snum.get(target_sid)
            now_live = get_now_ist()
            in_rollover = (now_live.hour == 0 and now_live.minute < 59)
            if p_num:
                if is_node_local(p_num):
                    sibling_marker = os.path.join(
                        get_sheet_dir(p_num, root_dir=resolve_runtime_root(BASE_DIR)), "Logs", f".ingested_{today_iso}.done"
                    )
                    if not os.path.exists(sibling_marker):
                        return True
                else:
                    try:
                        st_resp = requests.get(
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
                        return True
                    except Exception:
                        return True
            try:
                o_sh = retry_call(lambda: gc_gate.open_by_key(target_sid), max_retries=3, delay=2)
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

        if preceding_ids:
            preceding_ready = wait_for_preceding_sheets_populated(
                sheet_num=cur_sheet_num,
                preceding_sheet_ids=preceding_ids,
                read_row_count_fn=_read_precrawl_sheet_count,
                max_wait_sec=float(os.getenv("INGESTION_STAGGER_MAX_WAIT_SEC", str(2700 * (cur_sheet_num - 1)))),
                poll_interval_sec=float(os.getenv("INGESTION_STAGGER_POLL_SEC", "35")),
                is_stale_fn=_is_precrawl_preceding_stale,
            )
            if not preceding_ready:
                logger.error(
                    f"🚨 [Strict Hard Abort] Sheet {cur_sheet_num}: preceding sheet(s) failed to populate! "
                    "Aborting load_precrawl_to_sheet with 0 rows (Daily Guardian will auto-retry)."
                )
                return 0

    try:
        exclude_set.update(load_or_sheet_domains(gc=gc_gate, raise_on_error=True))
    except Exception as ore:
        logger.error(f"🚨 [Fail-Closed] Could not read OR Engine domains before pre-crawl load: {ore}. Aborting.")
        return 0

    for other_s in FLEET_TARGET_SHEETS:
        if other_s.get("id") == sheet_id:
            continue
        try:
            osh = retry_call(lambda sid=other_s["id"]: gc_gate.open_by_key(sid), max_retries=4, delay=2)
            try:
                ows = osh.worksheet(get_sheet_str("CF_EXTRACTING_SHEET_NAME"))
            except Exception:
                ows = osh.get_worksheet(0)
            for d_val in retry_call(lambda: ows.col_values(1), max_retries=4, delay=2)[2:]:
                if d_val and d_val.strip():
                    exclude_set.add(d_val.strip().lower())
        except Exception as oe:
            logger.error(f"🚨 [Fail-Closed] Could not read peer sheet {other_s.get('name')} for pre-load dedup: {oe}. Aborting.")
            return 0

    non_historical_rows = []
    seen_in_csv: Set[str] = set()
    historical_purged = 0
    for r in rows_to_load:
        dom_k = r[0].strip().lower() if r and r[0] else ""
        if not dom_k or dom_k in seen_in_csv or dom_k in exclude_set:
            historical_purged += 1
            continue
        seen_in_csv.add(dom_k)
        non_historical_rows.append(r)

    # 2. Live Platform Leak & Published Status Validation Gate
    from fwd_engine.ingestion.domain_filter_validator import batch_validate_domains
    candidate_doms = [r[0].strip().lower() for r in non_historical_rows if r and r[0] and r[0].strip()]
    val_map = {}
    if candidate_doms:
        logger.info(f"🛡️ [Pre-Load Gatekeeper] Validating {len(candidate_doms)} remaining candidate domains via batch_validate_domains...")
        val_map = batch_validate_domains(candidate_doms)

    clean_rows = []
    leak_purged = 0
    for r in non_historical_rows:
        dom = r[0].strip().lower() if r and r[0] else ""
        is_leak, reason = val_map.get(dom, (False, ""))
        if is_leak:
            leak_purged += 1
            logger.info(f"🚨 [Pre-Load Gatekeeper] Purged leaked domain '{dom}' (Reason: {reason})")
        else:
            clean_rows.append(r)

    if leak_purged > 0:
        logger.warning(f"🚨 [Pre-Load Gatekeeper] Purged {leak_purged} leaked/published/sameAs domains during pre-load gate!")

    rows_to_load = clean_rows
    if not rows_to_load:
        logger.critical(f"🚨 [Pre-Load Gatekeeper] ALL staged rows in {csv_path} were purged (0 clean domains remain)!")
        return 0

    total_rows = len(rows_to_load)
    logger.info(f"✅ [Pre-Load Gatekeeper] Validation complete: {total_rows} clean domains approved for sheet loading (Purged: {historical_purged} 7d duplicates, {leak_purged} leaks).")
    use_csv_only = is_csv_only_mode(sheet_dir)

    if not use_csv_only:
        try:
            gc = get_gspread_client()
            sh = retry_call(lambda: gc.open_by_key(sheet_id), max_retries=3, delay=2)
            tab_name = get_sheet_str("CF_EXTRACTING_SHEET_NAME")
            try:
                ws = retry_call(lambda: sh.worksheet(tab_name), max_retries=2, delay=1)
            except Exception:
                ws = retry_call(lambda: sh.get_worksheet(0), max_retries=2, delay=1)

            # Auto-migrate 49/57/64/67-col sheet to 62-col A..BJ before clearing/loading
            import asyncio
            from fwd_engine.core.schema_constants import TOTAL_SCHEMA_COLUMNS, ensure_operations_62col_schema
            try:
                asyncio.run(ensure_operations_62col_schema(ws))
            except Exception as mig_err:
                logger.warning(f"62-col schema check warning in advance_precrawl: {mig_err}")

            # 1. Clear old data from Row 3
            last_row = ws.row_count
            if last_row > 2:
                logger.info(f"Clearing old rows from Row 3 to Row {last_row} in {tab_name}...")
                retry_call(lambda: ws.batch_clear([f"A3:BJ{last_row}"]), max_retries=3, delay=2)

            # 2. Ensure sheet has enough rows
            needed_total_rows = 2 + total_rows
            if ws.row_count < needed_total_rows:
                add_cnt = needed_total_rows - ws.row_count + 100
                logger.info(f"Expanding worksheet by {add_cnt} rows...")
                retry_call(lambda: ws.add_rows(add_cnt), max_retries=3, delay=2)

            # 3. Write in chunks (higher retry budget for 60s GSheet 429 bursts)
            logger.info(f"Writing {total_rows} rows in chunks of {chunk_size}...")
            for i in range(0, total_rows, chunk_size):
                chunk = rows_to_load[i : i + chunk_size]
                start_r = 3 + i
                end_r = 2 + i + len(chunk)
                range_name = f"A{start_r}:BJ{end_r}"
                retry_call(lambda rn=range_name, ch=chunk: ws.update(range_name=rn, values=ch, value_input_option="USER_ENTERED"), max_retries=8, delay=2)
                logger.info(f"  Written chunk {i + len(chunk)}/{total_rows} ({range_name})")
                time.sleep(1.0)

        except Exception as gsheet_err:
            from fwd_engine.reporting.gsheet_circuit_breaker import is_doc_too_large_error
            if is_doc_too_large_error(gsheet_err):
                logger.critical(
                    f"🚨 Google Sheet doc-too-large limit hit for {folder} ({gsheet_err})! Switching to CSV-only mode."
                )
                use_csv_only = True
                set_csv_only_mode(sheet_dir, True)
            else:
                logger.error(f"❌ Transient Google Sheet error during pre-crawl load for {folder}: {gsheet_err}; aborting for retry.")
                return 0

    # Always atomically persist local_sheet.csv in BOTH normal & CSV-only modes!
    import tempfile as _tempfile
    local_sheet_csv = os.path.join(sheet_dir, "local_sheet.csv")
    fd_l, tmp_l = _tempfile.mkstemp(dir=sheet_dir, prefix=".local_sheet_tmp_")
    try:
        with os.fdopen(fd_l, "w", encoding="utf-8", newline="") as f_out:
            writer = csv.writer(f_out)
            writer.writerows(rows_to_load)
        os.replace(tmp_l, local_sheet_csv)
    except Exception:
        if os.path.exists(tmp_l):
            try:
                os.remove(tmp_l)
            except OSError:
                pass
        if use_csv_only:
            raise

    # 4. Record loaded domains in DailyProcessedRegistry and archive pre-crawl CSV + clear stale artifacts
    try:
        loaded_doms = [r[0].strip().lower() for r in rows_to_load if r and r[0]]
        if loaded_doms:
            registry.record_daily_processed(loaded_doms)
    except Exception as rpe:
        logger.warning(f"Could not record loaded pre-crawl domains in daily registry: {rpe}")

    for stale_path in (
        os.path.join(sheet_dir, "staged_domains.json"),
        get_precrawl_meta_path(sheet_dir),
        os.path.join(sheet_dir, "next_day_precrawl_cache.csv"),
        os.path.join(sheet_dir, "next_day_precrawl_cache.sqlite3"),
        os.path.join(sheet_dir, "next_day_precrawl_cache.sqlite3-wal"),
        os.path.join(sheet_dir, "next_day_precrawl_cache.sqlite3-shm"),
    ):
        if os.path.exists(stale_path):
            try:
                os.remove(stale_path)
            except OSError:
                pass

    cache_dir = os.path.join(sheet_dir, "Logs", "Cache")
    os.makedirs(cache_dir, exist_ok=True)
    date_str = get_now_ist().strftime("%Y-%m-%d")
    mode_suffix = "_csv_mode" if use_csv_only else ""
    archive_path = os.path.join(cache_dir, f"pre_crawl_loaded_{date_str}{mode_suffix}.csv")
    try:
        os.replace(csv_path, archive_path)
        logger.info(f"Archived loaded pre-crawl CSV to {archive_path}")
    except Exception as e:
        logger.warning(f"Could not archive {csv_path}: {e}")

    try:
        _ist_done = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
        _logs_d = os.path.join(sheet_dir, "Logs")
        os.makedirs(_logs_d, exist_ok=True)
        with open(os.path.join(_logs_d, f".ingested_{_ist_done.strftime('%Y-%m-%d')}.done"), "w", encoding="utf-8") as _mf:
            _mf.write(f"precrawl_count={total_rows},at={_ist_done.strftime('%Y-%m-%d %H:%M:%S IST')}\n")
    except Exception:
        pass

    logger.info(f"✅ Successfully loaded/staged {total_rows} pre-crawled domains for {folder} (CSV-Only: {use_csv_only})!")
    return total_rows

async def run_job_generation_for_sheet(sheet_num: int) -> int:
    """Isolated entry point to generate/resume TC Job IDs for a sheet's staged CSV."""
    target = next((s for s in TARGET_SHEETS if s["num"] == int(sheet_num)), None)
    if not target:
        logger.error(f"Unknown sheet_num={sheet_num} for --generate-jobs-only")
        return 0
    folder = target["folder"]
    csv_path = get_precrawl_csv_path(folder)
    if not os.path.exists(csv_path):
        logger.warning(f"No pre-crawl CSV at {csv_path} for --generate-jobs-only")
        return 0
    with open(csv_path, "r", encoding="utf-8", errors="replace") as cf:
        rows = list(csv.reader(cf))
    if not rows:
        return 0
    logger.info(f"🚀 [Isolated TC Job Gen] Generating Job IDs for {len(rows)} rows in {folder}...")
    rows_with_jobs = await generate_job_ids_for_rows(rows, concurrency=25, save_folder=folder)
    save_precrawl_to_csv(folder, rows_with_jobs)
    logger.info(f"🏆 [Isolated TC Job Gen] Completed {len(rows_with_jobs)} rows for {folder}.")
    return len(rows_with_jobs)


async def run_generate_jobs_for_sheets(sheet_nums: List[int]) -> Dict[int, int]:
    """
    Runs TC Job ID generation sequentially for one or more local desktop sheets inside
    ONE single isolated subprocess (e.g. `1,2` on 5080 or `3,4` on 5321), preventing
    two concurrent `precrawl_jobs` subprocesses from thrashing 2-core Pentium desktops.
    """
    results: Dict[int, int] = {}
    for raw_n in sheet_nums:
        s_num = int(raw_n)
        try:
            results[s_num] = await run_job_generation_for_sheet(s_num)
        except Exception as exc:
            logger.error(f"❌ [Sequential Desktop TC Job Gen] Failed for Sheet {s_num}: {exc}")
            results[s_num] = 0
    return results


if __name__ == "__main__":
    if len(sys.argv) >= 3 and sys.argv[1] == "--generate-jobs-only" and sys.argv[2].isdigit():
        target_num = int(sys.argv[2])
        asyncio.run(run_job_generation_for_sheet(target_num))
        sys.exit(0)

    budget = None
    sheet_num = None
    if len(sys.argv) > 1 and sys.argv[1].isdigit():
        budget = int(sys.argv[1])
    if len(sys.argv) > 2 and sys.argv[2].isdigit():
        sheet_num = int(sys.argv[2])

    if sheet_num:
        target = [s for s in TARGET_SHEETS if s["num"] == sheet_num][0]
        clean_old_storage(resolve_runtime_root(BASE_DIR), retention_days=7)
        asyncio.run(run_precrawl_for_sheet(target, budget=budget))
    else:
        asyncio.run(run_full_advance_precrawl(budget_per_sheet=budget))

