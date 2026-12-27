#!/usr/bin/env python3
"""
Discovery Engine - Fleet Pre-Crawl Orchestrator & Peer Coordinator
Coordinates cross-sheet domain fetching in a rapid sequential relay (Sheets 1 -> 2 -> 3 -> 4),
decoupling fast domain reservation (~2 mins total) from parallel background Tech Crawler Job ID generation.
"""

import os
import sys
import json
import time
import socket
import logging
import asyncio
import subprocess
from datetime import datetime, timezone, timedelta
from typing import Dict, List, Set, Optional, Any, Tuple, Iterable
import httpx
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

load_dotenv(os.path.join(BASE_DIR, ".env"))

from fwd_engine.ingestion.advance_precrawl import (
    TARGET_SHEETS,
    initialize_fleet_exclusion_pool,
    fetch_domains_for_sheet,
    fetch_domains_for_desktop_pair,
    generate_job_ids_for_rows,
    save_precrawl_to_csv
)
from fwd_engine.core.local_cache import is_pid_alive
from fwd_engine.core.paths import resolve_runtime_root, resolve_sheet_dir

logger = logging.getLogger("FleetOrchestrator")
_BG_TC_TASKS: Set[asyncio.Task] = set()
_SHEET_JOB_LOCKS: Dict[int, asyncio.Lock] = {}
_RELAY_LOCK: Optional[asyncio.Lock] = None
IST_TZ = timezone(timedelta(hours=5, minutes=30))


def _get_relay_lock() -> asyncio.Lock:
    global _RELAY_LOCK
    if _RELAY_LOCK is None:
        _RELAY_LOCK = asyncio.Lock()
    return _RELAY_LOCK


def is_post_resume_precrawl_window(now_ist: datetime, sheet_num: int = 1) -> bool:
    """
    Returns True when `now_ist` is inside the valid Post-Resume Advance Pre-Crawl window
    for coordinator `sheet_num`:
      - Sheet 1 (Primary Coordinator): 00:10 IST -> 22:29 IST
      - Sheet 3 (HA Fallback Coordinator): 00:40 IST -> 22:29 IST (30-min head start for Sheet 1)
      - Sheets 2 & 4: never act as automatic pre-crawl coordinators (False)
      - 00:00 -> 00:09 IST: blocked (midnight rollover / sheet clear & cache rotation)
      - 22:30 -> 23:59 IST: blocked (nightly TC-gen / scrape / prediction cutoffs)
    """
    s_num = int(sheet_num)
    if s_num not in (1, 3):
        return False
    dt_ist = now_ist.astimezone(IST_TZ) if now_ist.tzinfo is not None else now_ist.replace(tzinfo=IST_TZ)
    mins_since_midnight = dt_ist.hour * 60 + dt_ist.minute
    earliest_min = 10 if s_num == 1 else 40  # 00:10 IST for Sheet 1, 00:40 IST for Sheet 3 HA
    latest_exclusive_min = 22 * 60 + 30      # 22:30 IST hard cutoff
    return earliest_min <= mins_since_midnight < latest_exclusive_min


def evaluate_fleet_engines_ready_for_precrawl(
    statuses_by_sheet: Dict[int, Optional[Dict[str, Any]]],
    today_iso: str,
    sheet_nums: Iterable[int] = (1, 2, 3, 4),
) -> Tuple[bool, str]:
    """
    Pure gate verifying that ALL required FWD engines (`sheet_nums`) have loaded
    and resumed today's (`today_iso`, YYYY-MM-DD IST) processing before launching
    tomorrow's advance pre-crawl relay:
      1. Every sheet returned a valid status dict.
      2. No sheet is currently executing `clear_and_fetch`.
      3. Every sheet is actively running (`status == "running"` or `active == True`)
         or already completed today (`status == "succeeded"`).
      4. Every sheet has > 0 loaded domains (`progress_total > 0`).
      5. Every sheet reflects `today_iso` via `ingested_date_ist` or `run_date_ist`
         so stale yesterday snapshots during rollover cannot prematurely trigger prefetch.
    """
    target_date = str(today_iso or "").strip()
    for n in sheet_nums:
        st = statuses_by_sheet.get(int(n))
        if not isinstance(st, dict):
            return False, f"sheet_{n}_unreachable"

        cur_task = str(st.get("current_task") or "").strip().lower()
        if cur_task == "clear_and_fetch":
            return False, f"sheet_{n}_clear_and_fetch_in_progress"

        status_str = str(st.get("status") or "").strip().lower()
        phase_str = str(st.get("phase") or "").strip().lower()
        is_active = bool(st.get("active"))
        is_completed_idle = (status_str == "idle" and phase_str == "completed")
        if not (status_str in ("running", "succeeded") or is_active or is_completed_idle):
            return False, f"sheet_{n}_not_running({status_str or 'unknown'})"

        try:
            total_rows = int(st.get("progress_total") or 0)
        except Exception:
            total_rows = 0
        if total_rows <= 0:
            return False, f"sheet_{n}_zero_rows_loaded"

        ing_d = str(st.get("ingested_date_ist") or "").strip()
        run_d = str(st.get("run_date_ist") or "").strip()
        if target_date and ing_d != target_date and run_d != target_date:
            return False, f"sheet_{n}_stale_date(ing={ing_d or 'none'},run={run_d or 'none'},want={target_date})"

    return True, "all_fleet_engines_running_today"


async def is_primary_precrawl_in_progress(
    primary_sheet_num: int = 1,
    sheet_nums: Tuple[int, ...] = (1, 2, 3, 4),
) -> bool:
    """
    Fail-closed fleet-wide check: returns True if primary coordinator has `relay_in_progress=True`,
    any sheet has `status in ("running", "queued")`, OR if the primary coordinator (`primary_sheet_num`)
    cannot be confirmed idle across 3 retries (30s timeout) so Sheet 3 HA never collides during a slow
    Cloudflare/CPU stall!
    """
    targets = tuple(dict.fromkeys([int(primary_sheet_num)] + [int(n) for n in sheet_nums]))

    async def _probe(client: httpx.AsyncClient, s_num: int) -> bool:
        url = f"{get_node_url(s_num)}/fleet/stage-status"
        for attempt in range(1, 4):
            try:
                resp = await client.get(url, headers=get_auth_headers())
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict):
                        if bool(data.get("relay_in_progress")):
                            return True
                        if str(data.get("status") or "").strip().lower() in ("running", "queued"):
                            return True
                        return False
            except Exception as exc:
                logger.debug(f"Could not check Sheet {s_num} stage-status (attempt {attempt}/3): {exc}")
            if attempt < 3:
                await asyncio.sleep(2.0 * attempt)
        # Fail-closed on primary coordinator: if unreachable/timed-out, treat as busy rather than colliding!
        if s_num == int(primary_sheet_num):
            logger.warning(f"🛡️ [Fail-Closed] Primary Sheet {s_num} stage-status unreachable after 3 tries; treating as busy.")
            return True
        return False

    async with httpx.AsyncClient(timeout=30.0, verify=False) as client:
        checks = await asyncio.gather(*(_probe(client, n) for n in targets))
    return any(checks)


def evaluate_fleet_staged_health(
    staged_by_sheet: Dict[int, Optional[Dict[str, Any]]],
    today_iso: str,
    sheet_nums: Iterable[int] = (1, 2, 3, 4),
    running_exclusions: Optional[Set[str]] = None,
) -> Tuple[bool, List[int], Dict[int, Set[str]], int]:
    """
    Evaluates fleet-wide staged pre-crawl health strictly in sequence 1 -> 2 -> 3 -> 4:
      - Sheet N is verified unique iff:
          1. `staged_date_ist == today_iso` and it has > 0 staged domains,
          2. `internal_duplicates == 0` (unique within itself),
          3. 0 overlap with `running_exclusions` (currently running today/OR domains, if supplied),
          4. 0 overlap with all earlier verified sheets `1..N-1`.
      - Returns `(all_healthy, sheets_needing_stage, clean_domains_by_sheet, total_overlaps)`.
    """
    target_date = str(today_iso or "").strip()
    running_set = {str(d).strip().lower() for d in (running_exclusions or set()) if d}
    needed: List[int] = []
    clean_map: Dict[int, Set[str]] = {}
    seen_cumulative: Set[str] = set()
    total_overlaps = 0

    for n in sheet_nums:
        s_num = int(n)
        info = staged_by_sheet.get(s_num)
        if not isinstance(info, dict):
            needed.append(s_num)
            continue
        staged_date = str(info.get("staged_date_ist") or "").strip()
        raw_doms = info.get("domains") or []
        dom_set = {str(d).strip().lower() for d in raw_doms if d and str(d).strip()}
        try:
            internal_dups = max(0, int(info.get("internal_duplicates") or 0))
        except Exception:
            internal_dups = 0
        if not dom_set or (target_date and staged_date != target_date):
            needed.append(s_num)
            continue
        if internal_dups > 0:
            total_overlaps += internal_dups
            needed.append(s_num)
            continue
        run_overlap = dom_set & running_set if running_set else set()
        if run_overlap:
            total_overlaps += len(run_overlap)
            needed.append(s_num)
            continue
        cross_overlap = dom_set & seen_cumulative
        if cross_overlap:
            total_overlaps += len(cross_overlap)
            needed.append(s_num)
            continue
        clean_map[s_num] = dom_set
        seen_cumulative.update(dom_set)

    return (len(needed) == 0 and total_overlaps == 0), needed, clean_map, total_overlaps


async def audit_fleet_staged_health(
    today_iso: Optional[str] = None,
    sheet_nums: Tuple[int, ...] = (1, 2, 3, 4),
    running_exclusions: Optional[Set[str]] = None,
) -> Tuple[bool, List[int], Dict[int, Set[str]], int]:
    """Concurrently audits `/fleet/staged-domains` across all 4 sheets for completeness & 0 overlaps."""
    target_date = (today_iso or datetime.now(IST_TZ).strftime("%Y-%m-%d")).strip()
    staged_by_sheet: Dict[int, Optional[Dict[str, Any]]] = {}

    async def _fetch_staged(client: httpx.AsyncClient, s_num: int) -> Tuple[int, Optional[Dict[str, Any]]]:
        url = f"{get_node_url(s_num)}/fleet/staged-domains"
        for attempt in range(1, 4):
            try:
                resp = await client.get(url, headers=get_auth_headers())
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict):
                        return s_num, data
            except Exception as exc:
                logger.debug(f"Staged health audit poll failed for Sheet {s_num} (attempt {attempt}/3, {url}): {exc}")
            if attempt < 3:
                await asyncio.sleep(2.0 * attempt)
        return s_num, None

    async with httpx.AsyncClient(timeout=45.0, verify=False) as client:
        results = await asyncio.gather(*(_fetch_staged(client, int(n)) for n in sheet_nums))
    for s_num, info in results:
        staged_by_sheet[s_num] = info

    return evaluate_fleet_staged_health(
        staged_by_sheet,
        target_date,
        sheet_nums=sheet_nums,
        running_exclusions=running_exclusions,
    )


def can_sheet_start_staging_now(
    sheet_num: int,
    peer_stage_statuses: Dict[int, Optional[Dict[str, Any]]],
    sheet_nums: Iterable[int] = (1, 2, 3, 4),
) -> Tuple[bool, str]:
    """
    Fail-closed fleet-wide mutual-exclusion rule ensuring AT MOST ONE sheet fetches at any time:
      - If ANY peer's status is `None` (unreachable/timeout), FAIL CLOSED (`False`, wait!) so
        a slow Cloudflare/CPU blip NEVER allows two sheets to fetch concurrently.
      - If ANY other sheet is currently `running`, wait (`False`).
      - Deterministic tie-breaker: if ANY lower-numbered sheet (`other < sheet_num`) is
        `queued` or `running`, wait (`False`) so lower sheets always go first (`1 -> 2 -> 3 -> 4`).
    """
    me = int(sheet_num)
    for n in sheet_nums:
        other = int(n)
        if other == me:
            continue
        info = peer_stage_statuses.get(other)
        if not isinstance(info, dict):
            return False, f"sheet_{other}_unreachable"
        st = str(info.get("status") or "").strip().lower()
        if st == "running":
            return False, f"sheet_{other}_running"
        if other < me and st == "queued":
            return False, f"sheet_{other}_queued_ahead"
    return True, "clear"


async def wait_for_fleet_stage_turn(
    sheet_num: int,
    sheet_nums: Tuple[int, ...] = (1, 2, 3, 4),
    max_wait_sec: float = 7200.0,
    poll_interval_sec: float = 15.0,
) -> bool:
    """Blocks until no other sheet across the fleet is actively fetching/staging (fail-closed, 120m ceiling)."""
    me = int(sheet_num)
    others = [int(n) for n in sheet_nums if int(n) != me]
    eff_max_wait = float(os.getenv("PRECRAWL_STAGE_TURN_MAX_WAIT_SEC", str(max_wait_sec)))
    deadline = time.time() + eff_max_wait
    while time.time() < deadline:
        peer_states: Dict[int, Optional[Dict[str, Any]]] = {}

        async def _check(client: httpx.AsyncClient, n: int) -> Tuple[int, Optional[Dict[str, Any]]]:
            for attempt in range(1, 4):
                try:
                    resp = await client.get(f"{get_node_url(n)}/fleet/stage-status", headers=get_auth_headers())
                    if resp.status_code == 200:
                        data = resp.json()
                        if isinstance(data, dict):
                            return n, data
                except Exception:
                    pass
                if attempt < 3:
                    await asyncio.sleep(2.0 * attempt)
            return n, None

        async with httpx.AsyncClient(timeout=30.0, verify=False) as client:
            res = await asyncio.gather(*(_check(client, n) for n in others))
        for n, data in res:
            peer_states[n] = data

        can_go, reason = can_sheet_start_staging_now(me, peer_states, sheet_nums=sheet_nums)
        if can_go:
            return True
        logger.info(f"⏳ [Strict Serial Pre-Crawl] Sheet {me} waiting for fleet turn ({reason})...")
        await asyncio.sleep(poll_interval_sec)
    logger.error(f"🚨 [Strict Serial Pre-Crawl] Sheet {me} timed out after {eff_max_wait:.0f}s waiting for fleet turn; aborting (fail-closed)!")
    return False


async def are_all_fleet_engines_running_today(
    today_iso: Optional[str] = None,
    sheet_nums: Tuple[int, ...] = (1, 2, 3, 4),
    local_status_overrides: Optional[Dict[int, Dict[str, Any]]] = None,
) -> Tuple[bool, str]:
    """
    Concurrently polls `/discovery/status` across Sheets 1..4 (30s timeout, 3 retries)
    and returns `(ready, reason)` from `evaluate_fleet_engines_ready_for_precrawl()`.
    """
    target_date = (today_iso or datetime.now(IST_TZ).strftime("%Y-%m-%d")).strip()
    overrides = local_status_overrides or {}
    statuses: Dict[int, Optional[Dict[str, Any]]] = {}

    async def _fetch_one(client: httpx.AsyncClient, s_num: int) -> Tuple[int, Optional[Dict[str, Any]]]:
        if s_num in overrides and isinstance(overrides[s_num], dict):
            return s_num, overrides[s_num]
        url = f"{get_node_url(s_num)}/discovery/status"
        for attempt in range(1, 4):
            try:
                resp = await client.get(url, headers=get_auth_headers())
                if resp.status_code == 200:
                    data = resp.json()
                    if isinstance(data, dict):
                        return s_num, data
                logger.debug(f"Post-resume status poll for Sheet {s_num} HTTP {resp.status_code} (attempt {attempt}/3)")
            except Exception as exc:
                logger.debug(f"Post-resume status poll for Sheet {s_num} failed (attempt {attempt}/3, {url}): {exc}")
            if attempt < 3:
                await asyncio.sleep(2.0 * attempt)
        return s_num, None

    async with httpx.AsyncClient(timeout=30.0, verify=False) as client:
        results = await asyncio.gather(*(_fetch_one(client, int(n)) for n in sheet_nums))
    for s_num, st in results:
        statuses[s_num] = st

    return evaluate_fleet_engines_ready_for_precrawl(statuses, target_date, sheet_nums=sheet_nums)


PROD_FLEET_SHEET_NUMS: Tuple[int, ...] = (1, 2, 3, 4)
DESKTOP_COORDINATOR_GROUPS: Tuple[Tuple[int, Tuple[int, ...]], ...] = (
    (1, (1, 2)),
    (3, (3, 4)),
)


def group_sheets_by_desktop_batches(sheets_needing_stage: List[int]) -> List[Tuple[int, List[int]]]:
    """
    Groups missing/overlapping sheets into Desktop-Level Combined Pre-Crawl batches (Option A):
      - Both `[1, 2]` needed -> `(1, [1, 2])` (1 combined fetch on Desktop-5080 using 8 host tokens).
      - Only `[2]` needed (S1 clean) -> `(2, [2])` (partial single-sheet self-heal; preserves S1).
      - Both `[3, 4]` needed -> `(3, [3, 4])` (1 combined fetch on Desktop-5321 using 8 host tokens).
      - Only `[4]` needed (S3 clean) -> `(4, [4])` (partial single-sheet self-heal; preserves S3).
    """
    needed_set = {int(n) for n in (sheets_needing_stage or [])}
    if not needed_set:
        return []
    batches: List[Tuple[int, List[int]]] = []
    handled: Set[int] = set()
    for coord_sheet, members in DESKTOP_COORDINATOR_GROUPS:
        present = [m for m in members if m in needed_set]
        if not present:
            continue
        if len(present) == len(members):
            batches.append((coord_sheet, present))
        else:
            for single_s in present:
                batches.append((single_s, [single_s]))
        handled.update(present)
    for leftover in sorted(needed_set - handled):
        batches.append((leftover, [leftover]))
    return batches


def _get_sheet_job_lock(sheet_num: int) -> asyncio.Lock:
    lock = _SHEET_JOB_LOCKS.get(sheet_num)
    if lock is None:
        lock = asyncio.Lock()
        _SHEET_JOB_LOCKS[sheet_num] = lock
    return lock

def build_fleet_nodes() -> Dict[int, Dict[str, Any]]:
    from fwd_engine.core.key_manager import get_fleet_sheet_count
    from fwd_engine.core.sheet_registry import get_main_sheet_id, get_sheet_id
    fleet_count = get_fleet_sheet_count()
    fleet_domain = os.getenv("FLEET_DOMAIN", "").strip()
    defaults = {
        1: {"name": "Sheet 1 (FWD Engine 1)", "port": 8769, "host": f"5080-sheet1.{fleet_domain}", "folder": "runtime/sheet1", "id": get_main_sheet_id(1)},
        2: {"name": "Sheet 2 (FWD Engine 2)", "port": 8770, "host": f"5080-sheet2.{fleet_domain}", "folder": "runtime/sheet2", "id": get_main_sheet_id(2)},
        3: {"name": "Sheet 3 (FWD Engine 3)", "port": 8771, "host": f"5321-sheet3.{fleet_domain}", "folder": "runtime/sheet3", "id": get_main_sheet_id(3)},
        4: {"name": "Sheet 4 (FWD Engine 4)", "port": 8772, "host": f"5321-sheet4.{fleet_domain}", "folder": "runtime/sheet4", "id": get_main_sheet_id(4)},
        5: {"name": "Testing Fleet Sheet 1", "port": 8769, "host": f"vishnu-sheet1.{fleet_domain}", "folder": "runtime/sheet1", "id": ""},
    }
    nodes: Dict[int, Dict[str, Any]] = {}
    for num in range(1, max(fleet_count, 4) + 1):
        if num in defaults:
            d = defaults[num]
            env_port = os.getenv(f"SHEET{num}_PORT", "").strip()
            env_host = os.getenv(f"SHEET{num}_HOST", "").strip()
            nodes[num] = {
                "name": d["name"],
                "port": int(env_port) if env_port.isdigit() else d["port"],
                "host": env_host or d["host"],
                "folder": d["folder"],
                "id": d["id"],
            }
    # Include Node 5 (Testing Fleet) in directory for relay signaling and peer lookup
    d5 = defaults[5]
    env_port5 = os.getenv("SHEET5_PORT", "").strip()
    env_host5 = os.getenv("SHEET5_HOST", "").strip()
    nodes[5] = {
        "name": d5["name"],
        "port": int(env_port5) if env_port5.isdigit() else d5["port"],
        "host": env_host5 or d5["host"],
        "folder": d5["folder"],
        "id": d5["id"],
    }
    return nodes


FLEET_NODES = build_fleet_nodes()

def get_auth_headers() -> Dict[str, str]:
    token = os.getenv("SERVICE_AUTH_TOKEN", "")
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    cf_id = os.getenv("CF_ACCESS_CLIENT_ID", "").strip()
    cf_secret = os.getenv("CF_ACCESS_CLIENT_SECRET", "").strip()
    if cf_id and cf_secret:
        headers["CF-Access-Client-Id"] = cf_id
        headers["CF-Access-Client-Secret"] = cf_secret
    return headers

def is_node_local(sheet_num: int) -> bool:
    if os.getenv("FWD_LOCAL_ALL_SHEETS", "").strip().lower() in ("1", "true", "yes") and int(sheet_num) in (1, 2, 3, 4):
        return True
    from fwd_engine.core.key_manager import get_local_fleet_sheets, resolve_host_identity
    hostname = socket.gethostname().lower()
    fleet_host_id = os.getenv("FLEET_HOST_ID", "").strip().lower()
    fleet_role = os.getenv("FLEET_ROLE", "").strip().lower()
    if sheet_num == 5:
        return fleet_role == "nim" or "9048" in hostname or "048" in hostname
    if len(FLEET_NODES) == 1 and sheet_num in FLEET_NODES:
        if fleet_host_id and (fleet_host_id in hostname or fleet_host_id.lstrip("9") in hostname):
            return True
        if "048" in hostname or "9048" in hostname:
            return True
    ident = resolve_host_identity()
    if ident in ("Desktop-5080", "Desktop-5321"):
        return sheet_num in get_local_fleet_sheets()
    return ("508" in hostname and sheet_num in (1, 2)) or ("532" in hostname and sheet_num in (3, 4))

def get_node_url(sheet_num: int) -> str:
    node = FLEET_NODES.get(sheet_num)
    if not node:
        raise ValueError(f"Unknown sheet num: {sheet_num}")
    if is_node_local(sheet_num):
        return f"http://127.0.0.1:{node['port']}"
    return f"https://{node['host']}"

async def get_peer_staged_domains(peer_sheet_nums: Optional[List[int]] = None, check_local_disk: bool = True) -> Set[str]:
    """
    Queries peer sheet supervisor endpoints to get all domains currently claimed or staged.
    Also checks local filesystem files if check_local_disk is True.
    """
    targets = peer_sheet_nums or [1, 2, 3, 4]
    combined_domains = set()

    # 1. Local filesystem check (only for sheets local to this machine, offloaded to thread)
    def _read_local_disk_domains() -> Set[str]:
        found: Set[str] = set()
        for num in targets:
            if is_node_local(num):
                folder = FLEET_NODES.get(num, {}).get("folder")
                if folder:
                    s_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
                    staged_json = os.path.join(s_dir, "staged_domains.json")
                    if os.path.exists(staged_json):
                        try:
                            with open(staged_json, "r", encoding="utf-8") as f:
                                data = json.load(f)
                                if isinstance(data, list):
                                    for d in data:
                                        if d and isinstance(d, str):
                                            found.add(d.strip().lower())
                        except Exception as e:
                            logger.debug(f"Could not read local {staged_json}: {e}")

                    precrawl_csv = os.path.join(s_dir, "next_day_pre_crawl.csv")
                    if os.path.exists(precrawl_csv):
                        try:
                            import csv
                            with open(precrawl_csv, "r", encoding="utf-8") as cf:
                                for row in csv.reader(cf):
                                    if row and row[0].strip():
                                        found.add(row[0].strip().lower())
                        except Exception as e:
                            logger.debug(f"Could not read local {precrawl_csv}: {e}")
        return found

    if check_local_disk:
        combined_domains.update(await asyncio.to_thread(_read_local_disk_domains))

    # 2. REST API queries (45s timeout, 3 retries, fail-closed option)
    async with httpx.AsyncClient(timeout=45.0, verify=False) as client:
        for num in targets:
            url = f"{get_node_url(num)}/fleet/staged-domains"
            for attempt in range(1, 4):
                try:
                    resp = await client.get(url, headers=get_auth_headers())
                    if resp.status_code == 200:
                        payload = resp.json()
                        doms = payload.get("domains", [])
                        for d in doms:
                            if d and isinstance(d, str):
                                combined_domains.add(d.strip().lower())
                        logger.info(f"Loaded {len(doms)} staged domains from peer Sheet {num} ({url})")
                        break
                    logger.warning(f"Peer Sheet {num} staged-domains HTTP {resp.status_code} (attempt {attempt}/3)")
                except Exception as e:
                    logger.warning(f"Peer Sheet {num} staged-domains error (attempt {attempt}/3): {e}")
                if attempt < 3:
                    await asyncio.sleep(2.0 * attempt)

    return combined_domains

def save_staged_domains_json(folder: str, domains: List[str]):
    folder_path = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    os.makedirs(folder_path, exist_ok=True)
    out_path = os.path.join(folder_path, "staged_domains.json")
    try:
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(domains, f, indent=2)
    except Exception as e:
        logger.warning(f"Could not save {out_path}: {e}")

_STAGE_JOBS: Dict[int, Dict[str, Any]] = {}
_BG_STAGE_TASKS: Set[asyncio.Task] = set()


def get_stage_job_status(sheet_num: int) -> Dict[str, Any]:
    """Returns live status of the async fetch-and-stage background task for `sheet_num`."""
    base = dict(_STAGE_JOBS.get(int(sheet_num), {"sheet_num": int(sheet_num), "status": "idle", "domains_staged": 0}))
    base["relay_in_progress"] = bool(_RELAY_LOCK is not None and _RELAY_LOCK.locked())
    return base


async def start_async_fetch_and_stage(
    sheet_num: int,
    exclusions: Optional[Set[str]] = None,
    build_exclusions_in_background: bool = True,
    target_sheets: Optional[List[int]] = None,
) -> Dict[str, Any]:
    """
    Starts single-sheet or desktop-pair (`target_sheets=[1,2]` / `[3,4]`) fetch-and-stage
    in a tracked background task so cross-desktop HTTP POST returns immediately (<50ms,
    `status: queued`) and avoids Cloudflare's 100-second HTTP 524 timeout.
    Enforces strict fleet-wide serial execution (`wait_for_fleet_stage_turn`) BEFORE building
    fresh exclusions and fetching, guaranteeing two desktops never fetch concurrently.
    Callers poll `GET /fleet/stage-status` until `status in ('done', 'failed')`.
    """
    s_num = int(sheet_num)
    eff_targets = sorted({int(n) for n in target_sheets}) if target_sheets else [s_num]
    cur = _STAGE_JOBS.get(s_num)
    if cur and cur.get("status") in ("queued", "running"):
        return dict(cur)

    state = {
        "sheet_num": s_num,
        "target_sheets": eff_targets,
        "status": "queued",
        "domains_staged": 0,
        "domains_staged_by_sheet": {},
        "started_at": time.time(),
        "error": "",
    }
    _STAGE_JOBS[s_num] = state
    excl_copy = set(exclusions or set())

    async def _runner():
        job_lock = _get_sheet_job_lock(s_num)
        async with job_lock:
            try:
                # 1. Fail-closed fleet-wide serial turn gate: ABORT if turn not granted!
                got_turn = await wait_for_fleet_stage_turn(s_num)
                if not got_turn:
                    state["status"] = "failed"
                    state["error"] = "timed_out_waiting_for_fleet_stage_turn"
                    state["finished_at"] = time.time()
                    return
                state["status"] = "running"
                state["started_at"] = time.time()

                # 2. Build FRESH exclusion pool AFTER acquiring exclusive turn
                full_exclusions = set(excl_copy)
                if build_exclusions_in_background:
                    # Exclude self/target_sheets' own stale CSVs so self-heal doesn't self-exclude
                    excl_skip = s_num if len(eff_targets) == 1 else None
                    base_pool = await asyncio.to_thread(initialize_fleet_exclusion_pool, None, excl_skip)
                    full_exclusions.update(base_pool)
                    other_sheets = [s for s in PROD_FLEET_SHEET_NUMS if s not in eff_targets]
                    if other_sheets:
                        peer_doms = await get_peer_staged_domains(other_sheets)
                        full_exclusions.update(peer_doms)

                if len(eff_targets) > 1:
                    split_map = await fetch_and_stage_desktop_pair(eff_targets, full_exclusions)
                    by_sheet = {str(k): len(v) for k, v in split_map.items()}
                    total_staged = sum(len(v) for v in split_map.values())
                    if total_staged <= 0 or any(len(split_map.get(t, [])) <= 0 for t in eff_targets):
                        state["status"] = "failed"
                        state["error"] = f"incomplete_desktop_pair_stage({by_sheet})"
                        state["finished_at"] = time.time()
                        return
                    state["domains_staged"] = total_staged
                    state["domains_staged_by_sheet"] = by_sheet
                    state["status"] = "done"
                    state["finished_at"] = time.time()
                else:
                    rows = await fetch_and_stage_sheet(s_num, full_exclusions)
                    if not rows:
                        state["status"] = "failed"
                        state["error"] = "zero_domains_fetched"
                        state["finished_at"] = time.time()
                        return
                    state["domains_staged"] = len(rows)
                    state["domains_staged_by_sheet"] = {str(s_num): len(rows)}
                    state["status"] = "done"
                    state["finished_at"] = time.time()
            except Exception as exc:
                state["status"] = "failed"
                state["error"] = str(exc)
                state["finished_at"] = time.time()
                logger.error(f"❌ Async fetch-and-stage failed for Sheet {s_num} (targets={eff_targets}): {exc}")

    task = asyncio.create_task(_runner())
    _BG_STAGE_TASKS.add(task)
    task.add_done_callback(_BG_STAGE_TASKS.discard)
    return dict(state)


async def fetch_and_stage_desktop_pair(
    sheet_nums: List[int],
    exclusions: Set[str],
) -> Dict[int, List[List[str]]]:
    """
    Option A Desktop-Level Combined Pre-Crawl:
    Fetches once for all local sheets in `sheet_nums` (e.g. [1,2] on Desktop-5080),
    stratified-splits per payload with verified 0 overlap, and atomically writes BOTH
    sheets' `next_day_pre_crawl.csv`, `.meta.json`, and `staged_domains.json` BEFORE
    returning so the next desktop can start immediately.
    """
    targets = sorted({int(n) for n in sheet_nums})
    logger.info(f"▶ [Desktop Combined Relay] Fetching once for sheets {targets} (Exclusions: {len(exclusions)})...")
    t0 = time.time()
    split_map = await asyncio.to_thread(fetch_domains_for_desktop_pair, targets, exclusions)
    elapsed = time.time() - t0

    if not split_map or any(not split_map.get(n) for n in targets):
        logger.error(
            f"🚨 [Desktop Combined Relay] Incomplete fetch for {targets} in {elapsed:.1f}s; "
            "preserving any prior staged CSVs untouched."
        )
        return {n: [] for n in targets}

    # Strict post-split zero-overlap assertion before writing to disk
    seen_across: Set[str] = set()
    for n in targets:
        doms_n = [r[0].strip().lower() for r in split_map[n] if r and r[0]]
        overlap = seen_across.intersection(doms_n)
        if overlap:
            raise RuntimeError(f"Post-split duplicate overlap detected across desktop pair {targets}: {len(overlap)}")
        seen_across.update(doms_n)

    for n in targets:
        folder = FLEET_NODES[n]["folder"]
        rows_n = split_map[n]
        doms_n = [r[0].strip().lower() for r in rows_n if r and r[0]]
        await asyncio.to_thread(save_staged_domains_json, folder, doms_n)
        await asyncio.to_thread(save_precrawl_to_csv, folder, rows_n)

    logger.info(
        f"✅ [Desktop Combined Relay] Atomically staged sheets {targets} in {elapsed:.1f}s "
        "(" + ", ".join(f"S{n}={len(split_map[n])}" for n in targets) + ")."
    )
    return split_map


async def dispatch_job_generation_for_sheets(sheet_nums: List[int]) -> bool:
    """
    Dispatches strictly ONE sequential TC Job ID generation subprocess per desktop
    (`python -m fwd_engine precrawl-jobs --sheets 1,2`) guarded by a desktop PID lock
    so 2-core Pentium desktops NEVER run 2 concurrent `precrawl_jobs` subprocesses.
    """
    targets = sorted({int(n) for n in (sheet_nums or [])})
    if not targets:
        return False
    if os.getenv("SKIP_PRECRAWL_TC_JOBS", "false").strip().lower() == "true":
        logger.info(
            f"ℹ️ [Desktop TC Job Gen] SKIP_PRECRAWL_TC_JOBS=true; skipping TC Job ID generation for sheets {targets}."
        )
        return False
    rt_root = resolve_runtime_root(BASE_DIR)
    coord_num = targets[0]
    coord_node = FLEET_NODES[coord_num]
    coord_dir = resolve_sheet_dir(coord_node["folder"], root_dir=rt_root)
    os.makedirs(coord_dir, exist_ok=True)

    # Verify at least one target sheet has a staged CSV
    existing_targets = [
        n for n in targets
        if os.path.exists(os.path.join(resolve_sheet_dir(FLEET_NODES[n]["folder"], root_dir=rt_root), "next_day_pre_crawl.csv"))
    ]
    if not existing_targets:
        logger.warning(f"No staged CSV found for desktop TC Job Gen targets={targets}; skipping.")
        return False

    runtime_root = os.path.join(rt_root, "runtime")
    os.makedirs(runtime_root, exist_ok=True)
    pid_file = os.path.join(runtime_root, f".desktop_precrawl_jobs_{coord_num}.pid")
    if os.path.exists(pid_file):
        try:
            with open(pid_file, "r", encoding="utf-8") as pf:
                old_pid = int(pf.read().strip())
            if old_pid > 0 and is_pid_alive(old_pid):
                logger.info(
                    f"ℹ️ [Desktop TC Job Gen] Sequential subprocess PID {old_pid} already active for sheets {existing_targets}; skipping duplicate."
                )
                return False
        except Exception:
            pass

    logs_dir = os.path.join(coord_dir, "Logs")
    os.makedirs(logs_dir, exist_ok=True)
    log_path = os.path.join(logs_dir, "precrawl_jobs.log")
    sheets_arg = ",".join(str(n) for n in existing_targets)
    cmd = [sys.executable, "-m", "fwd_engine", "precrawl-jobs", "--sheets", sheets_arg]
    try:
        log_fh = open(log_path, "a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=BASE_DIR,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            log_fh.close()
        with open(pid_file, "w", encoding="utf-8") as pf:
            pf.write(str(proc.pid))
        if callable(getattr(proc, "wait", None)):
            import threading as _th
            _th.Thread(target=proc.wait, name=f"ReapDesktopPrecrawlJobs-{sheets_arg}", daemon=True).start()
        logger.info(
            f"🚀 [Desktop TC Job Gen] Spawned 1 sequential subprocess PID {proc.pid} for sheets [{sheets_arg}] (log: {log_path})."
        )
        return True
    except Exception as e:
        logger.error(f"❌ Failed spawning sequential desktop TC Job ID subprocess for [{sheets_arg}]: {e}")
        return False


async def fetch_and_stage_sheet(sheet_num: int, exclusions: Set[str]) -> List[List[str]]:
    """
    Fetches domains from Tracxn API for sheet_num, respecting exclusions.
    Refuses to overwrite an existing non-empty next_day_pre_crawl.csv with 0 rows!
    """
    node = FLEET_NODES[sheet_num]
    folder = node["folder"]
    sheet_id = node["id"]
    name = node["name"]

    logger.info(f"▶ [Fetch Relay] Starting domain fetch for {name} (Exclusions: {len(exclusions)})...")
    t0 = time.time()
    rows = await asyncio.to_thread(fetch_domains_for_sheet, sheet_id, None, None, exclusions)
    elapsed = time.time() - t0

    if not rows:
        logger.error(f"🚨 [Fetch Relay] {name} returned 0 rows in {elapsed:.1f}s; preserving any prior staged CSV untouched.")
        return []

    domains = [r[0].strip().lower() for r in rows if r and r[0]]
    await asyncio.to_thread(save_staged_domains_json, folder, domains)
    await asyncio.to_thread(save_precrawl_to_csv, folder, rows)

    logger.info(f"✅ [Fetch Relay] {name} claimed {len(rows)} domains in {elapsed:.1f}s.")
    return rows

async def dispatch_job_generation_task(sheet_num: int, rows: Optional[List[List[str]]] = None) -> bool:
    """
    Dispatches Tech Crawler Job ID generation for `sheet_num` in an ISOLATED SUBPROCESS
    (`python -m fwd_engine.ingestion.advance_precrawl --generate-jobs-only <sheet_num>`) guarded by a PID file
    so heavy DNS/HTTP probing & CSV writes NEVER stall FastAPI/uvicorn's HTTP event loop.
    """
    s_num = int(sheet_num)
    node = FLEET_NODES[s_num]
    folder = node["folder"]
    name = node["name"]
    sheet_dir = resolve_sheet_dir(folder, root_dir=resolve_runtime_root(BASE_DIR))
    os.makedirs(sheet_dir, exist_ok=True)
    csv_path = os.path.join(sheet_dir, "next_day_pre_crawl.csv")
    pid_file = os.path.join(sheet_dir, ".precrawl_jobs.pid")

    # Guard against duplicate concurrent subprocesses for the same sheet
    if os.path.exists(pid_file):
        try:
            with open(pid_file, "r", encoding="utf-8") as pf:
                old_pid = int(pf.read().strip())
            if old_pid > 0 and is_pid_alive(old_pid):
                logger.info(
                    f"ℹ️ [Job ID Generation] Subprocess PID {old_pid} already active for {name}; skipping duplicate dispatch."
                )
                return False
        except Exception:
            pass

    if rows and not os.path.exists(csv_path):
        await asyncio.to_thread(save_precrawl_to_csv, folder, rows)
    if not os.path.exists(csv_path):
        logger.warning(f"No staged CSV at {csv_path} to generate Job IDs for {name}!")
        return False

    logs_dir = os.path.join(sheet_dir, "Logs")
    os.makedirs(logs_dir, exist_ok=True)
    log_path = os.path.join(logs_dir, "precrawl_jobs.log")
    cmd = [sys.executable, "-m", "fwd_engine.ingestion.advance_precrawl", "--generate-jobs-only", str(s_num)]
    try:
        log_fh = open(log_path, "a", encoding="utf-8")
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=BASE_DIR,
                stdout=log_fh,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        finally:
            log_fh.close()
        with open(pid_file, "w", encoding="utf-8") as pf:
            pf.write(str(proc.pid))
        # Reap child exit status in daemon thread so we never leak <defunct> zombies
        if callable(getattr(proc, "wait", None)):
            import threading as _th
            _th.Thread(target=proc.wait, name=f"ReapPrecrawlJobs-S{s_num}", daemon=True).start()
        logger.info(
            f"🚀 [Job ID Generation] Spawned isolated subprocess PID {proc.pid} for {name} (log: {log_path})."
        )
        return True
    except Exception as e:
        logger.error(f"❌ Failed spawning isolated TC Job ID subprocess for {name}: {e}")
        return False

async def orchestrate_fleet_precrawl_relay() -> Dict[str, Any]:
    """
    Master fleet orchestrator:
    1. Initializes fleet exclusion pool (daily processed registry + live Google Sheets).
    2. Sequentially executes domain fetch relay (Sheet 1 -> 2 -> 3 -> 4) across nodes via REST API,
       immediately passing claimed domains to subsequent sheets.
    3. As soon as any sheet completes domain fetch, immediately dispatches its TC Job ID generation
       in the background on that specific host without blocking the relay!
    4. Audits zero cross-sheet duplicate overlap across all 4 production sheets.
    """
    relay_lock = _get_relay_lock()
    if relay_lock.locked():
        logger.info("ℹ️ [Fleet Pre-Crawl Relay] Another relay run is already active on this node; skipping duplicate.")
        return {"status": "already_running", "sheets": {}, "duplicates_across_sheets": 0}

    async with relay_lock:
        return await _orchestrate_fleet_precrawl_relay_impl()


async def _orchestrate_fleet_precrawl_relay_impl() -> Dict[str, Any]:
    logger.info("==================================================================")
    logger.info("🌟 Starting Self-Healing Sequential Fleet Advance Pre-Crawl Relay")
    logger.info("==================================================================")
    t_start = time.time()
    today_iso = datetime.now(IST_TZ).strftime("%Y-%m-%d")

    # 1. Audit current staged health across all 4 sheets: KEEP clean today-staged sheets
    #    with 0 cross-sheet overlap and ONLY heal missing, stale, or overlapping sheets!
    all_healthy, sheets_needing_stage, clean_domains_map, init_overlaps = await audit_fleet_staged_health(today_iso=today_iso)
    exclusions = await asyncio.to_thread(initialize_fleet_exclusion_pool)
    for doms_set in clean_domains_map.values():
        exclusions.update(doms_set)
    initial_exclusions_count = len(exclusions)

    sheet_domains: Dict[int, List[str]] = {
        s_num: sorted(doms_set) for s_num, doms_set in clean_domains_map.items()
    }
    report = {
        "status": "success",
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
        "initial_exclusions": initial_exclusions_count,
        "initial_overlaps_healed": init_overlaps,
        "sheets_preserved": sorted(clean_domains_map.keys()),
        "sheets_targeted": list(sheets_needing_stage),
        "sheets": {},
        "duplicates_across_sheets": 0,
    }
    if all_healthy:
        logger.info("✅ [Fleet Pre-Crawl Relay] All 4 sheets already cleanly staged today with 0 overlaps.")
        for s_num, doms in sheet_domains.items():
            report["sheets"][s_num] = {
                "name": FLEET_NODES[s_num]["name"],
                "domains_claimed": len(doms),
                "unique_domains": len(set(doms)),
                "preserved": True,
            }
        report["total_time_seconds"] = round(time.time() - t_start, 2)
        return report

    logger.info(
        f"🩹 [Fleet Pre-Crawl Relay] Preserving clean sheets {sorted(clean_domains_map.keys())}; "
        f"serially staging missing/overlapping sheets {sheets_needing_stage} (prior overlaps={init_overlaps})."
    )

    unreachable_or_failed_sheets: List[int] = []

    async def _stage_batch(client: httpx.AsyncClient, coord_sheet: int, target_sheets: List[int]) -> None:
        node = FLEET_NODES[coord_sheet]
        s_name = f"Desktop Batch {target_sheets} via {node['name']}" if len(target_sheets) > 1 else node["name"]
        node_url = get_node_url(coord_sheet)

        logger.info(f"▶ [Relay Step] Triggering strict-serial fetch for {s_name} ({node_url})...")
        fetch_url = f"{node_url}/fleet/fetch-and-stage"
        status_url = f"{node_url}/fleet/stage-status"
        t0 = time.time()
        staged_count = 0
        api_success = False
        payload: Dict[str, Any] = {"exclusions": sorted(exclusions), "async_mode": True}
        if len(target_sheets) > 1:
            payload["target_sheets"] = list(target_sheets)
        fetch_resp = None
        for post_attempt in range(1, 4):
            try:
                fetch_resp = await client.post(fetch_url, json=payload, headers=get_auth_headers())
                if fetch_resp.status_code in (200, 202):
                    break
                logger.warning(f"⚠️ {s_name} POST /fleet/fetch-and-stage HTTP {fetch_resp.status_code} (attempt {post_attempt}/3)")
            except Exception as e:
                logger.warning(f"⚠️ Could not reach {s_name} via {fetch_url} (attempt {post_attempt}/3): {e}")
            if post_attempt < 3:
                await asyncio.sleep(3.0 * post_attempt)

        if fetch_resp is not None and fetch_resp.status_code in (200, 202):
            fetch_data = fetch_resp.json()
            if fetch_data.get("status") in ("running", "queued"):
                poll_deadline = time.time() + float(os.getenv("PRECRAWL_RELAY_SHEET_MAX_WAIT_SEC", "5400"))
                consec_errs = 0
                saw_idle_polls = 0
                while time.time() < poll_deadline:
                    await asyncio.sleep(15.0)
                    try:
                        st_resp = await client.get(status_url, headers=get_auth_headers())
                        if st_resp.status_code == 200:
                            consec_errs = 0
                            st_data = st_resp.json()
                            st_val = str(st_data.get("status") or "").strip().lower()
                            if st_val == "done":
                                staged_count = int(st_data.get("domains_staged", 0))
                                api_success = staged_count > 0
                                logger.info(f"✅ {s_name} finished async staging {staged_count} domains in {time.time() - t0:.1f}s.")
                                break
                            if st_val == "failed":
                                logger.error(f"❌ {s_name} async staging failed: {st_data.get('error')}")
                                break
                            if st_val == "idle":
                                saw_idle_polls += 1
                                if saw_idle_polls >= 2:
                                    logger.warning(f"⚠️ {s_name} reset to 'idle' mid-poll (remote restart detected); breaking poll.")
                                    break
                            else:
                                saw_idle_polls = 0
                        else:
                            consec_errs += 1
                            logger.warning(f"⚠️ {s_name} stage-status HTTP {st_resp.status_code} ({consec_errs}/10)")
                    except Exception as poll_err:
                        consec_errs += 1
                        logger.warning(f"⚠️ {s_name} stage-status poll blip ({consec_errs}/10): {poll_err}")
                    if consec_errs >= 10:
                        logger.error(f"❌ {s_name} unreachable across 10 consecutive stage-status polls; aborting step.")
                        break
            else:
                staged_count = int(fetch_data.get("domains_staged", 0))
                api_success = staged_count > 0
                logger.info(f"✅ {s_name} staged {staged_count} domains via API in {time.time() - t0:.1f}s.")

        local_rows_by_sheet: Dict[int, List[List[str]]] = {}
        local_node = is_node_local(coord_sheet)
        if not api_success and local_node:
            if len(target_sheets) > 1:
                local_rows_by_sheet = await fetch_and_stage_desktop_pair(target_sheets, exclusions)
                api_success = all(bool(local_rows_by_sheet.get(t)) for t in target_sheets)
            else:
                rows_single = await fetch_and_stage_sheet(coord_sheet, exclusions)
                local_rows_by_sheet = {coord_sheet: rows_single}
                api_success = bool(rows_single)
        elif not api_success:
            unreachable_or_failed_sheets.extend(target_sheets)
            logger.error(
                f"🚨 Remote {s_name} unavailable/failed; skipping local fallback so CSV is NEVER stranded on wrong desktop "
                "(coordinator will preserve clean sheets and auto-retry in 10 min)."
            )

        if api_success:
            # Option A: immediately dispatch 1 sequential local TC Job Gen subprocess for target_sheets
            gen_url = f"{node_url}/fleet/generate-job-ids"
            gen_dispatched = False
            for g_att in range(1, 4):
                try:
                    gen_resp = await client.post(gen_url, json={"sheets": list(target_sheets)}, headers=get_auth_headers())
                    if gen_resp.status_code == 200:
                        gen_dispatched = True
                        logger.info(f"🚀 Dispatched 1 sequential TC Job ID subprocess via API for sheets {target_sheets}.")
                        break
                except Exception as e:
                    logger.warning(f"Could not dispatch Job ID generation via API on {s_name} (attempt {g_att}/3): {e}")
                if g_att < 3:
                    await asyncio.sleep(2.0 * g_att)

            if not gen_dispatched and local_node:
                await dispatch_job_generation_for_sheets(target_sheets)

        # Collect freshly staged domains across all sheets in this batch to feed into next desktop's exclusion pool
        for t_snum in target_sheets:
            t_node = FLEET_NODES[t_snum]
            t_url = f"{get_node_url(t_snum)}/fleet/staged-domains"
            doms: List[str] = []
            if api_success:
                for d_att in range(1, 4):
                    try:
                        dom_resp = await client.get(t_url, headers=get_auth_headers())
                        if dom_resp.status_code == 200:
                            doms = dom_resp.json().get("domains", [])
                            break
                    except Exception as e:
                        logger.debug(f"Could not get staged domains from Sheet {t_snum} (attempt {d_att}/3): {e}")
                    if d_att < 3:
                        await asyncio.sleep(2.0 * d_att)

            if not doms and local_rows_by_sheet.get(t_snum):
                doms = [r[0].strip().lower() for r in local_rows_by_sheet[t_snum] if r and r[0]]
            elif not doms and api_success:
                doms = list(await get_peer_staged_domains([t_snum], check_local_disk=True))

            clean_doms = [d.strip().lower() for d in doms if d]
            sheet_domains[t_snum] = clean_doms
            exclusions.update(clean_doms)
            report["sheets"][t_snum] = {
                "name": t_node["name"],
                "domains_claimed": len(clean_doms),
                "unique_domains": len(set(clean_doms)),
                "preserved": False,
            }

    async with httpx.AsyncClient(timeout=60.0, verify=False) as client:
        for s_num in sorted(clean_domains_map.keys()):
            report["sheets"][s_num] = {
                "name": FLEET_NODES[s_num]["name"],
                "domains_claimed": len(clean_domains_map[s_num]),
                "unique_domains": len(clean_domains_map[s_num]),
                "preserved": True,
            }
            try:
                await client.post(f"{get_node_url(s_num)}/fleet/generate-job-ids", json={"sheets": [s_num]}, headers=get_auth_headers())
            except Exception:
                pass

        for coord_sheet, batch_targets in group_sheets_by_desktop_batches(sheets_needing_stage):
            await _stage_batch(client, coord_sheet, batch_targets)

        # Post-relay verification & automatic 1-pass self-heal if any residual overlap appeared
        post_ok, residual_needed, post_clean, residual_dups = await audit_fleet_staged_health(today_iso=today_iso)
        if not post_ok and residual_needed and not unreachable_or_failed_sheets:
            logger.warning(
                f"🩹 [Post-Relay Self-Heal] Detected residual issues (needed={residual_needed}, overlaps={residual_dups}); "
                "running strict-serial self-heal pass..."
            )
            for doms_set in post_clean.values():
                exclusions.update(doms_set)
            for coord_sheet, batch_targets in group_sheets_by_desktop_batches(residual_needed):
                await _stage_batch(client, coord_sheet, batch_targets)

    # Verify cross-sheet duplicates
    total_dups = 0
    sheet_nums = list(sheet_domains.keys())
    for i in range(len(sheet_nums)):
        for j in range(i + 1, len(sheet_nums)):
            s1 = sheet_nums[i]
            s2 = sheet_nums[j]
            overlap = set(sheet_domains[s1]).intersection(set(sheet_domains[s2]))
            if overlap:
                logger.error(f"❌ Overlap between Sheet {s1} and Sheet {s2}: {len(overlap)} duplicate domains!")
                total_dups += len(overlap)

    if unreachable_or_failed_sheets:
        report["status"] = "partial"
        report["unreachable_or_failed_sheets"] = sorted(set(unreachable_or_failed_sheets))
    report["duplicates_across_sheets"] = total_dups
    report["total_time_seconds"] = round(time.time() - t_start, 2)
    logger.info(
        f"🏆 Pipelined Domain Fetch Relay Finished (status={report['status']}) in "
        f"{report['total_time_seconds']}s. Duplicate Overlap: {total_dups}."
    )

    return report

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    asyncio.run(orchestrate_fleet_precrawl_relay())
