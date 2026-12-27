"""Shared daily midnight cutoff, eligible export, CSV-only status, and 5k backlog carryover lifecycle."""

import asyncio
import datetime
import logging
import os
import re
from typing import Any, Callable, Dict, List, Optional, Tuple, Union

from fwd_engine.scraping.backlog_manager import BacklogManager
from fwd_engine.reporting.bulk_pusher import handle_5am_sheet_cleanup
from fwd_engine.reporting.daily_eligible_exporter import (
    DAILY_PROCESSING_GID,
    DAILY_PROCESSING_SHEET_ID,
    DAILY_PROCESSING_TAB_NAME,
    collect_fleet_eligible_records,
    collect_fleet_gemini_ran_count,
    count_gemini_ran_from_rows_and_cache,
    export_eligible_domains_to_gsheet,
    export_fleet_eligible_sequential,
    load_sheet_daily_metrics_snapshot,
    load_sheet_eligible_snapshot,
    save_sheet_eligible_snapshot,
    update_daily_processed_counts_sheet,
)
from fwd_engine.reporting.dashboard_metrics import (
    extract_eligible_domain_records,
    load_cache_map,
    load_local_sheet_rows,
)
from fwd_engine.reporting.gsheet_circuit_breaker import is_csv_only_mode
from fwd_engine.core.local_cache import (
    ExecutionTracker,
    IST_TZ,
    get_cycle_date_ist,
    get_now_ist,
    is_5am_ist_cutoff,
    is_drain_resume_cutoff_window,
    is_pre_cutoff_window,
)
from fwd_engine.core.schema_constants import TOTAL_SCHEMA_COLUMNS, convert_legacy_row_to_62col

logger = logging.getLogger(__name__)


def classify_filter_category(
    filter_group_name: str = "",
    filter_name: str = "",
    payload_str: str = "",
) -> str:
    """
    Classifies a filter definition into one of three strategic categories:
      - 'bright_data_set3': Bright Data Set 3 filters (70% target)
      - 'usage_based': P1 - Unpublished Domains - Product - CF - New (20% target)
      - 'others': All other filters (10% target)
    """
    fg_lower = (filter_group_name or "").lower()
    text = f"{filter_group_name} {filter_name} {payload_str}".lower()
    if "bu_llm_brightdata_set3" in text or "set 3" in text or "set3" in text or "fy25 & fy24" in text:
        return "bright_data_set3"
    elif (
        "unpublished domains - product" in fg_lower
        or "unpublished domains" in text
        or "domaindbwli" in text
        or "usage" in text
        or "product - cf" in text
    ):
        return "usage_based"
    return "others"


def get_effective_budget(
    base_budget: Union[int, float],
    target_date: Optional[Union[datetime.date, datetime.datetime]] = None,
    filter_group_name: str = "",
    filter_name: str = "",
    payload_str: str = "",
) -> Union[int, float]:
    """
    Returns the effective daily budget directly from the payload sheet (100% of base_budget every day).
    Weekend 10k reduction policy has been removed so weekends follow the configured sheet budget.
    """
    return base_budget


def midnight_marker_path(base_dir: str, stage: str, date_str: str) -> str:
    logs_dir = os.path.join(base_dir, "Logs")
    os.makedirs(logs_dir, exist_ok=True)
    return os.path.join(logs_dir, f".midnight_{stage}_{date_str}.done")


def is_midnight_stage_done(base_dir: str, stage: str, date_str: str) -> bool:
    if not base_dir or not date_str:
        return False
    return os.path.exists(midnight_marker_path(base_dir, stage, date_str))


def mark_midnight_stage_done(base_dir: str, stage: str, date_str: str, detail: str = "") -> str:
    path = midnight_marker_path(base_dir, stage, date_str)
    tmp = f"{path}.tmp.{os.getpid()}"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(f"stage={stage}\ndate={date_str}\ndetail={detail}\nts={get_now_ist().isoformat()}\n")
        os.replace(tmp, path)
    except Exception as e:
        logger.warning(f"Could not write midnight marker {path}: {e}")
    return path


def has_ingested_today_marker(base_dir: Optional[str], date_str: str) -> bool:
    if not base_dir or not date_str:
        return False
    return os.path.exists(os.path.join(base_dir, "Logs", f".ingested_{date_str}.done"))


def should_trigger_daily_guardian(
    saved_state: Optional[Dict[str, Any]],
    current_state: Dict[str, Any],
    current_dt: Optional[datetime.datetime] = None,
    base_dir: Optional[str] = None,
) -> Tuple[bool, str]:
    """
    State-driven decision engine determining whether the autonomous daily guardian
    should trigger a resume (`today_*`) or a fresh daily domain ingestion (new day only).

    CRITICAL INVARIANTS:
      - NEVER fires while startup Smart Auto-Resume or midnight maintenance is pending/in progress.
      - NEVER recommends clear-and-fetch for ANY same-day state (`today_*`) or when
        `Logs/.ingested_YYYY-MM-DD.done` already exists on disk!
      - Respects `ExecutionTracker.MAX_AUTO_RETRIES` to prevent infinite crash loops.
    """
    if current_dt is None:
        current_dt = get_now_ist()
    elif current_dt.tzinfo is None:
        current_dt = current_dt.replace(tzinfo=IST_TZ)
    else:
        current_dt = current_dt.astimezone(IST_TZ)

    # 1. Maintenance / startup / drain-resume cutoff guards
    if current_state.get("startup_resume_pending"):
        return (False, "startup_resume_pending")
    if current_state.get("midnight_maintenance_in_progress"):
        return (False, "midnight_maintenance_in_progress")
    if is_drain_resume_cutoff_window(current_dt) or is_5am_ist_cutoff(current_dt):
        return (False, "maintenance_cutoff_window")

    # 2. Active pipeline / task check
    active_pid = current_state.get("active_pid")
    if active_pid is not None:
        return (False, f"pipeline_running_pid_{active_pid}")
    if current_state.get("status") in ("running", "stopping"):
        return (False, f"pipeline_status_{current_state.get('status')}")
    if current_state.get("current_task") is not None:
        return (False, "task_already_active")

    current_date_str = current_dt.strftime("%Y-%m-%d")
    ingested_today = has_ingested_today_marker(base_dir, current_date_str)

    # 3. State evaluation
    if not saved_state:
        if ingested_today:
            return (True, "today_resume_ingested_sheet")
        # Outside 23:00-00:05 only start fresh daily ingestion
        if is_pre_cutoff_window(current_dt):
            return (False, "pre_cutoff_no_new_ingest")
        return (True, "no_previous_state")

    last_run_date = saved_state.get("date_ist")
    last_status = saved_state.get("status")
    last_term = saved_state.get("termination_reason")
    retry_count = int(saved_state.get("retry_count") or 0)

    is_one_shot = os.getenv("ONE_SHOT_MODE", "false").strip().lower() in ("true", "1", "yes")
    if is_one_shot and saved_state:
        if last_run_date == current_date_str and (last_status in ("completed", "succeeded") or last_term == "completed"):
            return (False, "one_shot_mode_already_completed")

    # Same-day evaluation (either .execution_state matches today OR today's .ingested marker exists)
    if last_run_date == current_date_str or ingested_today:
        if last_run_date == current_date_str and (last_status == "completed" or last_term == "completed"):
            return (False, "today_run_already_completed")
        if last_run_date == current_date_str and (last_status == "user_cancelled" or last_term == "user_cancelled"):
            return (False, "today_run_user_cancelled")
        if last_run_date == current_date_str and retry_count >= ExecutionTracker.MAX_AUTO_RETRIES:
            return (False, f"today_max_auto_retries_reached({retry_count})")
        if last_run_date != current_date_str and ingested_today:
            return (True, "today_resume_ingested_sheet")
        if last_status in ("failed", "interrupted"):
            return (True, f"today_run_retry_{last_status}")
        if last_status in ("idle", "stopped"):
            return (True, f"today_run_unstarted_{last_status}")
        if last_status == "running":
            return (True, "today_crashed_run_recovery")
        return (False, f"unhandled_state_{last_status}")

    # New day cycle (only ingest before 23:00 IST)
    if is_pre_cutoff_window(current_dt):
        return (False, "pre_cutoff_no_new_ingest")
    return (True, f"new_day_cycle_last_run_{last_run_date}")


def reload_all_common_modules() -> List[str]:
    """
    Dynamically reloads all cached common modules in sys.modules to prevent
    stale in-memory bytecode or ImportErrors after git updates on persistent daemon runtimes.
    """
    import importlib
    import sys

    reloaded = []
    MODULES_TO_RELOAD = [
        "fwd_engine.reporting.daily_lifecycle",
        "fwd_engine.core.local_cache",
        "fwd_engine.ingestion.fleet_deduplicator",
        "fwd_engine.ingestion.tracxn_domain_ingestor",
        "fwd_engine.ingestion.advance_precrawl",
        "fwd_engine.ingestion.fleet_orchestrator",
        "fwd_engine.core.key_manager",
        "fwd_engine.scraping.tech_crawler",
        "fwd_engine.reporting.gsheet_circuit_breaker",
        "fwd_engine.reporting.bulk_pusher",
        "fwd_engine.reporting.daily_eligible_exporter",
        "fwd_engine.reporting.dashboard_metrics",
        "fwd_engine.reporting.mis_snapshot_api",
    ]
    for mod_name in MODULES_TO_RELOAD:
        if mod_name in sys.modules:
            try:
                importlib.reload(sys.modules[mod_name])
                reloaded.append(mod_name)
            except Exception as e:
                logger.warning(f"Failed to reload {mod_name}: {e}")
    return reloaded



def get_sheet_num_from_dir(base_dir: str) -> int:
    m = re.search(r"Sheet(\d+)", os.path.basename(os.path.abspath(base_dir)), re.IGNORECASE)
    return int(m.group(1)) if m else 1


def resolve_mis_snapshot_date(snapshot_date: str, now_ist: Optional[datetime.datetime] = None) -> str:
    """
    During the 00:00-05:59 IST rollover window, when called with TODAY's date (`d == dt_now.date()`),
    shift back 1 day so the midnight snapshot matches the just-finished previous day's run.
    Never double-shifts if caller already passed yesterday's date!
    """
    dt_now = now_ist or get_now_ist()
    if dt_now.tzinfo is None:
        dt_now = dt_now.replace(tzinfo=IST_TZ)
    else:
        dt_now = dt_now.astimezone(IST_TZ)
    d = datetime.date.fromisoformat(snapshot_date)
    if dt_now.hour < 6 and d == dt_now.date():
        d = d - datetime.timedelta(days=1)
    return d.isoformat()


def _read_rows_for_snapshot(
    base_dir: str,
    sync_gc: Any,
    sheet_id: Optional[str],
    sheet_name: str,
) -> List[List[str]]:
    import time as _t
    local_rows = load_local_sheet_rows(base_dir)
    rows: List[List[str]] = []
    if not is_csv_only_mode(base_dir) and sync_gc is not None and sheet_id:
        active_gc = sync_gc
        for attempt in range(1, 6):
            try:
                ss = active_gc.open_by_key(sheet_id)
                ws = ss.worksheet(sheet_name)
                vals = ws.get_all_values()
                if len(vals) > 2:
                    rows = vals[2:]
                break
            except Exception as e:
                err_low = str(e).lower()
                wait_s = 15.0 if ("429" in err_low or "quota" in err_low or "rate" in err_low) else min(10.0, 2.0 * attempt)
                logger.warning(
                    f"GSheet read attempt {attempt}/5 failed during midnight snapshot ({sheet_id}): {e}"
                )
                if attempt == 2:
                    try:
                        from fwd_engine.ingestion.tracxn_domain_ingestor import rotate_gspread_service_account
                        if rotate_gspread_service_account():
                            from fwd_engine.ingestion.advance_precrawl import get_gspread_client
                            active_gc = get_gspread_client()
                    except Exception:
                        pass
                if attempt < 5:
                    _t.sleep(wait_s)

    # Prioritize local_sheet.csv if Google Sheet writebacks were throttled or truncated
    if len(local_rows) > len(rows):
        if rows:
            logger.info(
                f"ℹ️ Google Sheet returned {len(rows)} rows, but local_sheet.csv has {len(local_rows)} rows. "
                "Using complete local_sheet.csv for snapshot."
            )
        rows = local_rows
    elif not rows:
        rows = local_rows

    return rows


def snapshot_sheet_before_clear(
    base_dir: str,
    sync_gc: Any,
    sheet_id: str,
    sheet_name: str,
    local_cache: Any,
    backlog_manager: BacklogManager,
    snapshot_date: str,
) -> List[List[str]]:
    """
    Captures BOTH eligible next-department rows AND up to 1,250 uncompleted/scraped carryover rows
    BEFORE midnight sheet clearing and cache rotation wipe daily state.
    """
    cache_map = load_cache_map(cache=local_cache, base_dir=base_dir)
    rows = _read_rows_for_snapshot(base_dir, sync_gc=sync_gc, sheet_id=sheet_id, sheet_name=sheet_name)
    if not rows and cache_map:
        rows = [[dom] + [""] * (TOTAL_SCHEMA_COLUMNS - 1) for dom in cache_map.keys()]

    # If rows has fewer items than cache_map, synthesize any missing domains from cache_map into rows
    if cache_map and len(rows) < len(cache_map):
        existing_doms = {str(r[0]).strip().lower() for r in rows if r and str(r[0] or "").strip()}
        for dom in cache_map.keys():
            if dom.strip().lower() not in existing_doms:
                rows.append([dom] + [""] * (TOTAL_SCHEMA_COLUMNS - 1))

    eligible_recs = extract_eligible_domain_records(rows, cache_map=cache_map)
    gemini_ran_count = count_gemini_ran_from_rows_and_cache(rows, cache_map=cache_map)
    save_sheet_eligible_snapshot(
        base_dir,
        eligible_recs,
        snapshot_date=snapshot_date,
        gemini_ran_count=gemini_ran_count,
    )

    try:
        if os.getenv("ENABLE_DAILY_CARRYOVER", "false").lower() in ("1", "true", "yes"):
            backlog_items = backlog_manager.extract_uncompleted_items_from_rows(
                rows,
                cache_map=cache_map,
                max_cap=BacklogManager.MAX_PER_SHEET_BACKLOG,
            )
            if backlog_items:
                backlog_manager.save_scraped_backlog(backlog_items)
                logger.info(
                    f"📌 [12:00 AM Carryover] Saved {len(backlog_items)} uncompleted domains "
                    f"for tomorrow's backfill ({os.path.basename(base_dir)})."
                )
        else:
            logger.info(f"🚫 [12:00 AM Carryover] Disabled (ENABLE_DAILY_CARRYOVER=false) for {os.path.basename(base_dir)}.")
    except Exception as be:
        logger.error(f"Error saving uncompleted carryover backlog: {be}")

    try:
        from fwd_engine.enrichment.cdp_source_tracker import flush_cdp_source_tracker
        from fwd_engine.ai.external_api_tracker import flush_external_api_tracker
        from fwd_engine.ai.gemini_call_tracker import flush_gemini_call_tracker
        from fwd_engine.reporting.mis_snapshot_api import (
            compute_fwd_mis_snapshot,
            save_daily_sheet_archive,
            save_mis_snapshot,
        )
        flush_gemini_call_tracker(base_dir)
        flush_cdp_source_tracker(base_dir)
        flush_external_api_tracker(base_dir)
        sn = get_sheet_num_from_dir(base_dir)
        mis_date = resolve_mis_snapshot_date(snapshot_date)
        mis_snap = compute_fwd_mis_snapshot(
            rows=rows,
            cache_map=cache_map,
            snapshot_date=mis_date,
            sheet_num=sn,
            sheet_id=str(sheet_id or ""),
            engine_name="FWD",
            source="midnight_pre_clear",
            base_dir=base_dir,
        )
        snap_path = save_mis_snapshot(base_dir, mis_snap)
        try:
            arch_path = save_daily_sheet_archive(
                base_dir=base_dir,
                rows=rows,
                cache_map=cache_map,
                iso_date=mis_date,
            )
            logger.info(f"🗂️ [12:00 AM Daily Archive] Saved full pre-clear CSV archive -> {arch_path}")
        except Exception as ae:
            logger.error(f"Error saving midnight daily archive CSV: {ae}")
        logger.info(
            f"📊 [12:00 AM MIS Snapshot] Saved {snap_path} "
            f"(fetched={mis_snap['metrics']['fetched']}, processed={mis_snap['metrics']['processed']}, "
            f"published={mis_snap['metrics']['total_published']})."
        )
    except Exception as mse:
        logger.error(f"Error saving midnight MIS snapshot: {mse}")

    return eligible_recs


async def coordinate_daily_eligible_export(
    base_dir: str,
    sync_gc: Any,
    sheet_num: int,
    snapshot_date: str,
    local_records: List[List[str]],
    now_ist: Any,
    local_gemini_ran: Optional[int] = None,
) -> bool:
    """
    Coordinates consolidated 4-sheet export to Discovery Daily Processing (`DAILY_PROCESSING_SHEET_ID`)
    AND updates the daily summary counts (Col F Accepted + Col G Processing/Gemini) on
    Processed Counts (`PROCESSED_COUNTS_SHEET_ID`) for the completed run date.
    Sheet 1 is primary coordinator; Sheet 3 is HA fallback after 00:01:30 if B1 wasn't updated yet.
    """
    if os.getenv("DISABLE_DAILY_ELIGIBLE_EXPORT", "").strip().lower() in ("1", "true", "yes"):
        logger.info("Skipping 12:00 AM daily eligible export (DISABLE_DAILY_ELIGIBLE_EXPORT=true).")
        return False

    if sync_gc is None or sheet_num not in (1, 3):
        return False

    logs_dir = os.path.join(base_dir, "Logs")
    os.makedirs(logs_dir, exist_ok=True)
    done_marker = os.path.join(logs_dir, f".daily_eligible_exported_{snapshot_date}.done")
    if os.path.exists(done_marker):
        return True

    expected_b1 = now_ist.strftime("%d %b %Y")
    from fwd_engine.core.key_manager import get_fleet_sheet_count
    if sheet_num == 1:
        # Worst-case 2-core wait: give peer sheets up to 90s (until 00:01:30 IST) to save midnight snapshots
        dt_live = get_now_ist()
        if get_fleet_sheet_count() > 1 and dt_live.hour == 0 and (dt_live.minute == 0 or (dt_live.minute == 1 and dt_live.second < 30)):
            wait_sec = (90 - (dt_live.minute * 60 + dt_live.second))
            if wait_sec > 0:
                await asyncio.sleep(wait_sec)
    elif sheet_num == 3:
        # Sheet 3 HA fallback waits until 00:03:30 IST so Sheet 1 has ample worst-case time to finish
        dt_live = get_now_ist()
        if dt_live.hour == 0 and (dt_live.minute < 3 or (dt_live.minute == 3 and dt_live.second < 30)):
            return False
        try:
            def _is_already_exported():
                ss = sync_gc.open_by_key(DAILY_PROCESSING_SHEET_ID)
                try:
                    ws = ss.get_worksheet_by_id(DAILY_PROCESSING_GID) if DAILY_PROCESSING_GID is not None else ss.worksheet(DAILY_PROCESSING_TAB_NAME)
                except Exception:
                    ws = ss.worksheet(DAILY_PROCESSING_TAB_NAME) if DAILY_PROCESSING_TAB_NAME else ss.get_worksheet(0)
                val = (ws.acell("B1").value or "").strip()
                return val == expected_b1

            if await asyncio.to_thread(_is_already_exported):
                with open(done_marker, "w") as mf:
                    mf.write(expected_b1)
                return True
        except Exception as ce:
            logger.warning(f"Sheet3 HA fallback check failed: {ce}")

    try:
        exported_cnt = await asyncio.to_thread(
            export_fleet_eligible_sequential,
            gc=sync_gc,
            snapshot_date=snapshot_date,
            local_sheet_num=sheet_num,
            local_records=local_records,
            now_ist=now_ist,
        )
        logger.info(
            f"✅ [12:00 AM Export] Sheet{sheet_num} executed sequential export of {exported_cnt} eligible fleet domains "
            f"to {DAILY_PROCESSING_SHEET_ID} (B1={expected_b1})."
        )

        # Update Daily Processed Counts (Col F Accepted & Col G Processing/Gemini Ran) BEFORE writing done_marker
        counts_ok = True
        try:
            report_dt = (now_ist - datetime.timedelta(days=1)) if now_ist.hour < 6 else now_ist
            report_date_str = report_dt.strftime("%Y-%m-%d")
            counts_done_marker = os.path.join(logs_dir, f".daily_processed_counts_{report_date_str}.done")
            if not os.path.exists(counts_done_marker):
                eff_local_gemini = local_gemini_ran
                if eff_local_gemini is None:
                    snap_meta = load_sheet_daily_metrics_snapshot(base_dir, snapshot_date)
                    if snap_meta is not None:
                        eff_local_gemini = snap_meta.get("gemini_ran_count", 0)
                total_gemini_ran = await asyncio.to_thread(
                    collect_fleet_gemini_ran_count,
                    snapshot_date=snapshot_date,
                    local_sheet_num=sheet_num,
                    local_gemini_ran=eff_local_gemini,
                )
                await asyncio.to_thread(
                    update_daily_processed_counts_sheet,
                    gc=sync_gc,
                    report_date_str=report_date_str,
                    accepted_count=exported_cnt,
                    gemini_processing_count=total_gemini_ran,
                )
                with open(counts_done_marker, "w") as cf:
                    cf.write(f"date={report_date_str},accepted={exported_cnt},gemini={total_gemini_ran}")
        except Exception as pe:
            counts_ok = False
            logger.error(f"Error updating Daily Processed Counts sheet: {pe}")

        if counts_ok:
            with open(done_marker, "w") as mf:
                mf.write(f"exported={exported_cnt},date={expected_b1}")
        return True
    except Exception as ee:
        logger.error(f"Error during 12:00 AM daily eligible export: {ee}")
        return False


def get_eligible_domains_payload(
    base_dir: str,
    sync_gc: Any = None,
    sheet_id: Optional[str] = None,
    sheet_name: Optional[str] = None,
    local_cache: Any = None,
    date_param: Optional[str] = None,
) -> Dict[str, Any]:
    from fwd_engine.core.sheet_registry import get_sheet_str
    sheet_name = sheet_name or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
    target_date = date_param or get_now_ist().strftime("%Y-%m-%d")
    # Strict date match only — NEVER fall back to adjacent (-1/+1) day snapshots!
    snap_meta = load_sheet_daily_metrics_snapshot(base_dir, target_date)

    today_str = get_now_ist().strftime("%Y-%m-%d")
    if date_param and snap_meta is not None and snap_meta.get("count", 0) > 0:
        return {
            "sheet": os.path.basename(os.path.abspath(base_dir)),
            "date": target_date,
            "count": len(snap_meta["records"]),
            "gemini_ran_count": int(snap_meta.get("gemini_ran_count") or 0),
            "records": snap_meta["records"],
        }

    # If caller explicitly asked for a specific historical/non-today date and no exact snapshot exists,
    # NEVER silently fall back to today's snapshot or live cache!
    if date_param and target_date != today_str and snap_meta is None:
        return {
            "sheet": os.path.basename(os.path.abspath(base_dir)),
            "date": target_date,
            "count": 0,
            "gemini_ran_count": 0,
            "records": [],
        }

    if snap_meta is None:
        snap_meta = load_sheet_daily_metrics_snapshot(base_dir, today_str)

    snap_recs = snap_meta["records"] if snap_meta is not None else []
    snap_gemini = int(snap_meta.get("gemini_ran_count") or 0) if snap_meta is not None else 0

    cache_map = load_cache_map(cache=local_cache, base_dir=base_dir)
    live_rows = _read_rows_for_snapshot(base_dir, sync_gc=sync_gc, sheet_id=sheet_id, sheet_name=sheet_name)
    live_recs = extract_eligible_domain_records(live_rows, cache_map=cache_map) if live_rows else []
    live_gemini = count_gemini_ran_from_rows_and_cache(live_rows, cache_map=cache_map) if (live_rows or cache_map) else 0

    records = live_recs if len(live_recs) >= len(snap_recs) else snap_recs
    gemini_ran_count = max(live_gemini, snap_gemini)
    return {
        "sheet": os.path.basename(os.path.abspath(base_dir)),
        "date": target_date,
        "count": len(records),
        "gemini_ran_count": gemini_ran_count,
        "records": records,
    }


def append_carryover_backlog_sync(
    backlog_manager: BacklogManager,
    sync_gc: Any,
    sheet_id: str,
    sheet_name: str,
    base_dir: str,
    local_cache: Any = None,
) -> int:
    if os.getenv("ENABLE_DAILY_CARRYOVER", "false").lower() not in ("1", "true", "yes"):
        logger.info("🚫 Carryover backlog append skipped (ENABLE_DAILY_CARRYOVER=false).")
        return 0
    return backlog_manager.append_backlog_to_sheet_or_csv(
        gspread_client=sync_gc,
        sheet_id=sheet_id,
        sheet_name=sheet_name,
        sheet_dir=base_dir,
        cache=local_cache,
        max_cap=BacklogManager.MAX_PER_SHEET_BACKLOG,
    )


WATERFALL_ONLY_DATE_FILE = ".waterfall_only_date"


def set_waterfall_only_today(
    base_dir: str,
    current_dt: Optional[datetime.datetime] = None,
) -> str:
    """Marks `base_dir` to run in Waterfall-Only mode for today's IST cycle date ONLY."""
    cycle_date = get_cycle_date_ist(current_dt or get_now_ist())
    if base_dir:
        os.makedirs(base_dir, exist_ok=True)
        path = os.path.join(base_dir, WATERFALL_ONLY_DATE_FILE)
        with open(path, "w", encoding="utf-8") as f:
            f.write(cycle_date + "\n")
    return cycle_date


# Date-scoped Waterfall-Only override dates (IST YYYY-MM-DD); auto-expires at midnight rollover
_WATERFALL_ONLY_OVERRIDE_DATES = frozenset({"2026-12-18"})


def is_waterfall_only_today(
    base_dir: Optional[str],
    current_dt: Optional[datetime.datetime] = None,
) -> bool:
    """
    Returns True ONLY if today's IST cycle date is in `_WATERFALL_ONLY_OVERRIDE_DATES`
    (or `<base_dir>/.waterfall_only_date` matches today's IST cycle date).
    Automatically expires to False at the next day's rollover so tomorrow runs regular TC.
    """
    today_ist = get_cycle_date_ist(current_dt or get_now_ist())
    if today_ist in _WATERFALL_ONLY_OVERRIDE_DATES:
        return True
    if not base_dir:
        return False
    path = os.path.join(base_dir, WATERFALL_ONLY_DATE_FILE)
    if not os.path.exists(path):
        return False
    try:
        with open(path, "r", encoding="utf-8") as f:
            stored = f.read().strip()
        if not stored:
            return False
        return stored == today_ist
    except Exception:
        return False



