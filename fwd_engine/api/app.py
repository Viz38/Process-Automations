"""Shared FastAPI Supervisor Factory (`common/api_server.py`) for all FWD Engine sheets (Sheet1..4).

Consolidates the previously duplicated 1,527-line `Sheet{1..4}/api.py` files into a single
unified codebase with worst-case 2-core / 7.1–7.6 GiB RAM hardening:
  - Zero-timer startup lock (`startup_resume_pending`) eliminating Watchdog vs Smart Resume races
  - Hard same-day clear protection (`today_*` & `.ingested_{today}.done`)
  - Atomic single-instance `state_lock` enforcement on `run_pipeline_task` & `run_clear_and_fetch_task`
  - Persisted disk markers + state-driven midnight rollover + decoupled async eligible export
  - Double `/cancel` fix (never auto-resumes force-cancelled pipelines)
  - Zero event-loop blocking on `/fleet/cache`, `/fleet/historical-domains`, and `/status`
"""

from __future__ import annotations

import asyncio
import datetime as dt_mod
import json
import logging
import os
import re
import signal
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple

from fastapi import BackgroundTasks, Body, Depends, FastAPI, HTTPException, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel

from fwd_engine.scraping.backlog_manager import BacklogManager
from fwd_engine.core.local_cache import ExecutionTracker, LocalSheetCache, get_now_ist, is_5am_ist_cutoff, is_nim_drain_cutoff_window, is_pre_cutoff_window, is_tc_gen_cutoff_window, is_tracxn_write_cutoff_window
from fwd_engine.core.models import FleetSummarizeRequest
from fwd_engine.reporting.daily_lifecycle import should_trigger_daily_guardian
from fwd_engine.reporting.daily_lifecycle import (
    append_carryover_backlog_sync,
    coordinate_daily_eligible_export,
    get_eligible_domains_payload,
    get_sheet_num_from_dir,
    has_ingested_today_marker,
    is_midnight_stage_done,
    mark_midnight_stage_done,
    snapshot_sheet_before_clear,
)
from fwd_engine.reporting.dashboard_metrics import build_sheet_status_payload
from fwd_engine.core.local_cache import is_drain_resume_cutoff_window, is_pid_alive
from fwd_engine.core.models import RunRequest as SheetRunRequest
from fwd_engine.core.paths import (
    ROOT_DIR as PROJECT_ROOT_DIR,
    get_runtime_root,
    get_sheet_dir,
    get_sheet_num_from_dir as resolve_sheet_num_from_dir,
    get_sheet_rel_dir,
)
from fwd_engine.core.sheet_registry import get_sheet_id, get_sheet_str
from fwd_engine.core.system_hygiene import (
    build_rotating_file_handler,
    run_periodic_hygiene,
    terminate_process_group,
)


class FleetFetchAndStageRequest(BaseModel):
    exclusions: Optional[List[str]] = None
    async_mode: bool = False
    target_sheets: Optional[List[int]] = None


class GenerateJobIdsRequest(BaseModel):
    sheets: Optional[List[int]] = None


class ExportEligibleRequest(BaseModel):
    sheet_num: Optional[int] = None
    snapshot_date: Optional[str] = None
    trigger_next: bool = True


class MaintenanceRolloverRequest(BaseModel):
    dry_run: bool = True
    confirm_date: Optional[str] = None
    allow_off_window: bool = False


def _atomic_write_json(path: str, payload: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=f".{os.path.basename(path)}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _get_proc_create_time(pid: int) -> Optional[float]:
    try:
        import psutil
        return float(psutil.Process(int(pid)).create_time())
    except Exception:
        return None


def _is_same_live_process(pid: int, expected_create_time: Optional[float] = None) -> bool:
    if not pid or not is_pid_alive(int(pid)):
        return False
    if expected_create_time is None:
        return True
    actual = _get_proc_create_time(int(pid))
    if actual is None:
        return True
    return abs(actual - float(expected_create_time)) < 2.0


def create_sheet_app(
    base_dir: str,
    settings: Any,
    run_request_cls: Any,
    sheet_num: Optional[int] = None,
) -> Tuple[FastAPI, Dict[str, Any]]:
    """Builds a fully configured FastAPI supervisor instance for a single FWD sheet directory."""
    BASE_DIR = os.path.abspath(base_dir)
    ROOT_DIR = PROJECT_ROOT_DIR
    LOGS_DIR = os.path.join(BASE_DIR, "Logs")
    PROGRESS_FILE = os.path.join(BASE_DIR, ".progress.json")
    STOP_FILE = os.path.join(BASE_DIR, ".stop_requested")
    FLUSH_FILE = os.path.join(BASE_DIR, ".flush_requested")
    ACTIVE_FILE = os.path.join(BASE_DIR, ".active_state.json")
    CACHE_FILE = os.path.join(BASE_DIR, "discovery_cache.csv")
    ARCHIVE_CACHE_DIR = os.path.join(LOGS_DIR, "Cache")
    EXEC_STATE_FILE = os.path.join(BASE_DIR, ".execution_state.json")

    os.makedirs(LOGS_DIR, exist_ok=True)
    os.makedirs(ARCHIVE_CACHE_DIR, exist_ok=True)
    api_log_path = os.path.join(LOGS_DIR, "api.logs")
    if not os.path.exists(api_log_path):
        with open(api_log_path, "w") as f:
            pass
    try:
        os.chmod(api_log_path, 0o666)
    except Exception:
        pass

    SHEET_NUM = int(sheet_num or resolve_sheet_num_from_dir(BASE_DIR))
    SERVICE_LABEL = getattr(settings, "SERVICE_NAME", f"CF-{SHEET_NUM}")
    SHEET_ROUTE_PREFIX = f"/sheet{SHEET_NUM}"

    # Attach rotating file handler directly to the root logger (deduplicated by path)
    # because uvicorn initializes root logging first, making logging.basicConfig() a silent no-op.
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)
    abs_api_log_path = os.path.abspath(api_log_path)
    has_api_file_handler = any(
        os.path.abspath(getattr(h, "baseFilename", "")) == abs_api_log_path
        for h in root_logger.handlers
        if getattr(h, "baseFilename", None)
    )
    if not has_api_file_handler:
        fh = build_rotating_file_handler(api_log_path)
        fh.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
        root_logger.addHandler(fh)
    if not any(
        isinstance(h, logging.StreamHandler) and not getattr(h, "baseFilename", None)
        for h in root_logger.handlers
    ):
        sh = logging.StreamHandler()
        sh.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
        root_logger.addHandler(sh)
    logger = logging.getLogger(f"api_{SERVICE_LABEL.lower()}")

    EXEC_TRACKER = ExecutionTracker(EXEC_STATE_FILE)
    BACKLOG_MANAGER = BacklogManager(os.path.join(BASE_DIR, ".scraped_backlog.json"))

    # Per-request disk reads avoid pinning ~400 MB stale cache inside uvicorn supervisor RAM.
    LOCAL_CACHE: Optional[LocalSheetCache] = None
    _cache_mtime: float = 0.0

    def _get_fresh_cache_record(domain: str) -> Optional[Dict[str, str]]:
        """O(1) point lookup from SQLite WAL cache (with legacy CSV fallback) — zero 400MB RAM pin."""
        from fwd_engine.core.local_cache import read_single_cache_record
        return read_single_cache_record(BASE_DIR, domain)

    def _release_local_cache() -> None:
        nonlocal LOCAL_CACHE, _cache_mtime
        if LOCAL_CACHE is not None:
            try:
                LOCAL_CACHE.close()
            except Exception:
                pass
        LOCAL_CACHE = None
        _cache_mtime = 0.0

    _startup_hooks: List[Callable[[], Any]] = []

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        for hook in list(_startup_hooks):
            res = hook()
            if asyncio.iscoroutine(res):
                await res
        yield

    app = FastAPI(
        title=f"FWD Engine - Discovery AI - {SERVICE_LABEL} (Domains DB)",
        lifespan=_lifespan,
    )

    @app.middleware("http")
    async def log_requests(request: Request, call_next):
        client_ip = request.headers.get("x-forwarded-for") or (request.client.host if request.client else "unknown")
        logger.info(f"REQ FROM {client_ip}: {request.method} {request.url.path}")
        return await call_next(request)

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    security = HTTPBearer()

    def verify_token(credentials: HTTPAuthorizationCredentials = Depends(security)):
        if credentials.credentials != settings.SERVICE_AUTH_TOKEN:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid authentication credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )

    state_lock = asyncio.Lock()
    state: Dict[str, Any] = {
        "status": "idle",
        "is_stopping": False,
        "current_task": None,
        "startup_resume_pending": False,
        "midnight_maintenance_in_progress": False,
        "precrawl_recheck_requested": True,
        "start_time": None,
        "active_pid": None,
        "active_pipeline_task": None,
        "progress": {"current": 0, "total": 0, "success": 0, "fail": 0},
    }

    def utc_now() -> str:
        return datetime.now(timezone.utc).isoformat()

    def get_device_active_sheets() -> int:
        """Calculates active running sheets on this local device across runtime/sheet1..4."""
        active_count = 0

        for s_num in (1, 2, 3, 4):
            if s_num == SHEET_NUM:
                if state.get("status") in ("running", "stopping"):
                    active_count += 1
                continue

            f_dir = get_sheet_dir(s_num)
            if not os.path.isdir(f_dir):
                legacy_dir = os.path.join(get_runtime_root(), f"Sheet{s_num}")
                if os.path.isdir(legacy_dir):
                    f_dir = legacy_dir
            act_file = os.path.join(f_dir, ".active_state.json")
            prog_file = os.path.join(f_dir, ".progress.json")
            is_folder_active = False

            if os.path.exists(act_file):
                try:
                    with open(act_file, "r") as f:
                        adata = json.load(f)
                    pid = adata.get("pid")
                    ctime = adata.get("create_time")
                    if pid:
                        if _is_same_live_process(int(pid), ctime):
                            is_folder_active = True
                        else:
                            try:
                                os.remove(act_file)
                            except Exception:
                                pass
                except Exception:
                    pass

            if not is_folder_active and os.path.exists(prog_file):
                try:
                    mtime = os.path.getmtime(prog_file)
                    if (time.time() - mtime) < 120:
                        with open(prog_file, "r") as f:
                            pdata = json.load(f)
                        if pdata.get("current", 0) < pdata.get("total", 0) and pdata.get("phase") != "Completed":
                            is_folder_active = True
                except Exception:
                    pass

            if is_folder_active:
                active_count += 1

        return active_count

    async def _run_midnight_maintenance_for_date(target_rollover_date: str, now_ist: datetime) -> bool:
        """
        Idempotent, disk-marker-backed midnight maintenance sequence:
          1. Terminate active PID (20s grace so CSV flush completes cleanly).
          2. Snapshot MIS + daily archive CSV + eligible records from FRESH disk cache (`local_cache=None`).
          3. Hard-gated on snapshot success: dynamic A3:BJ clear, `pending_gsheet_sync.csv` archive/clear,
             `local_sheet.csv` removal ONLY when cleared, `.progress.json` reset, safe cache rotation.
          4. Decouple 4-sheet eligible export asynchronously in background AFTER local cleanup completes.
        Returns True once snapshot, clear, and rotation markers all exist for `target_rollover_date`.
        """
        async with state_lock:
            state["midnight_maintenance_in_progress"] = True
        try:
            is_one_shot = os.getenv("ONE_SHOT_MODE", "false").strip().lower() in ("true", "1", "yes")
            active_pid = state.get("active_pid")
            if is_one_shot and active_pid:
                logger.info("ℹ️ [12:00 AM Cutoff] ONE_SHOT_MODE active with running PID. Skipping midnight clear & cache rotation.")
                return True

            if not is_one_shot and (active_pid or state.get("status") in ("running", "stopping")):
                logger.warning(
                    f"⏰ 12:00 AM IST Daily Cutoff reached! Terminating active pipeline PID {active_pid} "
                    "(20s graceful flush window)..."
                )
                if active_pid:
                    try:
                        await asyncio.to_thread(terminate_process_group, active_pid, 20.0)
                    except Exception as e:
                        logger.error(f"Error terminating PID {active_pid}: {e}")

                async with state_lock:
                    state["status"] = "idle"
                    state["is_stopping"] = False
                    state["active_pid"] = None
                    if state.get("current_task") == "pipeline":
                        state["current_task"] = None

                EXEC_TRACKER.record_5am_cutoff()
                for fp in (STOP_FILE, ACTIVE_FILE):
                    if os.path.exists(fp):
                        try:
                            os.remove(fp)
                        except Exception:
                            pass

            target_sheet_id = settings.CF_SHEET_ID
            target_sheet_name = getattr(settings, "CF_EXTRACTING_SHEET_NAME", "") or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
            sync_gc = None
            try:
                from fwd_engine.ingestion.advance_precrawl import get_gspread_client as get_sync_gspread_client
                sync_gc = await asyncio.to_thread(get_sync_gspread_client)
            except Exception as sge:
                logger.warning(f"Could not init sync GSpread client during midnight rollover: {sge}")

            local_eligible_recs: List[List[str]] = []

            # Step 1: Pre-clear snapshot using FRESH disk discovery_cache.csv (local_cache=None!)
            if not is_midnight_stage_done(BASE_DIR, "snapshot", target_rollover_date):
                try:
                    local_eligible_recs = await asyncio.to_thread(
                        snapshot_sheet_before_clear,
                        base_dir=BASE_DIR,
                        sync_gc=sync_gc,
                        sheet_id=target_sheet_id,
                        sheet_name=target_sheet_name,
                        local_cache=None,
                        backlog_manager=BACKLOG_MANAGER,
                        snapshot_date=target_rollover_date,
                    )
                    mark_midnight_stage_done(
                        BASE_DIR, "snapshot", target_rollover_date, detail=f"eligible={len(local_eligible_recs)}"
                    )
                except Exception as se:
                    logger.error(f"❌ Midnight pre-clear snapshot failed (HOLDING clear & rotation!): {se}", exc_info=True)
                    return False

            # Step 2: Sheet clear + pending_gsheet_sync archive + local_sheet cleanup (HARD-GATED on snapshot!)
            if is_midnight_stage_done(BASE_DIR, "snapshot", target_rollover_date) and not is_midnight_stage_done(
                BASE_DIR, "cleared", target_rollover_date
            ):
                try:
                    from fwd_engine.reporting.bulk_pusher import handle_5am_sheet_cleanup
                    from fwd_engine.reporting.gsheet_circuit_breaker import archive_and_clear_pending_sync
                    from fwd_engine.pipeline.engine import get_gspread_client as get_async_gspread_client

                    primary_mgr = await get_async_gspread_client()
                    cleared = False
                    reason = "no_client"
                    if primary_mgr and target_sheet_id:
                        gc_async = await primary_mgr.authorize()
                        cleared, reason = await handle_5am_sheet_cleanup(
                            sheet_dir=BASE_DIR,
                            client=gc_async,
                            sheet_id=target_sheet_id,
                            sheet_name=target_sheet_name,
                            keep_rows=2,
                        )

                    if cleared:
                        logger.info(f"🧹 [12:00 AM Cutoff] Sheet {target_sheet_id} cleared (kept rows 1 & 2).")
                        async with state_lock:
                            state["status"] = "idle"
                            state["is_stopping"] = False
                            state["active_pid"] = None
                            if state.get("current_task") == "pipeline":
                                state["current_task"] = None
                        # Only remove local_sheet.csv when sheet was actually cleared!
                        local_sheet_path = os.path.join(BASE_DIR, "local_sheet.csv")
                        if os.path.exists(local_sheet_path):
                            try:
                                os.remove(local_sheet_path)
                            except OSError:
                                pass
                        # Archive & clear stale pending_gsheet_sync.csv so yesterday's row numbers never corrupt today!
                        try:
                            archive_and_clear_pending_sync(BASE_DIR, date_str=target_rollover_date)
                        except Exception as pe:
                            logger.warning(f"Pending sync archive warning: {pe}")
                        # Reset .progress.json cleanly at midnight rollover
                        empty_prog = {"current": 0, "total": 0, "success": 0, "fail": 0, "phase": "Idle (Midnight Cleared)"}
                        try:
                            _atomic_write_json(PROGRESS_FILE, empty_prog)
                        except Exception:
                            pass
                        async with state_lock:
                            state["progress"] = empty_prog
                        mark_midnight_stage_done(BASE_DIR, "cleared", target_rollover_date, detail="cleared")
                    elif reason in ("csv_only_mode", "keep_sheet_data_enabled"):
                        logger.info(f"ℹ️ [12:00 AM Cutoff] Sheet cleanup intentionally skipped ({reason}); preserving local_sheet.csv.")
                        mark_midnight_stage_done(BASE_DIR, "cleared", target_rollover_date, detail=reason)
                    else:
                        logger.error(f"❌ [12:00 AM Cutoff] Sheet clear failed ({reason}); will retry next tick.")
                        return False
                except Exception as ce:
                    logger.error(f"Error during 12:00 AM sheet cleanup: {ce}", exc_info=True)
                    return False

            # Step 3: Safe daily cache rotation (HARD-GATED on snapshot + clear!)
            if is_midnight_stage_done(BASE_DIR, "cleared", target_rollover_date) and not is_midnight_stage_done(
                BASE_DIR, "rotated", target_rollover_date
            ):
                try:
                    def _rotate_fresh_cache():
                        cache_obj = LocalSheetCache(CACHE_FILE)
                        try:
                            return cache_obj.rotate_daily_cache(ARCHIVE_CACHE_DIR, current_dt=now_ist)
                        finally:
                            cache_obj.close(timeout=30.0)

                    archived = await asyncio.to_thread(_rotate_fresh_cache)
                    logger.info(f"📦 12:00 AM IST Daily Cache Rotation complete -> {archived}")
                    _release_local_cache()
                    await asyncio.to_thread(run_periodic_hygiene, get_runtime_root(), 60.0, 30.0, True, 7)
                    mark_midnight_stage_done(
                        BASE_DIR, "rotated", target_rollover_date, detail=os.path.basename(archived) if archived else "empty"
                    )
                except Exception as re_err:
                    logger.error(f"Error during daily cache rotation/hygiene: {re_err}", exc_info=True)
                    return False

            # Step 4: Decoupled async consolidated eligible export (never blocks rollover!)
            if SHEET_NUM in (1, 3) and is_midnight_stage_done(BASE_DIR, "snapshot", target_rollover_date):
                async def _bg_eligible_export(_gc=sync_gc, _recs=list(local_eligible_recs), _dt=now_ist, _date=target_rollover_date):
                    try:
                        await coordinate_daily_eligible_export(
                            base_dir=BASE_DIR,
                            sync_gc=_gc,
                            sheet_num=SHEET_NUM,
                            snapshot_date=_date,
                            local_records=_recs,
                            now_ist=_dt,
                        )
                    except Exception as ee:
                        logger.error(f"Error coordinating async 12:00 AM daily eligible export: {ee}")

                asyncio.create_task(_bg_eligible_export())

            return (
                is_midnight_stage_done(BASE_DIR, "snapshot", target_rollover_date)
                and is_midnight_stage_done(BASE_DIR, "cleared", target_rollover_date)
                and is_midnight_stage_done(BASE_DIR, "rotated", target_rollover_date)
            )
        finally:
            async with state_lock:
                state["midnight_maintenance_in_progress"] = False

    async def run_pipeline_task(request: Any):
        # Atomic single-instance check-and-set under state_lock!
        async with state_lock:
            if state.get("status") in ("running", "stopping"):
                logger.info(f"ℹ️ Pipeline already {state.get('status')} for {SERVICE_LABEL}. Skipping duplicate start.")
                return
            if state.get("current_task") == "clear_and_fetch":
                logger.info(f"ℹ️ Clear & Fetch in progress for {SERVICE_LABEL}. Skipping overlapping pipeline start.")
                return
            existing_pid = state.get("active_pid")
            if existing_pid and is_pid_alive(int(existing_pid)):
                logger.info(f"ℹ️ Pipeline PID {existing_pid} still alive for {SERVICE_LABEL}. Skipping duplicate start.")
                return

            existing_prog = {"current": 0, "total": 0, "success": 0, "fail": 0}
            if os.path.exists(PROGRESS_FILE):
                try:
                    with open(PROGRESS_FILE, "r") as pf:
                        data = json.load(pf)
                        if isinstance(data, dict):
                            existing_prog = data
                except Exception:
                    pass

            state["status"] = "running"
            state["is_stopping"] = False
            state["current_task"] = "pipeline"
            state["start_time"] = utc_now()
            state["progress"] = existing_prog
            state["active_pipeline_task"] = asyncio.current_task()

        if os.path.exists(STOP_FILE):
            try:
                os.remove(STOP_FILE)
            except Exception:
                pass

        spawned_pid: Optional[int] = None
        try:
            effective_start_row = 3
            cmd = [
                sys.executable,
                "-m",
                "fwd_engine",
                "worker",
                "--sheet",
                str(SHEET_NUM),
                "--start-row",
                str(effective_start_row),
                "--mode",
                str(request.mode or "full"),
            ]
            target_sheet = request.sheet_id or settings.CF_SHEET_ID
            if target_sheet:
                cmd.extend(["--sheet-id", target_sheet])

            logger.info(f"Starting {SERVICE_LABEL} pipeline (always from row {effective_start_row}): {' '.join(cmd)}")

            stdout_path = os.path.join(LOGS_DIR, "stdout.log")
            stderr_path = os.path.join(LOGS_DIR, "stderr.log")
            with open(stdout_path, "a") as out_f, open(stderr_path, "a") as err_f:
                process = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=out_f,
                    stderr=err_f,
                    cwd=ROOT_DIR,
                    start_new_session=True,
                )
                spawned_pid = process.pid
                async with state_lock:
                    state["active_pid"] = process.pid
                logger.info(f"{SERVICE_LABEL} pipeline running with PID {process.pid}")

                EXEC_TRACKER.record_start(
                    sheet=settings.SERVICE_NAME,
                    sheet_id=target_sheet,
                    start_row=effective_start_row,
                    mode=request.mode,
                    pid=process.pid,
                )

                try:
                    _atomic_write_json(
                        ACTIVE_FILE,
                        {
                            "sheet": settings.SERVICE_NAME,
                            "active": True,
                            "pid": process.pid,
                            "create_time": _get_proc_create_time(process.pid),
                            "start_time": state["start_time"],
                        },
                    )
                except Exception:
                    pass

                await process.wait()

            saved_post = EXEC_TRACKER.get_state() or {}
            was_user_cancelled = (
                state.get("is_stopping")
                or os.path.exists(STOP_FILE)
                or saved_post.get("termination_reason") == "user_cancelled"
            )
            if was_user_cancelled:
                logger.info(f"{SERVICE_LABEL} pipeline stopped gracefully by user")
                EXEC_TRACKER.record_user_stop()
                async with state_lock:
                    state["status"] = "stopped"
            elif is_5am_ist_cutoff() or saved_post.get("termination_reason") == "cutoff_5am":
                logger.warning(f"{SERVICE_LABEL} pipeline stopped due to 12:00 AM IST daily cutoff")
                EXEC_TRACKER.record_5am_cutoff()
                async with state_lock:
                    state["status"] = "idle"
            elif process.returncode == 0:
                # Trust main.py's completion guard: only mark succeeded if main.py didn't exit early on cutoff/0-rows
                if saved_post.get("status") == "completed" or saved_post.get("termination_reason") == "completed":
                    logger.info(f"{SERVICE_LABEL} pipeline completed successfully")
                    async with state_lock:
                        state["status"] = "succeeded"
                else:
                    logger.warning(
                        f"⚠️ {SERVICE_LABEL} pipeline exited 0 without recording completion "
                        f"(state={saved_post.get('status')}/{saved_post.get('termination_reason')}); keeping idle/resumable."
                    )
                    async with state_lock:
                        state["status"] = "idle"
            else:
                logger.error(f"{SERVICE_LABEL} pipeline exited with code {process.returncode}")
                EXEC_TRACKER.record_external_failure(process.returncode)
                async with state_lock:
                    state["status"] = "failed"
                should_resume, saved_state = EXEC_TRACKER.should_auto_resume()
                if should_resume and saved_state:
                    cnt = EXEC_TRACKER.increment_retry_count()
                    backoff_sec = min(120, 20 * cnt)
                    logger.warning(
                        f"🚨 Pipeline terminated abnormally (code {process.returncode}). "
                        f"Autonomous Smart Resume scheduled in {backoff_sec}s (attempt {cnt}/{EXEC_TRACKER.MAX_AUTO_RETRIES})..."
                    )
                    asyncio.create_task(_delayed_smart_resume(request, backoff_sec))

        except Exception as e:
            logger.error(f"Pipeline execution error: {e}", exc_info=True)
            EXEC_TRACKER.record_external_failure(-1)
            async with state_lock:
                state["status"] = "failed"
        finally:
            async with state_lock:
                if state.get("current_task") == "pipeline":
                    state["current_task"] = None
                if spawned_pid is None or state.get("active_pid") == spawned_pid:
                    state["active_pid"] = None
                state["is_stopping"] = False
                if state.get("active_pipeline_task") is asyncio.current_task():
                    state["active_pipeline_task"] = None
            if os.path.exists(STOP_FILE):
                try:
                    os.remove(STOP_FILE)
                except Exception:
                    pass
            if os.path.exists(ACTIVE_FILE):
                try:
                    remove_active = True
                    if spawned_pid is not None:
                        with open(ACTIVE_FILE, "r") as af:
                            adata = json.load(af)
                        if adata.get("pid") and int(adata.get("pid")) != int(spawned_pid):
                            remove_active = False
                    if remove_active:
                        os.remove(ACTIVE_FILE)
                except Exception:
                    pass

    async def _delayed_smart_resume(req: Any, delay_sec: int):
        """Waits for boot/crash settle buffer, then autonomously resumes pipeline from Row 3."""
        try:
            logger.info(f"⏳ Waiting {delay_sec}s buffer before autonomous smart resume...")
            await asyncio.sleep(delay_sec)
            if is_drain_resume_cutoff_window() or is_5am_ist_cutoff():
                logger.warning("23:40-00:05 IST blackout active during resume delay. Postponing resume.")
                return
            async with state_lock:
                if state["status"] in ("running", "stopping") or state.get("current_task") is not None:
                    logger.info("Pipeline or clear_and_fetch already active. Skipping auto-resume.")
                    return
                if state.get("midnight_maintenance_in_progress"):
                    logger.info("Midnight maintenance active. Skipping auto-resume.")
                    return
                state["precrawl_recheck_requested"] = True
            logger.info(f"🚀 Autonomously resuming pipeline: start_row={req.start_row}, mode={req.mode}, sheet_id={req.sheet_id}")
            await run_pipeline_task(req)
        finally:
            async with state_lock:
                state["startup_resume_pending"] = False

    async def run_clear_and_fetch_task(sheet_id: str, force: bool = False):
        today_ist = get_now_ist().strftime("%Y-%m-%d")

        # Hard Same-Day Clear Protection: NEVER wipe an already-ingested sheet on non-forced recovery!
        if not force and has_ingested_today_marker(BASE_DIR, today_ist):
            logger.warning(
                f"🛡️ [Same-Day Clear Protection] Logs/.ingested_{today_ist}.done already exists for {SERVICE_LABEL}. "
                "Refusing to clear sheet; resuming pipeline from Row 3 instead!"
            )
            await run_pipeline_task(run_request_cls(start_row=3, mode="full", sheet_id=sheet_id))
            return

        async with state_lock:
            if state.get("current_task") is not None:
                logger.info(
                    f"ℹ️ Task '{state.get('current_task')}' already active for {SERVICE_LABEL}. Skipping clear_and_fetch."
                )
                return
            if state.get("status") in ("running", "stopping") or (
                state.get("active_pid") and is_pid_alive(int(state["active_pid"]))
            ):
                logger.info(f"ℹ️ Pipeline already active for {SERVICE_LABEL}. Skipping clear_and_fetch.")
                return
            state["current_task"] = "clear_and_fetch"

        start_pipeline_after = False
        count = 0
        try:
            # Missed-midnight recovery hook: if host was offline across 00:00-00:05 IST,
            # snapshot yesterday's sheet + rotate cache BEFORE clearing for today!
            if not force and not is_midnight_stage_done(BASE_DIR, "snapshot", today_ist):
                has_prior_data = LocalSheetCache.has_data_rows(CACHE_FILE) or os.path.exists(
                    os.path.join(BASE_DIR, "local_sheet.csv")
                )
                if has_prior_data:
                    logger.warning(
                        f"🛡️ [Missed-Midnight Recovery] Capturing yesterday's MIS snapshot & rotating cache "
                        f"before {today_ist} ingestion on {SERVICE_LABEL}..."
                    )
                    maint_ok = await _run_midnight_maintenance_for_date(today_ist, get_now_ist())
                    if not maint_ok:
                        logger.error(
                            f"❌ [Missed-Midnight Recovery] Snapshot/cleanup failed on {SERVICE_LABEL}; "
                            "aborting clear_and_fetch to prevent data loss!"
                        )
                        return

            if os.getenv("ENABLE_PYTHON_LEGACY_MIS_WRITER", "false").strip().lower() == "true":
                try:
                    from fwd_engine.reporting.mis_reporter import run_all_daily_mis_updates
                    mis_res = await asyncio.to_thread(run_all_daily_mis_updates)
                    logger.info(f"📊 Daily MIS updates completed: {mis_res}")
                except Exception as mis_err:
                    logger.warning(f"⚠️ Daily MIS update error (continuing clear-and-fetch): {mis_err}")

            precrawl_csv = os.path.join(BASE_DIR, "next_day_pre_crawl.csv")
            folder_name = get_sheet_rel_dir(SHEET_NUM)

            from fwd_engine.ingestion.advance_precrawl import check_precrawl_csv_target_date, load_precrawl_to_sheet

            use_precrawl = False
            if os.path.exists(precrawl_csv):
                pc_action, pc_reason = check_precrawl_csv_target_date(BASE_DIR, today_ist=today_ist)
                if pc_action == "consume":
                    use_precrawl = True
                elif pc_action == "preserve_for_tomorrow":
                    logger.warning(
                        f"🛡️ [Pre-Crawl Protection] Preserving {precrawl_csv} untouched ({pc_reason}); "
                        "falling back to live Tracxn ingestion!"
                    )
                else:
                    logger.warning(
                        f"🧹 [Pre-Crawl Stale Cleanup] Quarantine/skipping stale {precrawl_csv} ({pc_reason}); "
                        "falling back to live Tracxn ingestion."
                    )

            if use_precrawl:
                logger.info(f"📂 Loading verified pre-crawl CSV ({precrawl_csv}) for {today_ist} into {sheet_id}...")
                count = await asyncio.to_thread(load_precrawl_to_sheet, sheet_id, folder_name)
                logger.info(f"✅ Pre-crawl load returned {count} domains for sheet {sheet_id}.")
            else:
                logger.info(f"ℹ️ Running live Tracxn ingestion for {SERVICE_LABEL} ({sheet_id})...")
                from fwd_engine.ingestion.tracxn_domain_ingestor import TracxnDomainIngestor
                ingestor = TracxnDomainIngestor()
                sheet_cfg = {
                    "name": f"Sheet {SHEET_NUM} ({SERVICE_LABEL})",
                    "sheet_id": sheet_id,
                    "sheet_num": SHEET_NUM,
                    "folder": get_sheet_rel_dir(SHEET_NUM),
                }
                count = await asyncio.to_thread(ingestor.ingest_domains_for_sheet, sheet_cfg, clear_first=True)
                logger.info(f"✅ Live Ingestion completed for sheet {sheet_id}: {count} domains ingested.")

            is_one_shot = os.getenv("ONE_SHOT_MODE", "false").strip().lower() in ("true", "1", "yes")
            carryover_enabled = os.getenv("ENABLE_DAILY_CARRYOVER", "false").strip().lower() in ("true", "1", "yes")
            if not is_one_shot and carryover_enabled and count and count > 0:
                try:
                    from fwd_engine.ingestion.advance_precrawl import get_gspread_client as get_sync_gspread_client
                    sync_gc = await asyncio.to_thread(get_sync_gspread_client)
                    target_sheet_name = getattr(settings, "CF_EXTRACTING_SHEET_NAME", "") or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
                    carried_over = await asyncio.to_thread(
                        append_carryover_backlog_sync,
                        BACKLOG_MANAGER,
                        sync_gc,
                        sheet_id,
                        target_sheet_name,
                        BASE_DIR,
                        None,
                    )
                    if carried_over > 0:
                        count += carried_over
                except Exception as be:
                    logger.error(f"Error appending carry-over backlog for sheet {sheet_id}: {be}")

            if sheet_id and count and count > 0:
                try:
                    from fwd_engine.ingestion.advance_precrawl import get_gspread_client as get_sync_gspread_client
                    from fwd_engine.core.schema_constants import apply_section_left_borders_sync
                    target_sheet_name = getattr(settings, "CF_EXTRACTING_SHEET_NAME", "") or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
                    def _apply_borders():
                        gc_b = get_sync_gspread_client()
                        ws_b = gc_b.open_by_key(sheet_id).worksheet(target_sheet_name)
                        apply_section_left_borders_sync(ws_b)
                    await asyncio.to_thread(_apply_borders)
                except Exception as b_err:
                    logger.warning(f"Post-ingestion section border update skipped for {sheet_id}: {b_err}")

            if count and count > 0:
                init_prog = {
                    "current": 0,
                    "total": count,
                    "success": 0,
                    "fail": 0,
                    "scraped_count": 0,
                    "tc_success": 0,
                    "nim_count": 0,
                    "gemini_count": 0,
                    "tracxn_count": 0,
                    "eligible_completed": 0,
                    "phase": "Starting fresh daily batch",
                    "stage_details": f"Ingested {count} fresh domains",
                    "pending_tc": 0,
                    "mode": "full",
                }
                try:
                    _atomic_write_json(PROGRESS_FILE, init_prog)
                except Exception:
                    pass
                async with state_lock:
                    state["progress"] = init_prog

                if is_5am_ist_cutoff():
                    dt = get_now_ist()
                    wait_secs = max(5, (5 - dt.minute) * 60 - dt.second + 2)
                    logger.info(f"⏳ Clear & Fetch completed ({count} domains). Waiting {wait_secs}s for 12:05 AM IST cutoff to pass...")
                    await asyncio.sleep(wait_secs)

                start_pipeline_after = True
            else:
                logger.warning(
                    f"⚠️ Clear & Fetch returned {count} domains for {SERVICE_LABEL}. "
                    "Downstream pipeline skipped (Daily Guardian will auto-retry once preceding sheet populates)."
                )
        except Exception as e:
            logger.error(f"❌ Clear & Fetch failed for sheet {sheet_id}: {e}", exc_info=True)
        finally:
            async with state_lock:
                if state.get("current_task") == "clear_and_fetch":
                    state["current_task"] = None

        if start_pipeline_after:
            logger.info(f"🚀 Auto-starting discovery engine pipeline for sheet {sheet_id} (start_row=3, mode=full)...")
            EXEC_TRACKER.reset_retry_count()
            pipeline_req = run_request_cls(start_row=3, mode="full", sheet_id=sheet_id)
            await run_pipeline_task(pipeline_req)

    def _get_status_response():
        prog_disk = None
        try:
            if os.path.exists(PROGRESS_FILE):
                with open(PROGRESS_FILE, "r") as f:
                    prog_disk = json.load(f)
        except Exception:
            pass
        if isinstance(prog_disk, dict):
            state["progress"] = prog_disk

        is_stopping = state.get("is_stopping", False)
        current_status = "stopping" if (is_stopping and state["status"] in ("running", "stopping")) else state["status"]
        worker_identity = os.environ.get("WORKER_IDENTITY", os.uname().nodename)
        is_vishnu = "vishnu" in worker_identity.lower() or "vishnu" in os.getenv("USER", "").lower()

        active_sheets = get_device_active_sheets()
        max_sheets = 999 if is_vishnu else 2

        prog = state.get("progress", {})
        curr_phase = prog.get("phase", "Running" if state["status"] in ("running", "stopping") else "Idle")

        from fwd_engine.core.key_manager import get_sheet_all_nim_keys, get_sheet_tracxn_tokens
        raw_tc_tokens = get_sheet_tracxn_tokens(SHEET_NUM, include_idle_sibling=True)
        if not raw_tc_tokens and getattr(settings, "Tracxn_API_Token", None):
            raw_tc_tokens = [settings.Tracxn_API_Token]
        total_tc_keys = len(get_sheet_tracxn_tokens(SHEET_NUM, include_idle_sibling=False)) or len(raw_tc_tokens) or 4
        active_tc = prog.get("active_tc_keys", 0) or len(raw_tc_tokens) or total_tc_keys

        all_gemini_keys = list(
            dict.fromkeys(
                [
                    k.strip()
                    for env_name in ("GEMINI_API_KEYS", "GEMINI_API_KEY", "GEMINI_TOKEN")
                    for k in os.getenv(env_name, "").split(",")
                    if k.strip()
                ]
            )
        )
        total_gemini_keys = len(all_gemini_keys) or 1
        active_gemini = prog.get("active_gemini_keys", 0) or total_gemini_keys

        sheet_nim_keys = get_sheet_all_nim_keys(SHEET_NUM, include_idle_sibling=True)
        active_nim = prog.get("active_nim_keys", 0) or (len(sheet_nim_keys) if sheet_nim_keys else 17)

        active_workers_count = prog.get("active_workers", 48 if state["status"] in ("running", "stopping") else 0)
        nim_w = prog.get("nim_workers", 16)
        down_w = prog.get("downstream_workers", 32)
        if state["status"] in ("running", "stopping"):
            workers_phase = f"{active_workers_count} workers ({nim_w} NIM + {down_w} Gemini/Tracxn)"
        elif "Review" in curr_phase or "Phase 3" in curr_phase:
            workers_phase = "14 review workers"
        elif "Phase 4" in curr_phase or "Ingestion" in curr_phase:
            workers_phase = "Batch writer (size 100)"
        else:
            workers_phase = "0 (Idle)"

        try:
            import psutil
            cpu_pct = round(psutil.cpu_percent(interval=None), 1)
            mem_pct = round(psutil.virtual_memory().percent, 1)
            dev_health = "HEALTHY" if cpu_pct < 85 and mem_pct < 85 else "THROTTLED"
        except Exception:
            cpu_pct, mem_pct, dev_health = 0.0, 0.0, "UNKNOWN"

        stage_details = prog.get("stage_details", "")
        current_val = prog.get("current", 0)
        total_val = prog.get("total", 0)
        success_val = prog.get("success", 0)
        fail_val = prog.get("fail", 0)

        scraped_count = prog.get("scraped_count")
        nim_count = prog.get("nim_count")
        gemini_count = prog.get("gemini_count")
        tracxn_count = prog.get("tracxn_count")

        if tracxn_count is None:
            m_already = re.search(r"(\d+)\s+already completed", stage_details)
            m_comp = re.search(r"(\d+)/\d+\s+fully completed", stage_details)
            if m_comp:
                tracxn_count = int(m_comp.group(1))
            elif m_already:
                tracxn_count = int(m_already.group(1))
            else:
                tracxn_count = current_val

        if nim_count is None:
            m_nim = re.search(r"(\d+)/\d+\s+summarized", stage_details)
            m_already_sum = re.search(r"(\d+)\s+already summarized", stage_details)
            if m_nim:
                nim_count = int(m_nim.group(1))
            elif m_already_sum:
                nim_count = int(m_already_sum.group(1))
            else:
                nim_count = 0

        if gemini_count is None:
            gemini_count = 0

        tc_success = prog.get("tc_success")
        if tc_success is None:
            m_tc_succ = re.search(r"(\d+)\s+success", stage_details, re.IGNORECASE)
            if m_tc_succ:
                tc_success = int(m_tc_succ.group(1))
            else:
                tc_success = success_val if (success_val is not None and success_val != scraped_count) else scraped_count

        if scraped_count is None:
            m_tc = re.search(r"(\d+)\s+resolved", stage_details, re.IGNORECASE)
            if m_tc:
                scraped_count = int(m_tc.group(1))
            else:
                scraped_count = tc_success if tc_success is not None else (success_val if success_val is not None else 0)

        completed_count = prog.get("fully_completed", tracxn_count if tracxn_count is not None else current_val)

        if tracxn_count is not None and (gemini_count is None or tracxn_count > gemini_count):
            gemini_count = tracxn_count

        if nim_count is not None and nim_count > 0:
            gemini_count = min(gemini_count if gemini_count is not None else 0, nim_count)
            tracxn_count = min(tracxn_count if tracxn_count is not None else 0, gemini_count)
            completed_count = min(completed_count, tracxn_count)

        if total_val >= 1000:
            scraped_count = min(scraped_count if scraped_count is not None else 0, total_val)
            tc_success = min(tc_success if tc_success is not None else 0, total_val)
            nim_count = min(nim_count if nim_count is not None else 0, total_val)
            gemini_count = min(gemini_count if gemini_count is not None else 0, total_val)
            tracxn_count = min(tracxn_count if tracxn_count is not None else 0, total_val)
            completed_count = min(completed_count, total_val)

        today_ist_str = get_now_ist().strftime("%Y-%m-%d")
        ingested_date_ist = ""
        try:
            today_marker = os.path.join(LOGS_DIR, f".ingested_{today_ist_str}.done")
            if os.path.exists(today_marker):
                ingested_date_ist = today_ist_str
            elif os.path.isdir(LOGS_DIR):
                marker_dates = [
                    fname[10:20]
                    for fname in os.listdir(LOGS_DIR)
                    if fname.startswith(".ingested_") and fname.endswith(".done") and len(fname) == 25
                ]
                if marker_dates:
                    ingested_date_ist = max(marker_dates)
        except Exception:
            ingested_date_ist = ""

        run_date_ist = ""
        try:
            exec_st = EXEC_TRACKER.get_state() or {}
            run_date_ist = str(exec_st.get("date_ist") or "").strip()
            if not run_date_ist:
                st_ts = str(exec_st.get("start_time_ist") or "").strip()
                if len(st_ts) >= 10:
                    run_date_ist = st_ts[:10]
        except Exception:
            run_date_ist = ""

        base_payload = {
            "status": current_status,
            "active": state["status"] in ("running", "stopping"),
            "current_task": state.get("current_task"),
            "ingested_date_ist": ingested_date_ist,
            "run_date_ist": run_date_ist,
            "is_stopping": is_stopping,
            "progress_current": completed_count,
            "progress_total": total_val,
            "progress_success": tc_success,
            "progress_fail": fail_val,
            "scraped_count": scraped_count,
            "tc_success": tc_success,
            "nim_count": nim_count,
            "gemini_count": gemini_count,
            "tracxn_count": completed_count,
            "fully_completed": completed_count,
            "pf_completed": prog.get("pf_completed", completed_count),
            "phase": curr_phase,
            "stage_details": stage_details,
            "pending_tc": prog.get("pending_tc", 0),
            "pipeline_mode": prog.get("mode", ""),
            "active_tc_keys": active_tc,
            "total_tc_keys": total_tc_keys,
            "active_nim_keys": active_nim,
            "total_nim_keys": len(sheet_nim_keys) or 17,
            "active_gemini_keys": active_gemini,
            "total_gemini_keys": total_gemini_keys,
            "workers_per_phase": workers_phase,
            "active_workers": active_workers_count,
            "cpu_percent": cpu_pct,
            "memory_percent": mem_pct,
            "device_health": dev_health,
            "workerName": f"{worker_identity}-{SERVICE_LABEL}-Pipeline",
            "sheet_id": settings.CF_SHEET_ID,
            "device_active_sheets": active_sheets,
            "device_max_sheets": max_sheets,
        }
        if "eligible_completed" in prog:
            base_payload["eligible_completed"] = prog["eligible_completed"]
        return build_sheet_status_payload(BASE_DIR, raw_progress=base_payload, cache=None)

    async def _daily_5am_ist_watchdog():
        last_precrawl_date = None
        last_precrawl_check_ts = 0.0
        precrawl_in_flight = False
        last_auto_start_attempt_ts = 0.0
        last_hygiene_ts = time.monotonic()
        sheet_num = SHEET_NUM
        logger.info(
            f"🕒 [{SERVICE_LABEL}] Daily 12:00 AM IST Watchdog initialized "
            "(State-Driven Midnight Gate, Post-Resume Pre-Crawl, 23:00 Scrape / 23:30 NIM / 23:40 Resume / 23:45 Tracxn)."
        )
        while True:
            try:
                now_ist = get_now_ist()
                current_date_str = now_ist.strftime("%Y-%m-%d")

                # 0. Flush flag maintenance FIRST (before any slow HTTP probes!)
                if is_nim_drain_cutoff_window(now_ist):
                    if not os.path.exists(FLUSH_FILE):
                        try:
                            with open(FLUSH_FILE, "w") as f:
                                f.write(f"flush_requested_at={now_ist.isoformat()}")
                            logger.warning("🚨 [23:30 IST Watchdog] Created .flush_requested to halt predictions!")
                        except Exception as fe:
                            logger.error(f"Error creating .flush_requested: {fe}")
                elif not is_5am_ist_cutoff(now_ist):
                    if os.path.exists(FLUSH_FILE):
                        try:
                            os.remove(FLUSH_FILE)
                            logger.info("Cleared stale .flush_requested outside 23:30-00:05 IST window.")
                        except Exception:
                            pass

                # 1. Midnight Rollover Maintenance (disk-marker idempotent & state-gated)
                if is_5am_ist_cutoff(now_ist):
                    await _run_midnight_maintenance_for_date(current_date_str, now_ist)

                # 2. Post-Resume Self-Healing Single-Coordinator Advance Pre-Crawl
                if state.get("precrawl_recheck_requested"):
                    state["precrawl_recheck_requested"] = False
                    last_precrawl_date = None
                    last_precrawl_check_ts = 0.0

                is_one_shot = os.getenv("ONE_SHOT_MODE", "false").strip().lower() in ("true", "1", "yes")
                if (
                    not is_one_shot
                    and sheet_num in (1, 3)
                    and last_precrawl_date != current_date_str
                    and not precrawl_in_flight
                    and not state.get("midnight_maintenance_in_progress")
                    and not is_tc_gen_cutoff_window(now_ist)
                ):
                    from fwd_engine.ingestion.fleet_orchestrator import (
                        are_all_fleet_engines_running_today,
                        audit_fleet_staged_health,
                        is_post_resume_precrawl_window,
                        is_primary_precrawl_in_progress,
                    )
                    if is_post_resume_precrawl_window(now_ist, sheet_num=sheet_num) and (
                        time.monotonic() - last_precrawl_check_ts
                    ) >= 60.0:
                        last_precrawl_check_ts = time.monotonic()
                        any_staging_active = await is_primary_precrawl_in_progress(primary_sheet_num=1)
                        if not any_staging_active:
                            all_staged_ok, missing_sheets, _, staged_dups = await audit_fleet_staged_health(
                                today_iso=current_date_str
                            )
                            if all_staged_ok:
                                last_precrawl_date = current_date_str
                                logger.info(
                                    f"✅ [Post-Resume Advance Pre-Crawl] All 4 sheets cleanly staged for "
                                    f"{current_date_str} with 0 overlaps."
                                )
                            else:
                                local_st = await asyncio.to_thread(_get_status_response)
                                all_ready, ready_reason = await are_all_fleet_engines_running_today(
                                    today_iso=current_date_str,
                                    local_status_overrides={sheet_num: local_st},
                                )
                                if all_ready:
                                    precrawl_in_flight = True
                                    role_label = (
                                        "Primary Coordinator (Sheet 1)"
                                        if sheet_num == 1
                                        else "HA Fallback Coordinator (Sheet 3)"
                                    )
                                    logger.info(
                                        f"🌟 [Post-Resume Advance Pre-Crawl] {role_label} verified all 4 engines ready for "
                                        f"{current_date_str} ({ready_reason}); healing sheets {missing_sheets} (overlaps={staged_dups})..."
                                    )
                                    target_date_for_run = current_date_str

                                    async def _run_post_resume_precrawl(run_date: str = target_date_for_run):
                                        nonlocal last_precrawl_date, precrawl_in_flight, last_precrawl_check_ts
                                        try:
                                            from fwd_engine.ingestion.fleet_orchestrator import orchestrate_fleet_precrawl_relay
                                            report = await orchestrate_fleet_precrawl_relay()
                                            sheets_rep = report.get("sheets", {}) if isinstance(report, dict) else {}
                                            total_claimed = sum(
                                                int(v.get("domains_claimed", 0))
                                                for v in sheets_rep.values()
                                                if isinstance(v, dict)
                                            )
                                            all_4_populated = all(
                                                int((sheets_rep.get(n) or {}).get("domains_claimed", 0)) > 0
                                                for n in (1, 2, 3, 4)
                                            )
                                            dups_found = (
                                                int(report.get("duplicates_across_sheets", 0))
                                                if isinstance(report, dict)
                                                else 0
                                            )
                                            rep_status = (report.get("status") or "") if isinstance(report, dict) else ""
                                            if rep_status == "already_running":
                                                logger.info("ℹ️ [Post-Resume Advance Pre-Crawl] Relay already running.")
                                            elif rep_status != "partial" and all_4_populated and dups_found == 0:
                                                last_precrawl_date = run_date
                                                logger.info(
                                                    f"✅ [Post-Resume Advance Pre-Crawl] Complete "
                                                    f"({total_claimed:,} domains, 0 overlaps)."
                                                )
                                            else:
                                                # Self-heal retry in 10 min (60s base + 540s cooldown = 600s)
                                                last_precrawl_check_ts = time.monotonic() + 540.0
                                                logger.warning(
                                                    f"⚠️ [Post-Resume Advance Pre-Crawl] Partial/incomplete "
                                                    f"(status={rep_status}, all_4={all_4_populated}, dups={dups_found}); "
                                                    "will retry in 10 min."
                                                )
                                        except Exception as pce:
                                            last_precrawl_check_ts = time.monotonic() + 540.0
                                            logger.error(f"❌ [Post-Resume Advance Pre-Crawl] Failed: {pce}", exc_info=True)
                                        finally:
                                            precrawl_in_flight = False

                                    asyncio.create_task(_run_post_resume_precrawl())

                # 3. Periodic hourly temp-artifact & orphan-browser hygiene
                if (time.monotonic() - last_hygiene_ts) >= 3600.0:
                    last_hygiene_ts = time.monotonic()
                    try:
                        await asyncio.to_thread(run_periodic_hygiene, get_runtime_root(), 60.0, 30.0, False, 7)
                    except Exception as he:
                        logger.debug(f"Hourly hygiene check skipped: {he}")

                # 4. Autonomous Daily Guardian (HARD SAME-DAY CLEAR PROTECTION!)
                saved_exec_state = EXEC_TRACKER.get_state()
                should_start_today, start_reason = should_trigger_daily_guardian(
                    saved_exec_state, state, current_dt=now_ist, base_dir=BASE_DIR
                )
                if should_start_today:
                    now_ts = time.time()
                    if now_ts - last_auto_start_attempt_ts >= 60:
                        last_auto_start_attempt_ts = now_ts
                        if start_reason.startswith("today_") or has_ingested_today_marker(BASE_DIR, current_date_str):
                            logger.info(
                                f"🌟 [Autonomous Daily Guardian] Same-day recovery ({start_reason}) for {current_date_str} "
                                f"at {now_ist.strftime('%H:%M:%S')} IST -> RESUMING Row 3 (NEVER clearing sheet!)..."
                            )
                            asyncio.create_task(
                                run_pipeline_task(run_request_cls(start_row=3, mode="full", sheet_id=settings.CF_SHEET_ID))
                            )
                        else:
                            logger.info(
                                f"🌟 [Autonomous Daily Guardian] New-day batch start ({start_reason}) for "
                                f"{current_date_str} at {now_ist.strftime('%H:%M:%S')} IST..."
                            )
                            asyncio.create_task(run_clear_and_fetch_task(settings.CF_SHEET_ID, force=False))

                # 5. Autonomous Self-Healing Pipeline Launcher (strictly gated on startup lock, midnight lock & current_task)
                if (
                    not is_drain_resume_cutoff_window(now_ist)
                    and not is_5am_ist_cutoff(now_ist)
                    and not state.get("startup_resume_pending")
                    and not state.get("midnight_maintenance_in_progress")
                ):
                    if state.get("active_pid") is None and state.get("current_task") is None:
                        exec_term = (saved_exec_state or {}).get("termination_reason")
                        exec_st = (saved_exec_state or {}).get("status")
                        retry_cnt = int((saved_exec_state or {}).get("retry_count") or 0)
                        if (
                            state.get("status") in ("succeeded", "stopped")
                            or exec_st == "completed"
                            or exec_term in ("completed", "user_cancelled")
                            or retry_cnt >= ExecutionTracker.MAX_AUTO_RETRIES
                        ):
                            pass
                        else:
                            prog = state.get("progress", {})
                            total_domains = prog.get("total", 0)
                            current_done = prog.get("fully_completed", 0) or prog.get("current", 0)
                            if total_domains > 0 and current_done < total_domains and has_ingested_today_marker(BASE_DIR, current_date_str):
                                now_ts = time.time()
                                if now_ts - last_auto_start_attempt_ts >= 60:
                                    last_auto_start_attempt_ts = now_ts
                                    logger.info(
                                        f"🌟 [Self-Healing Watchdog] Unfinished today batch "
                                        f"({current_done}/{total_domains}). Resuming from Row 3..."
                                    )
                                    asyncio.create_task(
                                        run_pipeline_task(run_request_cls(start_row=3, mode="full", sheet_id=settings.CF_SHEET_ID))
                                    )

                # 6. Supervisor check: ONLY intervene if active_pid died AND run_pipeline_task isn't already handling exit!
                active_pid = state.get("active_pid")
                pipe_task = state.get("active_pipeline_task")
                pipe_task_done = (pipe_task is None) or pipe_task.done()
                if (
                    active_pid
                    and pipe_task_done
                    and not is_pid_alive(int(active_pid))
                    and state.get("status") == "running"
                    and not state.get("is_stopping")
                ):
                    logger.warning(f"🚨 Supervisor watchdog detected orphaned dead PID {active_pid}.")
                    EXEC_TRACKER.record_external_failure(-1)
                    async with state_lock:
                        state["status"] = "failed"
                        state["active_pid"] = None
                        if state.get("current_task") == "pipeline":
                            state["current_task"] = None
                    should_resume, saved_state = EXEC_TRACKER.should_auto_resume()
                    if should_resume and saved_state:
                        saved_sid = (saved_state.get("sheet_id") or "").strip()
                        current_sid = (settings.CF_SHEET_ID or "").strip()
                        if saved_sid and current_sid and saved_sid != current_sid:
                            EXEC_TRACKER.record_user_stop()
                        else:
                            cnt = EXEC_TRACKER.increment_retry_count()
                            req = run_request_cls(
                                start_row=3,
                                mode=saved_state.get("mode", "full"),
                                sheet_id=settings.CF_SHEET_ID,
                            )
                            asyncio.create_task(_delayed_smart_resume(req, min(120, 20 * cnt)))

                await asyncio.sleep(15)
            except Exception as e:
                logger.error(f"Exception in _daily_5am_ist_watchdog: {e}")
                await asyncio.sleep(15)

    async def _manual_ie_monitor_loop():
        """Detached 5-min loop syncing completed P0 IE clear times (Sheet 1 primary, Sheet 3 HA fallback)."""
        if not get_sheet_id("MANUAL_ROSTER_SHEET_ID"):
            logger.info("ℹ️ [Manual IE Monitor] MANUAL_ROSTER_SHEET_ID unset; skipping IE monitor loop.")
            return
        await asyncio.sleep(45)
        try:
            from fwd_engine.enrichment.ie_router import run_ie_clear_time_monitor
            from fwd_engine.pipeline.engine import get_gspread_client, get_gspread_client_backup
            agc = await get_gspread_client() or await get_gspread_client_backup()
            if SHEET_NUM == 3:
                # Sheet 3 only runs IE monitor ticks when Sheet 1 is unreachable
                import httpx
                from fwd_engine.ingestion.fleet_orchestrator import get_auth_headers, get_node_url
                while True:
                    s1_alive = False
                    try:
                        async with httpx.AsyncClient(timeout=15.0, verify=False) as client:
                            r = await client.get(f"{get_node_url(1)}/discovery/health", headers=get_auth_headers())
                            s1_alive = r.status_code == 200
                    except Exception:
                        s1_alive = False
                    if not s1_alive:
                        logger.info("🩺 [Sheet 3 HA] Sheet 1 unreachable; running fallback IE clear-time monitor tick.")
                        await run_ie_clear_time_monitor(agc, interval_seconds=300, max_iterations=1)
                    await asyncio.sleep(300)
            else:
                await run_ie_clear_time_monitor(agc, interval_seconds=300)
        except Exception as err:
            logger.error(f"❌ [Manual IE Monitor] Stopped unexpectedly: {err}", exc_info=True)

    async def _auto_migrate_ops_62col_on_startup(target_sheet_id: str = "") -> None:
        def _sync_migrate() -> None:
            from fwd_engine.pipeline.engine import get_gspread_client_General
            from fwd_engine.core.schema_constants import ensure_operations_62col_schema
            sid = target_sheet_id or getattr(settings, "CF_SHEET_ID", "")
            tab = getattr(settings, "CF_EXTRACTING_SHEET_NAME", "") or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
            if not sid:
                return
            gc = get_gspread_client_General()
            sh = gc.open_by_key(sid)
            ws = sh.worksheet(tab)
            asyncio.run(ensure_operations_62col_schema(ws))

        try:
            await asyncio.to_thread(_sync_migrate)
        except Exception as mig_err:
            logger.warning(f"Startup 62-col migration preflight skipped/deferred: {mig_err}")

    async def _startup_precrawl_check() -> None:
        """Resumes incomplete TC Job ID generation ONLY safely outside midnight/cutoff/clear_and_fetch."""
        await asyncio.sleep(20)
        try:
            now_ist = get_now_ist()
            if is_tc_gen_cutoff_window(now_ist) or (now_ist.hour == 0 and now_ist.minute < 15):
                return
            if state.get("current_task") == "clear_and_fetch" or state.get("midnight_maintenance_in_progress"):
                return
            from fwd_engine.ingestion.advance_precrawl import resume_incomplete_precrawl_if_needed
            folder_name = get_sheet_rel_dir(SHEET_NUM)
            await resume_incomplete_precrawl_if_needed(SHEET_NUM, folder_name)
        except Exception as pc_err:
            logger.warning(f"Startup pre-crawl upgrade/resume check skipped: {pc_err}")

    async def startup_event():
        # Clear stale .flush_requested immediately on boot if outside 23:30-00:05 IST
        now_ist = get_now_ist()
        if not is_nim_drain_cutoff_window(now_ist) and not is_5am_ist_cutoff(now_ist):
            if os.path.exists(FLUSH_FILE):
                try:
                    os.remove(FLUSH_FILE)
                    logger.info("🧹 Startup cleared stale .flush_requested file.")
                except Exception:
                    pass

        # CRITICAL ZERO-TIMER LOCK: Check should_auto_resume() & set startup_resume_pending=True
        # SYNCHRONOUSLY before spawning _daily_5am_ist_watchdog() so Watchdog can NEVER race Smart Resume!
        should_resume, saved_state = EXEC_TRACKER.should_auto_resume()
        resume_req = None
        if should_resume and saved_state:
            saved_sid = (saved_state.get("sheet_id") or "").strip()
            current_sid = (settings.CF_SHEET_ID or "").strip()
            if saved_sid and current_sid and saved_sid != current_sid:
                logger.warning(
                    f"🔄 [Option A Cutover] CF_SHEET_ID changed ({saved_sid} -> {current_sid}). "
                    "Skipping auto-resume on legacy sheet."
                )
                EXEC_TRACKER.record_user_stop()
            else:
                state["startup_resume_pending"] = True
                cnt = EXEC_TRACKER.increment_retry_count()
                logger.warning(
                    f"🚨 System Startup: Detected external termination (PID {saved_state.get('active_pid')}, "
                    f"started {saved_state.get('start_time_ist')}). "
                    f"Autonomous Smart Resume locked & initiating in 25s (attempt {cnt}/{EXEC_TRACKER.MAX_AUTO_RETRIES})..."
                )
                resume_req = run_request_cls(
                    start_row=3,
                    mode=saved_state.get("mode", "full"),
                    sheet_id=settings.CF_SHEET_ID,
                )

        asyncio.create_task(asyncio.to_thread(run_periodic_hygiene, get_runtime_root(), 60.0, 30.0, False, 7))
        asyncio.create_task(_auto_migrate_ops_62col_on_startup())
        asyncio.create_task(_daily_5am_ist_watchdog())
        if SHEET_NUM in (1, 3):
            asyncio.create_task(_manual_ie_monitor_loop())
        asyncio.create_task(_startup_precrawl_check())
        if resume_req is not None:
            asyncio.create_task(_delayed_smart_resume(resume_req, 25))

    _startup_hooks.append(startup_event)

    async def _cancel():
        async with state_lock:
            pid = state.get("active_pid")
            cur_st = state.get("status")
            already_stopping = bool(state.get("is_stopping"))
        if pid or cur_st in ("running", "stopping"):
            # Record user stop FIRST (protected by fcntl.flock) and NEVER clear is_stopping/STOP_FILE here!
            EXEC_TRACKER.record_user_stop()
            try:
                with open(STOP_FILE, "w") as f:
                    f.write("stop")
            except Exception:
                pass

            if not pid:
                async with state_lock:
                    state["is_stopping"] = True
                    state["status"] = "stopping"
                return {"status": "stopping", "message": "Stop requested (user_cancelled persisted)."}

            if already_stopping:
                try:
                    await asyncio.to_thread(terminate_process_group, int(pid), 0.0)
                    logger.info(f"Force killed process group for PID {pid} (user double-cancel)")
                except Exception as e:
                    logger.error(f"Failed to force-kill PID {pid}: {e}")
                return {"status": "ok", "message": "Force terminated (user_cancelled preserved)"}

            async with state_lock:
                state["is_stopping"] = True
                state["status"] = "stopping"
            try:
                try:
                    pgid = os.getpgid(int(pid))
                    if pgid != os.getpgid(0) and hasattr(os, "killpg"):
                        os.killpg(pgid, signal.SIGTERM)
                    else:
                        os.kill(int(pid), signal.SIGTERM)
                except Exception:
                    os.kill(int(pid), signal.SIGTERM)
                logger.info(f"Sent SIGTERM to process group for PID {pid}")
            except Exception:
                pass
            return {"status": "stopping", "message": "Graceful stop requested."}

        async with state_lock:
            state["status"] = "idle"
            state["is_stopping"] = False
        return {"status": "ok"}

    def tail_file(filepath: str, max_lines: int = 200) -> str:
        from fwd_engine.core.system_health import tail_log_file
        return tail_log_file(filepath, max_lines=max_lines)

    def _get_logs_response(lines: int = 200, log_type: str = "all"):
        worker_identity = os.environ.get("WORKER_IDENTITY", os.uname().nodename)
        result = {
            "status": "ok",
            "service": settings.SERVICE_NAME,
            "worker": f"{worker_identity}-{settings.SERVICE_NAME}-Pipeline",
            "timestamp": utc_now(),
            "lines_requested": lines,
            "logs": {},
            "available_files": [],
        }

        api_log_file = (
            os.path.join(LOGS_DIR, "api.logs")
            if os.path.exists(os.path.join(LOGS_DIR, "api.logs"))
            else os.path.join(LOGS_DIR, "api.log")
        )
        log_mapping = {
            "discovery": os.path.join(LOGS_DIR, "discovery.log"),
            "stdout": os.path.join(LOGS_DIR, "stdout.log"),
            "stderr": os.path.join(LOGS_DIR, "stderr.log"),
            "api": api_log_file,
        }

        if os.path.exists(LOGS_DIR):
            result["available_files"] = [
                f for f in os.listdir(LOGS_DIR) if os.path.isfile(os.path.join(LOGS_DIR, f))
            ]

        if log_type == "all":
            for k, path in log_mapping.items():
                result["logs"][k] = tail_file(path, lines)
        elif log_type in log_mapping:
            result["logs"][log_type] = tail_file(log_mapping[log_type], lines)
        else:
            custom_path = os.path.join(LOGS_DIR, log_type)
            if os.path.exists(custom_path) and os.path.commonpath([LOGS_DIR, custom_path]) == LOGS_DIR:
                result["logs"][log_type] = tail_file(custom_path, lines)
            else:
                result["logs"][log_type] = f"Log type '{log_type}' not found."

        if os.path.exists(PROGRESS_FILE):
            try:
                with open(PROGRESS_FILE, "r") as f:
                    result["progress"] = json.load(f)
            except Exception:
                pass

        return result

    async def _status_route():
        return await asyncio.to_thread(_get_status_response)

    async def _logs_route(lines: int = 200, log_type: str = "all"):
        return await asyncio.to_thread(_get_logs_response, lines, log_type)

    for prefix in ["/discovery", SHEET_ROUTE_PREFIX]:
        app.add_api_route(
            f"{prefix}/health",
            lambda: {"status": "ok", "service": SERVICE_LABEL, "sheet_num": SHEET_NUM, "timestamp": utc_now()},
            methods=["GET"],
            dependencies=[Depends(verify_token)],
        )
        app.add_api_route(f"{prefix}/status", _status_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/logs", _logs_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/cancel", _cancel, methods=["POST"], dependencies=[Depends(verify_token)])

    from fwd_engine.reporting.mis_snapshot_api import register_mis_snapshot_routes as _register_mis_snapshot_routes

    _register_mis_snapshot_routes(
        app=app,
        prefixes=["/discovery", SHEET_ROUTE_PREFIX],
        base_dir=BASE_DIR,
        sheet_num=SHEET_NUM,
        sheet_id=settings.CF_SHEET_ID,
        verify_token_dep=verify_token,
        engine_name="FWD",
    )

    async def start_pipeline(
        background_tasks: BackgroundTasks,
        req: Optional[SheetRunRequest] = Body(default=None),
    ):
        if is_drain_resume_cutoff_window() or is_5am_ist_cutoff():
            return {
                "status": "error",
                "message": "Cannot start pipeline between 23:40 - 00:05 IST. Nightly cutoff / domain refresh in progress.",
            }

        async with state_lock:
            if state["status"] in ("running", "stopping") or state.get("current_task") is not None:
                return {"status": "error", "message": f"Pipeline or task '{state.get('current_task')}' already active"}

        worker_identity = os.environ.get("WORKER_IDENTITY", os.uname().nodename)
        is_vishnu = "vishnu" in worker_identity.lower() or "vishnu" in os.getenv("USER", "").lower()
        active_sheets = get_device_active_sheets()
        if not is_vishnu and active_sheets >= 2:
            return {
                "status": "busy",
                "message": f"Device capacity reached ({active_sheets}/2 active sheets). Maximum 2 concurrent sheets allowed on this host.",
            }

        eff_req = req if req is not None else SheetRunRequest()
        EXEC_TRACKER.reset_retry_count()
        state["precrawl_recheck_requested"] = True
        background_tasks.add_task(run_pipeline_task, eff_req)
        return {"status": "accepted", "sheet_id": eff_req.sheet_id or settings.CF_SHEET_ID}

    async def clear_and_fetch_domains_route(
        background_tasks: BackgroundTasks,
        req: Optional[SheetRunRequest] = Body(default=None),
    ):
        force = bool(getattr(req, "force", False)) if req is not None else False
        if not force:
            if is_pre_cutoff_window() or is_5am_ist_cutoff():
                return {
                    "status": "error",
                    "message": "Clear & Fetch blocked during 23:00-00:05 IST wind-down/cutoff (pass force=true to override).",
                }
            async with state_lock:
                if state["status"] in ("running", "stopping") or state.get("current_task") is not None:
                    return {
                        "status": "error",
                        "message": "Pipeline or clear_and_fetch already active; cancel first or pass force=true.",
                    }
        target_sheet_id = (req.sheet_id if req else None) or settings.CF_SHEET_ID
        background_tasks.add_task(run_clear_and_fetch_task, target_sheet_id, force)
        return {
            "status": "accepted",
            "message": "Clear and fetch domains initiated in background",
            "sheet_id": target_sheet_id,
            "force": force,
        }

    async def advance_precrawl_route(req: Optional[SheetRunRequest] = Body(default=None)):
        target_sheet_id = (req.sheet_id if req else None) or settings.CF_SHEET_ID
        from fwd_engine.ingestion.advance_precrawl import spawn_advance_precrawl_subprocess
        folder_name = os.path.basename(BASE_DIR)
        pid = spawn_advance_precrawl_subprocess(folder_name, sheet_num=SHEET_NUM, budget=15000)
        return {
            "status": "accepted",
            "message": f"Advance pre-crawl for tomorrow launched as isolated background process (PID {pid}) for {folder_name}",
            "sheet_id": target_sheet_id,
            "pid": pid,
        }

    async def deduplicate_fleet_route():
        from fwd_engine.ingestion.fleet_deduplicator import clean_and_deduplicate_all_sheets
        report = await asyncio.to_thread(clean_and_deduplicate_all_sheets, dry_run=False)
        return {
            "status": "success",
            "message": "Fleet deduplication completed successfully",
            "report": report,
        }

    async def config_status_route():
        from fwd_engine.ai.prompt_store import get_config_cache_status
        from fwd_engine.core.llm_config import build_redacted_config_status
        return {
            "status": "ok",
            "sheet_num": SHEET_NUM,
            "service": SERVICE_LABEL,
            **build_redacted_config_status(),
            "config_cache": await asyncio.to_thread(get_config_cache_status),
        }

    async def config_refresh_route():
        from fwd_engine.ai.prompt_store import ensure_daily_config_synced
        from fwd_engine.ingestion.advance_precrawl import get_gspread_client as get_sync_gc
        def _do_refresh():
            gc_r = get_sync_gc()
            return ensure_daily_config_synced(gc_r, force=True)
        res = await asyncio.to_thread(_do_refresh)
        return {"status": "ok", "sheet_num": SHEET_NUM, "refresh": res}

    async def diagnostics_route():
        from fwd_engine.reporting.analysis_api import build_diagnostics_payload
        return await asyncio.to_thread(
            build_diagnostics_payload,
            base_dir=BASE_DIR,
            sheet_num=SHEET_NUM,
            service_label=SERVICE_LABEL,
            state=dict(state),
        )

    async def analysis_summary_route():
        from fwd_engine.reporting.analysis_api import build_analysis_summary
        return await asyncio.to_thread(build_analysis_summary, BASE_DIR)

    async def analysis_failures_route(limit: int = 50):
        from fwd_engine.reporting.analysis_api import build_analysis_failures
        return await asyncio.to_thread(build_analysis_failures, BASE_DIR, limit)

    async def analysis_domain_route(domain: str, include_raw: bool = False):
        from fwd_engine.reporting.analysis_api import build_domain_inspection
        return await asyncio.to_thread(build_domain_inspection, BASE_DIR, domain, include_raw)

    async def mis_snapshots_list_route():
        from fwd_engine.reporting.mis_snapshot_api import list_mis_snapshot_dates, load_mis_snapshot
        def _gather():
            dates = list_mis_snapshot_dates(BASE_DIR)
            latest = load_mis_snapshot(BASE_DIR, None)
            return {
                "status": "ok",
                "sheet_num": SHEET_NUM,
                "available_dates": dates,
                "latest_date": (latest or {}).get("date") if isinstance(latest, dict) else None,
                "latest_fetched": (latest or {}).get("metrics", {}).get("domains_fetched") if isinstance(latest, dict) else None,
            }
        return await asyncio.to_thread(_gather)

    async def maintenance_rollover_route(req: Optional[MaintenanceRolloverRequest] = Body(default=None)):
        now_ist = get_now_ist()
        today_iso = now_ist.strftime("%Y-%m-%d")
        is_dry = True if (req is None or req.dry_run) else False
        confirm_date = (req.confirm_date or "").strip() if req else ""
        allow_off = bool(req.allow_off_window) if req else False
        in_window = (now_ist.hour == 0 and now_ist.minute <= 15)
        preflight = {
            "sheet_num": SHEET_NUM,
            "today_ist": today_iso,
            "in_midnight_window": in_window,
            "snapshot_done": is_midnight_stage_done(BASE_DIR, "snapshot", today_iso),
            "cleared_done": is_midnight_stage_done(BASE_DIR, "cleared", today_iso),
            "rotated_done": is_midnight_stage_done(BASE_DIR, "rotated", today_iso),
            "cache_has_data": LocalSheetCache.has_data_rows(CACHE_FILE),
        }
        if is_dry:
            return {"status": "ok", "dry_run": True, "executed": False, "preflight": preflight}
        if confirm_date != today_iso:
            raise HTTPException(
                status_code=400,
                detail=f"confirm_date must equal today IST ({today_iso}) to execute rollover.",
            )
        off_window_allowed = os.getenv("FWD_ALLOW_MAINTENANCE_API", "false").strip().lower() in ("1", "true", "yes")
        if not in_window and not (allow_off and off_window_allowed):
            raise HTTPException(
                status_code=403,
                detail="Off-window maintenance rollover blocked (requires midnight window or FWD_ALLOW_MAINTENANCE_API=true).",
            )
        ok = await _run_midnight_maintenance_for_date(today_iso, now_ist)
        return {"status": "ok" if ok else "failed", "dry_run": False, "executed": ok, "today_ist": today_iso}

    for prefix in ["/discovery", SHEET_ROUTE_PREFIX]:
        app.add_api_route(f"{prefix}/start", start_pipeline, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/clear-and-fetch", clear_and_fetch_domains_route, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/fetch-domains", clear_and_fetch_domains_route, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/advance-precrawl", advance_precrawl_route, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/deduplicate", deduplicate_fleet_route, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/config/status", config_status_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/config/refresh", config_refresh_route, methods=["POST"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/diagnostics", diagnostics_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/analysis/summary", analysis_summary_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/analysis/failures", analysis_failures_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/analysis/domain/{{domain}}", analysis_domain_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/mis/snapshots", mis_snapshots_list_route, methods=["GET"], dependencies=[Depends(verify_token)])
        app.add_api_route(f"{prefix}/maintenance/rollover", maintenance_rollover_route, methods=["POST"], dependencies=[Depends(verify_token)])

    @app.get("/fleet/overview", dependencies=[Depends(verify_token)])
    async def fleet_overview_route():
        import httpx
        from fwd_engine.ingestion.fleet_orchestrator import (
            PROD_FLEET_SHEET_NUMS,
            audit_fleet_staged_health,
            get_auth_headers,
            get_node_url,
        )
        today_iso = get_now_ist().strftime("%Y-%m-%d")
        statuses: Dict[int, Any] = {}

        async def _poll_status(client: httpx.AsyncClient, n: int):
            if n == SHEET_NUM:
                return n, await asyncio.to_thread(_get_status_response)
            try:
                r = await client.get(f"{get_node_url(n)}/discovery/status", headers=get_auth_headers())
                return n, (r.json() if r.status_code == 200 else {"error": f"HTTP {r.status_code}"})
            except Exception as exc:
                return n, {"error": str(exc)}

        async with httpx.AsyncClient(timeout=15.0, verify=False) as client:
            res = await asyncio.gather(*(_poll_status(client, n) for n in PROD_FLEET_SHEET_NUMS))
        for n, st in res:
            statuses[n] = st
        staged_ok, missing, clean_map, overlaps = await audit_fleet_staged_health(today_iso=today_iso)
        return {
            "status": "ok",
            "today_ist": today_iso,
            "sheets": statuses,
            "staged_health": {
                "all_healthy": staged_ok,
                "sheets_needing_stage": missing,
                "staged_counts": {str(k): len(v) for k, v in clean_map.items()},
                "cross_sheet_overlaps": overlaps,
            },
        }

    @app.get("/fleet/cache/{domain}", dependencies=[Depends(verify_token)])
    async def get_fleet_cache(domain: str):
        clean_d = str(domain).strip().lower()
        rec = await asyncio.to_thread(_get_fresh_cache_record, clean_d)
        if rec:
            return {"status": "ok", "found": True, "domain": clean_d, "record": rec}
        return {"status": "ok", "found": False, "domain": clean_d, "record": None}

    @app.post("/fleet/co-process/nim-summarize", dependencies=[Depends(verify_token)])
    async def co_process_nim_summarize(req: FleetSummarizeRequest):
        results = []
        try:
            from fwd_engine.pipeline.engine import Nvidia_API_ASYNC
        except ImportError:
            Nvidia_API_ASYNC = None

        for item in req.items:
            domain = item.get("domain", "")
            prompt = item.get("prompt", "")
            summary = ""
            success = False
            if Nvidia_API_ASYNC and prompt:
                try:
                    summary = await Nvidia_API_ASYNC(prompt)
                    success = bool(summary and len(summary) > 20)
                except Exception as e:
                    logger.error(f"Peer co-processing failed for {domain}: {e}")
            results.append({"domain": domain, "success": success, "summary": summary})
        return {"status": "ok", "results": results}

    @app.get("/fleet/staged-domains", dependencies=[Depends(verify_token)])
    async def get_sheet_staged_domains():
        folder_name = get_sheet_rel_dir(SHEET_NUM)

        def _read_staged_sync():
            import csv as _csv
            domains = set()
            raw_count = 0
            csv_unique = set()
            staged_date_ist = ""
            ist_tz = get_now_ist().tzinfo
            staged_json = os.path.join(BASE_DIR, "staged_domains.json")
            json_raw_count = 0
            json_unique = set()
            if os.path.exists(staged_json):
                try:
                    if os.path.getsize(staged_json) > 2:
                        staged_date_ist = datetime.fromtimestamp(os.path.getmtime(staged_json), tz=ist_tz).strftime("%Y-%m-%d")
                    with open(staged_json, "r", encoding="utf-8") as f:
                        d_list = json.load(f)
                        if isinstance(d_list, list):
                            for d in d_list:
                                if d and str(d).strip():
                                    dl = str(d).strip().lower()
                                    json_raw_count += 1
                                    json_unique.add(dl)
                                    domains.add(dl)
                except Exception:
                    pass

            precrawl_csv = os.path.join(BASE_DIR, "next_day_pre_crawl.csv")
            counts_by_filter_id: Dict[str, int] = {}
            if os.path.exists(precrawl_csv):
                try:
                    if os.path.getsize(precrawl_csv) > 0:
                        staged_date_ist = datetime.fromtimestamp(os.path.getmtime(precrawl_csv), tz=ist_tz).strftime("%Y-%m-%d")
                    with open(precrawl_csv, "r", encoding="utf-8") as cf:
                        for row in _csv.reader(cf):
                            if row and row[0].strip():
                                dl = row[0].strip().lower()
                                raw_count += 1
                                csv_unique.add(dl)
                                domains.add(dl)
                                fid = row[6].strip() if len(row) > 6 and row[6] else ""
                                if fid:
                                    counts_by_filter_id[fid] = counts_by_filter_id.get(fid, 0) + 1
                except Exception:
                    pass

            if raw_count > 0:
                internal_dups = max(0, raw_count - len(csv_unique))
                eff_raw = raw_count
            else:
                internal_dups = max(0, json_raw_count - len(json_unique))
                eff_raw = json_raw_count
            return list(domains), staged_date_ist, eff_raw, internal_dups, counts_by_filter_id

        dom_list, staged_date_ist, raw_count, internal_duplicates, counts_by_filter_id = await asyncio.to_thread(_read_staged_sync)
        return {
            "status": "ok",
            "sheet": folder_name,
            "count": len(dom_list),
            "raw_count": raw_count,
            "internal_duplicates": internal_duplicates,
            "staged_date_ist": staged_date_ist if dom_list else "",
            "counts_by_filter_id": counts_by_filter_id,
            "domains": dom_list,
        }

    @app.get("/fleet/historical-domains", dependencies=[Depends(verify_token)])
    async def get_sheet_historical_domains(days: int = 7):
        def _load_hist():
            from fwd_engine.ingestion.fleet_deduplicator import DailyProcessedRegistry
            registry = DailyProcessedRegistry()
            return list(registry.get_historical_processed(days=days, include_peer_endpoints=False))

        domains = await asyncio.to_thread(_load_hist)
        return {
            "status": "ok",
            "sheet": os.path.basename(BASE_DIR),
            "days": days,
            "count": len(domains),
            "domains": domains,
        }

    @app.post("/fleet/fetch-and-stage", dependencies=[Depends(verify_token)])
    async def fetch_and_stage_route(req: Optional[FleetFetchAndStageRequest] = Body(default=None)):
        folder_name = get_sheet_rel_dir(SHEET_NUM)
        from fwd_engine.ingestion.fleet_orchestrator import (
            PROD_FLEET_SHEET_NUMS,
            fetch_and_stage_desktop_pair,
            fetch_and_stage_sheet,
            get_peer_staged_domains,
            start_async_fetch_and_stage,
            wait_for_fleet_stage_turn,
        )
        caller_exclusions = {d.strip().lower() for d in (req.exclusions or []) if d} if (req and req.exclusions) else set()
        target_sheets = [int(n) for n in req.target_sheets] if (req and req.target_sheets) else None

        if req and req.async_mode:
            job_info = await start_async_fetch_and_stage(
                SHEET_NUM,
                caller_exclusions,
                build_exclusions_in_background=True,
                target_sheets=target_sheets,
            )
            return JSONResponse(status_code=202, content={"status": "accepted", "sheet": folder_name, **job_info})

        from fwd_engine.ingestion.fleet_orchestrator import initialize_fleet_exclusion_pool
        got_turn = await wait_for_fleet_stage_turn(SHEET_NUM)
        if not got_turn:
            raise HTTPException(status_code=503, detail=f"Sheet {SHEET_NUM} timed out waiting for strict serial stage turn")
        eff_targets = target_sheets or [SHEET_NUM]
        exclusions = await asyncio.to_thread(initialize_fleet_exclusion_pool, None, SHEET_NUM if len(eff_targets) == 1 else None)
        exclusions.update(caller_exclusions)
        other_sheets = [s for s in PROD_FLEET_SHEET_NUMS if s not in eff_targets]
        if other_sheets:
            peer_doms = await get_peer_staged_domains(other_sheets)
            exclusions.update(peer_doms)

        if len(eff_targets) > 1:
            split_map = await fetch_and_stage_desktop_pair(eff_targets, exclusions)
            total_s = sum(len(v) for v in split_map.values())
            return {
                "status": "ok",
                "sheet": folder_name,
                "domains_staged": total_s,
                "domains_staged_by_sheet": {str(k): len(v) for k, v in split_map.items()},
            }
        rows = await fetch_and_stage_sheet(SHEET_NUM, exclusions)
        return {"status": "ok", "sheet": folder_name, "domains_staged": len(rows)}

    @app.get("/fleet/stage-status", dependencies=[Depends(verify_token)])
    async def fleet_stage_status_route():
        from fwd_engine.ingestion.fleet_orchestrator import get_stage_job_status
        return get_stage_job_status(SHEET_NUM)

    @app.post("/fleet/generate-job-ids", dependencies=[Depends(verify_token)])
    async def generate_job_ids_route(req: Optional[GenerateJobIdsRequest] = Body(default=None)):
        folder_name = get_sheet_rel_dir(SHEET_NUM)
        from fwd_engine.ingestion.fleet_orchestrator import dispatch_job_generation_for_sheets
        target_sheets = [int(n) for n in req.sheets] if (req and req.sheets) else [SHEET_NUM]
        await dispatch_job_generation_for_sheets(target_sheets)
        return {
            "status": "ok",
            "sheet": folder_name,
            "sheets": target_sheets,
            "message": "Sequential desktop Tech Crawler Job ID generation dispatched",
        }

    @app.get("/fleet/eligible-domains", dependencies=[Depends(verify_token)])
    async def fleet_eligible_domains_route(date: Optional[str] = None):
        try:
            from fwd_engine.ingestion.advance_precrawl import get_gspread_client as get_sync_gspread_client
            sync_gc = await asyncio.to_thread(get_sync_gspread_client)
        except Exception:
            sync_gc = None
        target_sheet_name = getattr(settings, "CF_EXTRACTING_SHEET_NAME", "") or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
        # Always pass local_cache=None so eligible export reads FRESH discovery_cache.csv from disk!
        return await asyncio.to_thread(
            get_eligible_domains_payload,
            base_dir=BASE_DIR,
            sync_gc=sync_gc,
            sheet_id=settings.CF_SHEET_ID,
            sheet_name=target_sheet_name,
            local_cache=None,
            date_param=date,
        )

    @app.post("/fleet/orchestrate-precrawl", dependencies=[Depends(verify_token)])
    async def orchestrate_precrawl_route():
        from fwd_engine.ingestion.fleet_orchestrator import orchestrate_fleet_precrawl_relay
        return await orchestrate_fleet_precrawl_relay()

    @app.post("/fleet/export-eligible", dependencies=[Depends(verify_token)])
    async def fleet_export_eligible_route(
        background_tasks: BackgroundTasks,
        req: Optional[ExportEligibleRequest] = None,
    ):
        folder_name = os.path.basename(BASE_DIR)
        target_num = req.sheet_num if (req and req.sheet_num) else SHEET_NUM
        snap_date = req.snapshot_date if req else None
        trig_next = req.trigger_next if req else True
        from fwd_engine.reporting.daily_eligible_exporter import export_sheet_eligible_relay_node
        background_tasks.add_task(
            export_sheet_eligible_relay_node,
            sheet_num=target_num,
            snapshot_date=snap_date,
            trigger_next=trig_next,
        )
        return {
            "status": "accepted",
            "sheet_num": target_num,
            "folder": folder_name,
            "message": f"Relay export started in background for node {target_num}",
        }

    @app.get("/mis/published-domains", dependencies=[Depends(verify_token)])
    async def mis_published_domains_route(start_date: str, end_date: str):
        from fwd_engine.reporting.mis_reporter import fetch_published_domains_for_range
        data = await asyncio.to_thread(fetch_published_domains_for_range, start_date, end_date)
        return JSONResponse(content=data, headers={"Access-Control-Allow-Origin": "*"})

    namespace = {
        "app": app,
        "state": state,
        "state_lock": state_lock,
        "BASE_DIR": BASE_DIR,
        "ROOT_DIR": ROOT_DIR,
        "LOGS_DIR": LOGS_DIR,
        "PROGRESS_FILE": PROGRESS_FILE,
        "STOP_FILE": STOP_FILE,
        "FLUSH_FILE": FLUSH_FILE,
        "ACTIVE_FILE": ACTIVE_FILE,
        "CACHE_FILE": CACHE_FILE,
        "ARCHIVE_CACHE_DIR": ARCHIVE_CACHE_DIR,
        "EXEC_STATE_FILE": EXEC_STATE_FILE,
        "EXEC_TRACKER": EXEC_TRACKER,
        "BACKLOG_MANAGER": BACKLOG_MANAGER,
        "SHEET_NUM": SHEET_NUM,
        "SERVICE_LABEL": SERVICE_LABEL,
        "SHEET_ROUTE_PREFIX": SHEET_ROUTE_PREFIX,
        "logger": logger,
        "verify_token": verify_token,
        "utc_now": utc_now,
        "get_device_active_sheets": get_device_active_sheets,
        "run_pipeline_task": run_pipeline_task,
        "run_clear_and_fetch_task": run_clear_and_fetch_task,
        "_run_midnight_maintenance_for_date": _run_midnight_maintenance_for_date,
        "_daily_5am_ist_watchdog": _daily_5am_ist_watchdog,
        "_delayed_smart_resume": _delayed_smart_resume,
        "_get_status_response": _get_status_response,
        "_get_logs_response": _get_logs_response,
        "_cancel": _cancel,
        "start_pipeline": start_pipeline,
        "clear_and_fetch_domains_route": clear_and_fetch_domains_route,
        "startup_event": startup_event,
    }
    return app, namespace


def create_app_from_env() -> FastAPI:
    """Factory entrypoint for `uvicorn fwd_engine.api.app:create_app_from_env --factory`."""
    from fwd_engine.core.config import create_sheet_settings

    s_num = int(os.getenv("FWD_SHEET_NUM") or os.getenv("ACTIVE_SHEET_NUM") or "1")
    sheet_dir = get_sheet_dir(s_num, ensure_exists=True, auto_migrate=True)
    settings = create_sheet_settings(s_num, base_dir=sheet_dir)
    app, _ = create_sheet_app(sheet_dir, settings, SheetRunRequest, sheet_num=s_num)
    return app
