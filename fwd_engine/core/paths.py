"""Canonical project and runtime directory resolution for FWD Engine.

Replaces scattered `Sheet1..4/` code folders with a single unified codebase under `fwd_engine/`
and gitignored runtime state under `runtime/sheet{1..4}/`, with automatic, idempotent,
zero-data-loss migration from legacy `Sheet{1..4}/` directories on production desktops.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import time
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger("fwd_engine.paths")

# <repo>/fwd_engine/core/paths.py -> <repo>
ROOT_DIR: str = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RUNTIME_DIR: str = os.path.join(ROOT_DIR, "runtime")
PROD_SHEET_NUMS: Tuple[int, ...] = (1, 2, 3, 4)


def get_runtime_root() -> str:
    """Returns active runtime root (`DISCOVERY_ROOT_DIR` if explicitly configured, else repo `ROOT_DIR`)."""
    env_root = os.getenv("DISCOVERY_ROOT_DIR", "").strip()
    return os.path.abspath(env_root) if env_root else ROOT_DIR


def resolve_runtime_root(module_base_dir: Optional[str] = None) -> str:
    """Returns `module_base_dir` if explicitly overridden (e.g. unit test tmp_path), else `get_runtime_root()`."""
    if module_base_dir and os.path.abspath(module_base_dir) != ROOT_DIR:
        return os.path.abspath(module_base_dir)
    return get_runtime_root()

# Runtime state files/directories migrated from legacy Sheet{N}/ -> runtime/sheet{N}/
_MIGRATABLE_FILES: Tuple[str, ...] = (
    "discovery_cache.csv",
    "discovery_cache.sqlite3",
    "discovery_cache.sqlite3-wal",
    "discovery_cache.sqlite3-shm",
    "local_sheet.csv",
    "next_day_pre_crawl.csv",
    ".next_day_pre_crawl.meta.json",
    "next_day_precrawl_cache.csv",
    "next_day_precrawl_cache.sqlite3",
    "next_day_precrawl_cache.sqlite3-wal",
    "next_day_precrawl_cache.sqlite3-shm",
    "staged_domains.json",
    ".execution_state.json",
    ".progress.json",
    ".active_state.json",
    ".scraped_backlog.json",
    ".stop_requested",
    ".flush_requested",
    ".csv_only_mode",
    ".run_cache.json",
    "pending_gsheet_sync.csv",
    "creds.json",
    ".env",
)


def get_sheet_rel_dir(sheet_num: int) -> str:
    """Returns canonical repo-relative runtime directory for sheet N (e.g. `runtime/sheet1`)."""
    return os.path.join("runtime", f"sheet{int(sheet_num)}")


def get_sheet_dir(
    sheet_num: int,
    root_dir: Optional[str] = None,
    ensure_exists: bool = False,
    auto_migrate: bool = False,
) -> str:
    """Returns absolute runtime directory `<root>/runtime/sheet{N}`."""
    base = os.path.abspath(root_dir) if root_dir else get_runtime_root()
    s_num = int(sheet_num)
    if auto_migrate:
        migrate_legacy_sheet_dir(s_num, root_dir=base)
    target = os.path.join(base, "runtime", f"sheet{s_num}")
    if ensure_exists:
        os.makedirs(target, exist_ok=True)
        os.makedirs(os.path.join(target, "Logs"), exist_ok=True)
    return target


def get_sheet_num_from_dir(dir_path: str) -> int:
    """Extracts sheet number (1..4) from `runtime/sheet2`, `sheet2`, or legacy `Sheet2`."""
    cleaned = os.path.basename(os.path.normpath(str(dir_path or "")))
    m = re.search(r"(?:sheet|fwd[-_]?)(\d+)$", cleaned, re.IGNORECASE)
    if m:
        return int(m.group(1))
    m_any = re.search(r"(\d+)$", cleaned)
    if m_any:
        return int(m_any.group(1))
    return 1


def resolve_sheet_dir(folder_or_path: str, root_dir: Optional[str] = None) -> str:
    """Resolves absolute path, `runtime/sheetN`, `sheetN`, or legacy `SheetN` to canonical runtime dir."""
    raw = str(folder_or_path or "").strip()
    base = os.path.abspath(root_dir) if root_dir else get_runtime_root()
    if not raw:
        return get_sheet_dir(1, root_dir=base)
    if os.path.isabs(raw):
        return os.path.abspath(raw)
    m = re.match(r"^(?:runtime[/\\])?sheet(\d+)$", raw, re.IGNORECASE)
    if m:
        return get_sheet_dir(int(m.group(1)), root_dir=base)
    return os.path.abspath(os.path.join(base, raw))


def _merge_directory_without_clobber(src_dir: str, dst_dir: str) -> List[str]:
    """Recursively moves files from `src_dir` into `dst_dir` without overwriting existing non-empty files."""
    moved: List[str] = []
    if not os.path.isdir(src_dir):
        return moved
    os.makedirs(dst_dir, exist_ok=True)
    for entry in sorted(os.listdir(src_dir)):
        src_p = os.path.join(src_dir, entry)
        dst_p = os.path.join(dst_dir, entry)
        if os.path.isdir(src_p):
            moved.extend(_merge_directory_without_clobber(src_p, dst_p))
            try:
                if not os.listdir(src_p):
                    os.rmdir(src_p)
            except OSError:
                pass
        elif os.path.isfile(src_p):
            # Never overwrite an already-populated destination file
            if os.path.exists(dst_p) and os.path.getsize(dst_p) > 0:
                continue
            os.makedirs(os.path.dirname(dst_p), exist_ok=True)
            shutil.move(src_p, dst_p)
            moved.append(os.path.relpath(dst_p, dst_dir))
    return moved


def migrate_legacy_sheet_dir(sheet_num: int, root_dir: Optional[str] = None) -> Dict[str, Any]:
    """Idempotently migrates runtime CSVs, Logs, snapshots, and state from `Sheet{N}/` -> `runtime/sheet{N}/`.

    Safety guarantees:
      - NEVER overwrites an existing non-empty file in `runtime/sheet{N}/`.
      - Skips obsolete `.py`, `.gs`, `runner.sh`, `__pycache__`, and `.DS_Store`.
      - Safe to run repeatedly on every boot, `control.sh update`, or `control.sh service`.
    """
    base = os.path.abspath(root_dir) if root_dir else get_runtime_root()
    s_num = int(sheet_num)
    legacy_dir = os.path.join(base, f"Sheet{s_num}")
    target_dir = os.path.join(base, "runtime", f"sheet{s_num}")
    report: Dict[str, Any] = {
        "sheet_num": s_num,
        "legacy_dir": legacy_dir,
        "target_dir": target_dir,
        "moved_files": [],
        "moved_logs": [],
        "skipped": False,
    }
    if not os.path.isdir(legacy_dir):
        report["skipped"] = True
        return report

    os.makedirs(target_dir, exist_ok=True)

    # 1. Migrate top-level runtime files
    for fname in _MIGRATABLE_FILES:
        src = os.path.join(legacy_dir, fname)
        dst = os.path.join(target_dir, fname)
        if not os.path.isfile(src):
            continue
        if os.path.exists(dst) and os.path.getsize(dst) > 0:
            continue
        shutil.move(src, dst)
        report["moved_files"].append(fname)

    # 2. Merge Logs/ directory (MIS snapshots, daily archives, .ingested_*.done, discovery.log, etc.)
    legacy_logs = os.path.join(legacy_dir, "Logs")
    target_logs = os.path.join(target_dir, "Logs")
    if os.path.isdir(legacy_logs):
        report["moved_logs"] = _merge_directory_without_clobber(legacy_logs, target_logs)
        try:
            if not os.listdir(legacy_logs):
                os.rmdir(legacy_logs)
        except OSError:
            pass

    if report["moved_files"] or report["moved_logs"]:
        marker = os.path.join(target_dir, ".migrated_from_legacy.json")
        try:
            with open(marker, "w", encoding="utf-8") as mf:
                json.dump(
                    {
                        "migrated_at_epoch": time.time(),
                        "from": legacy_dir,
                        "moved_files": report["moved_files"],
                        "moved_logs_count": len(report["moved_logs"]),
                    },
                    mf,
                    indent=2,
                )
        except OSError:
            pass
        logger.info(
            f"📦 Migrated Sheet{s_num} -> runtime/sheet{s_num}: "
            f"{len(report['moved_files'])} root state files, {len(report['moved_logs'])} log/archive files."
        )

    return report


def migrate_all_legacy_sheet_dirs(root_dir: Optional[str] = None) -> Dict[int, Dict[str, Any]]:
    """Migrates legacy `Sheet1..4/` runtime files into `runtime/sheet1..4/` cleanly."""
    base = os.path.abspath(root_dir) if root_dir else get_runtime_root()
    return {n: migrate_legacy_sheet_dir(n, root_dir=base) for n in PROD_SHEET_NUMS}
