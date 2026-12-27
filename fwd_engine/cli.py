"""FWD Engine unified CLI entrypoint.

Eliminates duplicated `Sheet1..4/{api,main}.py` wrappers completely:
  - `python -m fwd_engine api --sheet 1 [--host 0.0.0.0] [--port 8769]`
  - `python -m fwd_engine worker --sheet 1 [--start-row 3] [--mode full] [--sheet-id ...]`
  - `python -m fwd_engine precrawl-jobs --sheets 1,2`
  - `python -m fwd_engine migrate`
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from typing import List, Optional

from fwd_engine.core.paths import ROOT_DIR, get_runtime_root, get_sheet_dir, migrate_all_legacy_sheet_dirs


def _cmd_migrate(_args: argparse.Namespace) -> int:
    results = migrate_all_legacy_sheet_dirs(get_runtime_root())
    print(json.dumps(results, indent=2))
    return 0


def _cmd_api(args: argparse.Namespace) -> int:
    import uvicorn

    s_num = int(args.sheet)
    os.environ["FWD_SHEET_NUM"] = str(s_num)
    os.environ["ACTIVE_SHEET_NUM"] = str(s_num)
    get_sheet_dir(s_num, ensure_exists=True, auto_migrate=True)

    from fwd_engine.core.config import create_sheet_settings

    settings = create_sheet_settings(s_num, base_dir=get_sheet_dir(s_num))
    port = int(args.port or settings.DISCOVERY_PORT)
    uvicorn.run(
        "fwd_engine.api.app:create_app_from_env",
        factory=True,
        host=args.host,
        port=port,
    )
    return 0


def _cmd_worker(args: argparse.Namespace) -> int:
    s_num = int(args.sheet)
    os.environ["FWD_SHEET_NUM"] = str(s_num)
    os.environ["ACTIVE_SHEET_NUM"] = str(s_num)
    sheet_dir = get_sheet_dir(s_num, ensure_exists=True, auto_migrate=True)

    from fwd_engine.core.config import create_sheet_settings
    from fwd_engine.pipeline.engine import run_engine_for_sheet

    settings = create_sheet_settings(s_num, base_dir=sheet_dir)
    asyncio.run(
        run_engine_for_sheet(
            sheet_num=s_num,
            sheet_dir=sheet_dir,
            start_row=int(args.start_row),
            mode=str(args.mode or "full"),
            sheet_id=args.sheet_id or settings.CF_SHEET_ID,
        )
    )
    return 0


def _cmd_precrawl_jobs(args: argparse.Namespace) -> int:
    from fwd_engine.ingestion.advance_precrawl import run_generate_jobs_for_sheets

    raw = str(args.sheets or "1").strip()
    sheet_nums = [int(x.strip()) for x in raw.split(",") if x.strip().isdigit()]
    if not sheet_nums:
        print("Error: --sheets must contain at least one sheet number (e.g. 1,2)", file=sys.stderr)
        return 2
    asyncio.run(run_generate_jobs_for_sheets(sheet_nums))
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="fwd_engine", description="FWD Engine Unified CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    p_mig = sub.add_parser("migrate", help="Migrate legacy Sheet1..4 runtime data into runtime/sheet1..4")
    p_mig.set_defaults(func=_cmd_migrate)

    p_api = sub.add_parser("api", help="Run FastAPI supervisor server for a single FWD sheet")
    p_api.add_argument("--sheet", type=int, required=True, choices=[1, 2, 3, 4])
    p_api.add_argument("--host", default="0.0.0.0")
    p_api.add_argument("--port", type=int, default=0)
    p_api.set_defaults(func=_cmd_api)

    p_wk = sub.add_parser("worker", help="Run main discovery pipeline worker for a single FWD sheet")
    p_wk.add_argument("--sheet", type=int, required=True, choices=[1, 2, 3, 4])
    p_wk.add_argument("--start-row", type=int, default=3)
    p_wk.add_argument("--mode", default="full")
    p_wk.add_argument("--sheet-id", default=None)
    p_wk.set_defaults(func=_cmd_worker)

    p_pc = sub.add_parser("precrawl-jobs", help="Sequentially generate TC Job IDs for one or more local sheets")
    p_pc.add_argument("--sheets", required=True, help="Comma-separated sheet numbers, e.g. '1,2' or '3,4'")
    p_pc.set_defaults(func=_cmd_precrawl_jobs)

    args = parser.parse_args(argv)
    return int(args.func(args) or 0)


if __name__ == "__main__":
    raise SystemExit(main())
