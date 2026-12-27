"""
Bulk Sheet Pusher for Discovery Engine.
Reads data from local CSV cache (e.g., discovery_cache.csv) and pushes all completed
domain predictions and movements in bulk to a fresh or ready Google Sheet in optimized batches.
"""

import os
import sys
import csv
import json
import logging
import asyncio
from typing import List, Dict, Any, Optional, Callable, Tuple
from fwd_engine.core.local_cache import LocalSheetCache
from fwd_engine.core.sheet_registry import get_sheet_str

try:
    csv.field_size_limit(min(sys.maxsize, 2147483647))
except Exception:
    pass


def _col_idx_to_letter(col_idx: int) -> str:
    """Converts 1-indexed column integer (e.g. 62 -> 'BJ') to Excel/GSheet column letters."""
    n = max(1, int(col_idx or 62))
    out = ""
    while n > 0:
        n, rem = divmod(n - 1, 26)
        out = chr(65 + rem) + out
    return out

class BulkSheetPusher:
    """
    Pushes cached domain data from CSV into Google Sheets in chunked batches.
    Caps cell sizes to prevent document bloat and respects API limits.
    """
    def __init__(
        self,
        csv_path: str,
        sheet_id: str,
        sheet_name: Optional[str] = None,
        batch_size: int = 50,
        start_row: int = 3,
        max_cell_len: int = 49000,
        schema_cols: int = 62,
        start_col: Optional[int] = None
    ):
        self.csv_path = csv_path
        self.sheet_id = sheet_id
        self.sheet_name = sheet_name or get_sheet_str("CF_EXTRACTING_SHEET_NAME")
        self.batch_size = max(1, batch_size)
        self.start_row = start_row
        self.max_cell_len = max_cell_len
        self.schema_cols = schema_cols
        self.start_col = start_col if start_col is not None else (1 if schema_cols in (49, 57, 62) else 4)

    def load_records(self) -> List[Dict[str, str]]:
        """Loads deduplicated non-empty records from the append-only CSV journal (latest entry wins)."""
        if not os.path.exists(self.csv_path):
            logging.warning(f"Cache file not found: {self.csv_path}")
            return []

        deduped: Dict[str, Dict[str, str]] = {}
        with open(self.csv_path, mode="r", encoding="utf-8", errors="ignore") as f:
            reader = csv.DictReader(f)
            for row in reader:
                dom = str(row.get("domain") or "").strip().lower()
                if dom:
                    if dom in deduped:
                        merged = dict(deduped[dom])
                        for k, v in row.items():
                            if k and v is not None and str(v).strip() != "":
                                merged[k] = v
                        deduped[dom] = merged
                    else:
                        deduped[dom] = dict(row)
        return list(deduped.values())

    def build_sheet_row(self, record: Dict[str, str], is_cf_sheet: bool = True) -> List[Any]:
        """Converts a CSV cache record into an optimized 62-col or 70-col Google Sheet row."""
        dom = str(record.get("domain") or "").strip()
        prof_id = str(record.get("domain_profile_id") or "").strip()
        if self.schema_cols in (49, 57, 62):
            dummy_row = [""] * 62
            dummy_row[0] = dom
            if prof_id:
                dummy_row[10] = prof_id
            full_row = LocalSheetCache.build_57col_write_row(
                dom,
                dummy_row,
                record=record
            )
        else:
            dummy_row = [""] * 70
            dummy_row[0] = dom
            full_row = LocalSheetCache.build_full_write_row(
                dom,
                dummy_row,
                is_cf_sheet=is_cf_sheet,
                record=record
            )
        # Cap string lengths to 49,000 characters to prevent Google Sheets 400 error
        capped_row = [
            (str(c)[:self.max_cell_len] if isinstance(c, str) and len(str(c)) > self.max_cell_len else c)
            for c in full_row
        ]
        return capped_row

    async def push_all(
        self,
        client: Optional[Any] = None,
        mock_writer: Optional[Callable] = None,
        is_cf_sheet: bool = True,
        rate_limit_delay: float = 1.0
    ) -> int:
        """
        Pushes all loaded records to Google Sheets in batches of batch_size.
        Uses mock_writer if provided (for testing), otherwise calls write_sheet_data.
        """
        records = self.load_records()
        if not records:
            logging.info("No records to push.")
            return 0

        total = len(records)
        logging.info(f"🚀 Starting bulk push of {total} records to sheet {self.sheet_id} [{self.sheet_name}]...")

        success_count = 0
        for i in range(0, total, self.batch_size):
            chunk_records = records[i : i + self.batch_size]
            chunk_rows = [self.build_sheet_row(r, is_cf_sheet=is_cf_sheet) for r in chunk_records]
            chunk_start_row = self.start_row + i

            if mock_writer:
                await mock_writer(client, self.sheet_id, self.sheet_name, chunk_rows, chunk_start_row, self.start_col)
            else:
                from fwd_engine.pipeline.engine import write_sheet_data
                await write_sheet_data(client, self.sheet_id, self.sheet_name, chunk_rows, chunk_start_row, self.start_col)

            success_count += len(chunk_rows)
            logging.info(f"✅ Bulk push progress: {success_count}/{total} rows pushed to Sheet (start_row: {chunk_start_row})")
            if rate_limit_delay > 0:
                await asyncio.sleep(rate_limit_delay)

        return success_count

async def clear_sheet_data_rows(worksheet: Any, keep_rows: int = 2) -> bool:
    """
    Clears all cells from keep_rows + 1 downwards to the bottom of the worksheet,
    dynamically bounded to worksheet.col_count (e.g. BJ for 62-col sheets so Google
    Sheets never throws HTTP 400 exceeds grid limits), preserving header rows 1 and 2.
    """
    try:
        max_r = getattr(worksheet, "row_count", 10000) or 10000
        max_c = getattr(worksheet, "col_count", 62) or 62
        start_r = keep_rows + 1
        if max_r < start_r:
            return True
        end_col = _col_idx_to_letter(max_c)
        clear_range = f"A{start_r}:{end_col}{max_r}"
        await worksheet.batch_clear([clear_range])
        logging.info(f"🧹 Successfully cleared worksheet data range {clear_range} (kept rows 1..{keep_rows}).")
        return True
    except Exception as e:
        logging.error(f"Error clearing worksheet data rows: {e}")
        return False

async def handle_5am_sheet_cleanup(
    sheet_dir: str,
    client: Any,
    sheet_id: str,
    sheet_name: str,
    keep_rows: int = 2
) -> Tuple[bool, str]:
    """
    Executes 11:30 PM sheet data cleanup if NOT in CSV-only mode.
    If in CSV-only mode, preserves the sheet and skips clearing.
    """
    from fwd_engine.reporting.gsheet_circuit_breaker import is_csv_only_mode
    if is_csv_only_mode(sheet_dir):
        logging.warning(
            f"⚠️ [11:30 PM Cutoff] Sheet directory {sheet_dir} is in CSV-only mode "
            "(circuit breaker tripped or unpushed data). Preserving existing sheet data."
        )
        return False, "csv_only_mode"

    if os.getenv("KEEP_SHEET_DATA", "false").strip().lower() in ("true", "1", "yes") or (
        os.getenv("FLEET_ROLE", "").strip().lower() == "nim" and os.getenv("ONE_SHOT_MODE", "false").strip().lower() in ("true", "1", "yes")
    ):
        logging.info(
            f"ℹ️ [11:30 PM Cutoff] KEEP_SHEET_DATA / ONE_SHOT_MODE active. "
            f"Preserving existing sheet data in {sheet_id}."
        )
        return False, "keep_sheet_data_enabled"

    try:
        sheet = await client.open_by_key(sheet_id)
        worksheet = await sheet.worksheet(sheet_name)
        cleared = await clear_sheet_data_rows(worksheet, keep_rows=keep_rows)
        if cleared:
            logging.info(f"🧹 [11:30 PM Cutoff] Successfully cleared sheet {sheet_id} rows {keep_rows+1}+.")
            return True, "cleared"
        return False, "clear_failed"
    except Exception as e:
        logging.error(f"Failed to execute 11:30 PM sheet cleanup for {sheet_id}: {e}")
        return False, f"error: {e}"

