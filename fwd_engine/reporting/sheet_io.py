"""Google Sheets authentication, fallback opening, and atomic local CSV persistence."""

import csv
import datetime
import json
import logging
import os
import re
import tempfile
from typing import Any, List, Optional

import gspread
import gspread_asyncio
from oauth2client.service_account import ServiceAccountCredentials

from fwd_engine.core.config import create_sheet_settings
from fwd_engine.core.paths import get_sheet_dir
from fwd_engine.core.sheet_registry import get_main_sheet_ids


def install_gspread_batch_update_guard() -> None:
    """Prevents upstream gspread.Worksheet.batch_update from mutating caller dict['range'] in place.

    Without this guard, gspread_asyncio or retry loops re-calling ws.batch_update() after a
    transient 429/timeout re-prefix the worksheet title on every retry
    (`'Tab'!'Tab'!'Tab'!T6:T6`), turning a transient 429 into a permanent HTTP 400.
    """
    orig = getattr(gspread.Worksheet, "batch_update", None)
    if orig is None or getattr(orig, "_fwd_idempotent_guarded", False):
        return

    def _safe_batch_update(self, data, *args, **kwargs):
        safe_data = []
        for item in data or ():
            if isinstance(item, dict):
                copied = dict(item)
                rng = str(copied.get("range", "") or "")
                # If caller or a prior non-guarded layer already prefixed with `Tab!`, strip down to
                # the bare A1 cell range so gspread's absolute_range_name(self.title, ...) prefixes once.
                if "!" in rng:
                    rng = rng.rsplit("!", 1)[-1]
                copied["range"] = rng
                safe_data.append(copied)
            else:
                safe_data.append(item)
        return orig(self, safe_data, *args, **kwargs)

    _safe_batch_update._fwd_idempotent_guarded = True  # type: ignore[attr-defined]
    gspread.Worksheet.batch_update = _safe_batch_update  # type: ignore[method-assign]


install_gspread_batch_update_guard()

try:
    _init_snum = int(os.getenv("FWD_SHEET_NUM") or os.getenv("ACTIVE_SHEET_NUM") or "1")
    settings = create_sheet_settings(_init_snum, base_dir=get_sheet_dir(_init_snum))
except Exception:
    settings = None


def get_column_letter(col_idx: int) -> str:
    """Pure-Python 1-based Excel/GSheet column index -> letter (eliminates eager openpyxl import)."""
    n = int(col_idx)
    if n < 1:
        raise ValueError(f"Column index must be >= 1, got {col_idx}")
    letters = []
    while n > 0:
        n, rem = divmod(n - 1, 26)
        letters.append(chr(65 + rem))
    return "".join(reversed(letters))


def get_valid_dates():
    """Dynamically returns valid dates [today, yesterday, tomorrow] to handle midnight transitions."""
    now = datetime.datetime.now()
    return [
        now.strftime("%Y-%m-%d"), 
        (now - datetime.timedelta(days=1)).strftime("%Y-%m-%d"),
        (now + datetime.timedelta(days=1)).strftime("%Y-%m-%d")
    ]


def get_service_account_credentials(scope):
    """Retrieve Google Service Account credentials from .env JSON or fallback file."""
    raw_json = getattr(settings, "GOOGLE_SERVICE_ACCOUNT_JSON", "") or os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", "")
    if raw_json:
        raw_json = raw_json.strip()
        if (raw_json.startswith("'") and raw_json.endswith("'")) or (raw_json.startswith('"') and raw_json.endswith('"')):
            raw_json = raw_json[1:-1].strip()
        try:
            key_dict = json.loads(raw_json)
            return ServiceAccountCredentials.from_json_keyfile_dict(key_dict, scope)
        except Exception as e:
            logging.error(f"Failed to load credentials from GOOGLE_SERVICE_ACCOUNT_JSON: {e}")

    # Fallback to local or root creds.json
    base_folder = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        getattr(settings, "CREDENTIALS_FILE", ""),
        os.getenv("CREDENTIALS_FILE", ""),
        os.path.join(base_folder, "creds.json"),
        os.path.join(os.path.dirname(base_folder), "creds.json")
    ]
    for c_file in candidates:
        if c_file and os.path.exists(c_file):
            try:
                with open(c_file, "r") as f:
                    content = f.read().strip()
                if (content.startswith("'") and content.endswith("'")) or (content.startswith('"') and content.endswith('"')):
                    content = content[1:-1].strip()
                key_dict = json.loads(content)
                return ServiceAccountCredentials.from_json_keyfile_dict(key_dict, scope)
            except Exception as ex:
                logging.warning(f"Could not load keyfile dict from {c_file}: {ex}")
                try:
                    return ServiceAccountCredentials.from_json_keyfile_name(c_file, scope)
                except Exception:
                    pass

    raise ValueError("No valid Google service account credentials found in .env or CREDENTIALS_FILE")


def get_gspread_client_General():
    scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
    creds = get_service_account_credentials(scope)
    client = gspread.authorize(creds)
    return client


async def get_gspread_client():
    scope = ['https://spreadsheets.google.com/feeds', 'https://www.googleapis.com/auth/drive']
    creds = get_service_account_credentials(scope)
    return gspread_asyncio.AsyncioGspreadClientManager(lambda: creds)


def get_backup_service_account_credentials(scope):
    """Retrieve backup Google Service Account credentials from .env JSON or fallback."""
    raw_json = getattr(settings, "GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON", "") or os.getenv("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON", "")
    if raw_json:
        raw_json = raw_json.strip()
        if (raw_json.startswith("'") and raw_json.endswith("'")) or (raw_json.startswith('"') and raw_json.endswith('"')):
            raw_json = raw_json[1:-1].strip()
        try:
            key_dict = json.loads(raw_json)
            return ServiceAccountCredentials.from_json_keyfile_dict(key_dict, scope)
        except Exception as e:
            logging.error(f"Failed to load credentials from GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON: {e}")
    return None


def get_gspread_client_General_Backup():
    scope = ["https://spreadsheets.google.com/feeds", "https://www.googleapis.com/auth/drive"]
    creds = get_backup_service_account_credentials(scope)
    if creds:
        try:
            return gspread.authorize(creds)
        except Exception as e:
            logging.error(f"Failed to authorize backup gspread client: {e}")
    return None


async def get_gspread_client_backup():
    scope = ['https://spreadsheets.google.com/feeds', 'https://www.googleapis.com/auth/drive']
    creds = get_backup_service_account_credentials(scope)
    if creds:
        return gspread_asyncio.AsyncioGspreadClientManager(lambda: creds)
    return None


def is_pipeline_sheet(sheet_id: str) -> bool:
    """Check if sheet_id is one of the 4 pipeline database sheets."""
    if not sheet_id:
        return False
    pipeline_ids = {
        getattr(settings, "CF_SHEET_ID", ""),
        *get_main_sheet_ids().values(),
    }
    return sheet_id.strip() in {s.strip() for s in pipeline_ids if s}


def open_sheet_with_fallback(client, sheet_id: str):
    """
    Open a Google Spreadsheet by key adhering to priority rules:
    - 4 Pipeline Sheets: try GOOGLE_SERVICE_ACCOUNT_JSON first; fallback to GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON.
    - All Other Sheets (e.g. Config): try GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON first; fallback to GOOGLE_SERVICE_ACCOUNT_JSON.
    """
    if not sheet_id:
        raise ValueError("sheet_id is empty or not provided")

    is_pipe = is_pipeline_sheet(sheet_id)
    primary_client = get_gspread_client_General()
    backup_client = get_gspread_client_General_Backup()

    if is_pipe:
        first_client = primary_client
        second_client = backup_client
        first_name, second_name = "Primary (GOOGLE_SERVICE_ACCOUNT_JSON)", "Backup (GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON)"
    else:
        first_client = backup_client or primary_client
        second_client = primary_client if backup_client else None
        first_name, second_name = "Backup (GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON)", "Primary (GOOGLE_SERVICE_ACCOUNT_JSON)"

    # Try first client
    if first_client:
        try:
            return first_client.open_by_key(sheet_id)
        except Exception as e:
            logging.warning(f"{first_name} failed to open sheet {sheet_id} ({e}). Retrying with {second_name}...")

    # Try second client
    if second_client:
        try:
            return second_client.open_by_key(sheet_id)
        except Exception as e:
            logging.error(f"{second_name} also failed to open sheet {sheet_id} ({e}).")
            raise

    if first_client:
        return first_client.open_by_key(sheet_id)
    if client and hasattr(client, "open_by_key"):
        return client.open_by_key(sheet_id)
    raise ValueError(f"Unable to open sheet {sheet_id}: No valid credentials available.")


def persist_local_sheet_csv(sheet_dir: str, rows: List[List[Any]]) -> bool:
    """Atomically writes 57-column in-memory sheet rows to local_sheet.csv."""
    if not sheet_dir or not rows:
        return False
    target_file = os.path.join(sheet_dir, "local_sheet.csv")
    tmp_file = f"{target_file}.tmp.{os.getpid()}"
    try:
        with open(tmp_file, "w", encoding="utf-8", newline="") as f:
            import csv
            writer = csv.writer(f)
            writer.writerows(rows)
        os.replace(tmp_file, target_file)
        return True
    except Exception as e:
        logging.warning(f"Could not persist {target_file}: {e}")
        if os.path.exists(tmp_file):
            try:
                os.remove(tmp_file)
            except Exception:
                pass
        return False


def _format_sheet_cell(val: Any) -> Any:
    """Truncate oversized strings and force text storage for E.164 phones & numeric/scientific 24-hex IDs under USER_ENTERED."""
    if val is None:
        return ""
    if isinstance(val, str):
        if len(val) > 49000:
            val = val[:49000]
        if val.startswith("+") and re.match(r"^\+\d+(?:\s*,\s*\+\d+)*$", val):
            return f"'{val}"
        # Prevent Google Sheets USER_ENTERED from coercing all-digit or `digits[eE]digits`
        # 24-hex ObjectIds (e.g. `650e1234...` -> `6.50E+22` float64, losing trailing hex digits).
        if len(val) == 24 and re.fullmatch(r"\d+(?:[eE]\d+)?", val):
            return f"'{val}"
    return val

