"""
Production Fleet Budget Allocation & Multi-Fleet Partitioning Engine.

Reads master payloads and per-sheet budgets exclusively from the spreadsheet
configured in `.env` (`PAYLOAD_BUDGET_SHEET_ID`, `PAYLOAD_BUDGET_GID`,
`PAYLOAD_BUDGET_TAB_NAME` -> default `FWD`, gid=2007978385).
Supports both the 1-header-row `FWD` layout (Row 1 headers, data Row 2+)
and legacy 2-header-row `Production Budget Allocation` / `Test Fleet` layouts.
"""

import logging
import math
import os
import threading
import time
from typing import Dict, List, Optional, Tuple, Union

from fwd_engine.core.llm_config import get_central_funnel_id
from fwd_engine.core.sheet_registry import get_main_sheet_ids, get_sheet_id, get_sheet_int, get_sheet_str

logger = logging.getLogger(__name__)

_PAYLOAD_ROWS_LOCK = threading.Lock()
_PAYLOAD_ROWS_CACHE: Dict[Tuple[str, str, int], Tuple[float, List[List[str]], str]] = {}
_PAYLOAD_ROWS_TTL_SEC = 60.0


def get_master_budget_sheet_id() -> str:
    return get_sheet_id("PAYLOAD_BUDGET_SHEET_ID")


def get_master_budget_gid() -> Optional[int]:
    return get_sheet_int("PAYLOAD_BUDGET_GID")


def get_prod_budget_tab_name() -> str:
    return get_sheet_str("PAYLOAD_BUDGET_TAB_NAME")


MASTER_BUDGET_SPREADSHEET_ID = get_master_budget_sheet_id()
PROD_BUDGET_WORKSHEET_NAME = get_prod_budget_tab_name()
TEST_BUDGET_WORKSHEET_NAME = get_sheet_str("TEST_BUDGET_TAB_NAME")
MASTER_BUDGET_WORKSHEET_NAME = PROD_BUDGET_WORKSHEET_NAME


def get_main_fleet_sheet_map() -> Dict[str, int]:
    return {sid: num for num, sid in get_main_sheet_ids().items() if sid}


MAIN_FLEET_SHEET_MAP: Dict[str, int] = get_main_fleet_sheet_map()
TEST_FLEET_SHEET_MAP: Dict[str, int] = {}


def calculate_4way_budget(overall_budget: int, rotation_offset: int = 0) -> Tuple[int, int, int, int]:
    if overall_budget <= 0:
        return (0, 0, 0, 0)
    base = overall_budget // 4
    rem = overall_budget % 4
    out = [base, base, base, base]
    start_idx = int(rotation_offset or 0) % 4
    for r_i in range(rem):
        out[(start_idx + r_i) % 4] += 1
    return (out[0], out[1], out[2], out[3])


def get_sheet_budget_slice(overall_budget: int, sheet_num: int, rotation_offset: int = 0) -> int:
    if sheet_num not in (1, 2, 3, 4) or overall_budget <= 0:
        return 0
    return calculate_4way_budget(overall_budget, rotation_offset=rotation_offset)[sheet_num - 1]


def compute_clear_all_sheet_quota(
    sheet_num: int,
    total_coverage: int,
    already_claimed_for_payload: int = 0,
    total_sheets: int = 4,
    fallback_slice: int = 250,
) -> Union[int, float]:
    """
    Computes a fair per-sheet quota for Clear-All (`budget == ""`) payloads during
    strictly sequential `Sheet 1 -> 2 -> 3 -> 4` fetching:
      - Last sheet (`sheet_num >= total_sheets`, i.e. Sheet 4): ALWAYS returns `float("inf")`
        so 100% of any leftover Clear-All domains are guaranteed cleared.
      - Transient coverage probe failure (`total_coverage < 0`): returns safe non-zero
        `fallback_slice` on Sheets 1..3 while Sheet 4 sweeps all remaining.
      - Genuine `total_coverage == 0`: returns `0` on Sheets 1..3 (Sheet 4 still verifies).
      - Sheets 1..3 (`total_coverage > 0`):
          * If `sheet_num == 1` or `already_claimed_for_payload > 0`, splits remaining fresh
            supply evenly across `remaining_sheets = total_sheets - sheet_num + 1`.
          * If `sheet_num > 1` and `already_claimed_for_payload == 0` (e.g., peer counts
            unavailable), caps safely at `ceil(total_coverage / total_sheets)` (1/4 share)
            so Sheet 2/3 never over-claims while Sheet 4 guarantees 100% cleanup.
    """
    s_num = max(1, int(sheet_num or 1))
    n_sheets = max(1, int(total_sheets or 4))
    if s_num >= n_sheets:
        return float("inf")
    if total_coverage < 0:
        return max(1, int(fallback_slice or 250))
    if total_coverage == 0:
        return 0
    claimed = max(0, int(already_claimed_for_payload or 0))
    if s_num > 1 and claimed == 0:
        return max(1, math.ceil(int(total_coverage) / n_sheets))
    est_remaining = max(0, int(total_coverage) - claimed)
    if est_remaining <= 0:
        return 0
    remaining_sheets = max(1, n_sheets - s_num + 1)
    return math.ceil(est_remaining / remaining_sheets)


def compute_clear_all_desktop_quota(
    sheet_nums: List[int],
    total_coverage: int,
    already_claimed_for_payload: int = 0,
    total_sheets: int = 4,
    fallback_slice: int = 500,
) -> Union[int, float]:
    """
    Computes fair Clear-All quota for a combined desktop fetch (`[1,2]` on 5080 or `[3,4]` on 5321):
      - If `max(sheet_nums) >= total_sheets` (Desktop-5321 `[3,4]` or Sheet 4): ALWAYS sweeps `inf`.
      - Otherwise (Desktop-5080 `[1,2]`): takes `len(sheet_nums) / remaining_sheets` (exact `1/2`)
        of remaining fresh supply so both desktops process equal Clear-All shares.
    """
    cleaned = sorted({max(1, int(n)) for n in (sheet_nums or [1])})
    n_sheets = max(1, int(total_sheets or 4))
    if not cleaned or max(cleaned) >= n_sheets:
        return float("inf")
    if len(cleaned) == 1:
        return compute_clear_all_sheet_quota(
            sheet_num=cleaned[0],
            total_coverage=total_coverage,
            already_claimed_for_payload=already_claimed_for_payload,
            total_sheets=n_sheets,
            fallback_slice=fallback_slice,
        )
    if total_coverage < 0:
        return max(1, int(fallback_slice or 500))
    if total_coverage == 0:
        return 0
    claimed = max(0, int(already_claimed_for_payload or 0))
    first_sheet = cleaned[0]
    if first_sheet > 1 and claimed == 0:
        return max(1, math.ceil((int(total_coverage) * len(cleaned)) / n_sheets))
    est_remaining = max(0, int(total_coverage) - claimed)
    if est_remaining <= 0:
        return 0
    remaining_sheets = max(len(cleaned), n_sheets - first_sheet + 1)
    return math.ceil((est_remaining * len(cleaned)) / remaining_sheets)


def split_rows_stratified_by_payload(
    rows: List[List[str]],
    sheet_nums: List[int],
) -> Dict[int, List[List[str]]]:
    """
    Splits combined desktop rows across `sheet_nums` (e.g. `[1, 2]`) with:
      1. Identical payload/filter representation per sheet (grouped by Filter Group + Filter Name + Filter ID).
      2. Alternating round-robin within each payload group (`[0::2] -> s1`, `[1::2] -> s2`).
      3. Rotating start offset per odd-sized payload group so total counts differ by <= 1.
      4. Strict deduplication by normalized domain so `set(S1) ∩ set(S2) == ∅`.
    """
    targets = [int(n) for n in sheet_nums]
    if not targets:
        return {}
    out: Dict[int, List[List[str]]] = {n: [] for n in targets}
    if len(targets) == 1:
        seen_single = set()
        for r in rows:
            if not r or not str(r[0] or "").strip():
                continue
            d = str(r[0]).strip().lower()
            if d in seen_single:
                continue
            seen_single.add(d)
            out[targets[0]].append(r)
        return out

    grouped: Dict[Tuple[str, str, str], List[List[str]]] = {}
    seen_global = set()
    for r in rows:
        if not r or not str(r[0] or "").strip():
            continue
        d = str(r[0]).strip().lower()
        if d in seen_global:
            continue
        seen_global.add(d)
        fg = str(r[3]).strip() if len(r) > 3 and r[3] else ""
        fn = str(r[5]).strip() if len(r) > 5 and r[5] else ""
        fid = str(r[6]).strip() if len(r) > 6 and r[6] else ""
        grouped.setdefault((fg, fn, fid), []).append(r)

    k = len(targets)
    start_offset = 0
    for grp_rows in grouped.values():
        for idx, row in enumerate(grp_rows):
            dest_sheet = targets[(start_offset + idx) % k]
            out[dest_sheet].append(row)
        # Rotate starting sheet after odd-remainder groups so no single sheet absorbs all remainders
        start_offset = (start_offset + (len(grp_rows) % k)) % k
    return out


def compute_shortfall_backfill_allocations(
    deficit: int,
    surplus_payloads: List[Tuple[str, int]],
) -> Dict[str, int]:
    """
    Distributes a sheet's Pass-1 shortfall (`deficit > 0`) proportionally across all
    non-exhausted budgeted payloads (`surplus_payloads = [(key, weight), ...]`) using
    largest-remainder (Hamilton) allocation so `sum(allocations.values()) == deficit`
    exactly. When `deficit >= len(surplus_payloads)`, every active surplus payload
    receives at least `1` domain so all payloads stay represented evenly.
    """
    target_deficit = int(deficit or 0)
    if target_deficit <= 0 or not surplus_payloads:
        return {}

    cleaned: List[Tuple[str, int]] = [(str(k), max(1, int(w or 1))) for k, w in surplus_payloads if k]
    if not cleaned:
        return {}

    n = len(cleaned)
    alloc: Dict[str, int] = {k: 0 for k, _ in cleaned}

    # If deficit < n, give 1 each to the top-weighted payloads
    if target_deficit < n:
        ordered = sorted(cleaned, key=lambda x: x[1], reverse=True)
        for k, _ in ordered[:target_deficit]:
            alloc[k] = 1
        return {k: v for k, v in alloc.items() if v > 0}

    # Guarantee at least 1 per active surplus payload, then distribute remainder proportionally
    for k, _ in cleaned:
        alloc[k] = 1
    rem_deficit = target_deficit - n
    if rem_deficit <= 0:
        return alloc

    total_weight = sum(w for _, w in cleaned)
    remainders: List[Tuple[float, int, str]] = []
    assigned_extra = 0
    for k, w in cleaned:
        exact = (rem_deficit * w) / total_weight
        whole = int(math.floor(exact))
        alloc[k] += whole
        assigned_extra += whole
        remainders.append((exact - whole, w, k))

    leftover = rem_deficit - assigned_extra
    remainders.sort(key=lambda t: (t[0], t[1]), reverse=True)
    for _, _, k in remainders[:leftover]:
        alloc[k] += 1

    return alloc


def resolve_sheet_number(sheet_id: str, default: Optional[int] = None) -> Optional[int]:
    s_map = get_main_fleet_sheet_map()
    if sheet_id in s_map:
        return s_map[sheet_id]
    if sheet_id in TEST_FLEET_SHEET_MAP:
        return TEST_FLEET_SHEET_MAP[sheet_id]
    return default


def resolve_fleet_and_sheet(
    sheet_id: str,
    sheet_num: Optional[int] = None,
    sheet_name: str = "",
) -> Tuple[str, str, int]:
    s_name_lower = (sheet_name or "").lower()
    if (
        sheet_id in TEST_FLEET_SHEET_MAP
        or sheet_num == 5
        or "nim" in s_name_lower
        or "test" in s_name_lower
    ):
        resolved_num = TEST_FLEET_SHEET_MAP.get(sheet_id)
        if resolved_num is None:
            resolved_num = (sheet_num - 4) if (sheet_num and sheet_num > 4) else (sheet_num or 1)
        return "test", TEST_BUDGET_WORKSHEET_NAME, min(max(resolved_num, 1), 4)

    resolved_num = resolve_sheet_number(sheet_id, default=sheet_num or 1) or 1
    return "main", get_prod_budget_tab_name(), min(max(resolved_num, 1), 4)


def get_staging_budget_override(context: str = "ingest") -> int:
    """Optional staging-only per-sheet budget cap (`0` / unset in production = disabled)."""
    ctx_key = "STAGING_PRECRAWL_BUDGET_PER_SHEET" if context == "precrawl" else "STAGING_INGEST_BUDGET_PER_SHEET"
    raw = os.getenv(ctx_key, "").strip() or os.getenv("STAGING_BUDGET_PER_SHEET", "").strip()
    if not raw:
        return 0
    try:
        return max(0, int(raw))
    except ValueError:
        return 0


def apply_staging_budget_cap(transformed_rows: List[List[str]], target_per_sheet: int) -> List[List[str]]:
    """
    Staging-only proportional payload cap (`target_per_sheet <= 0` returns rows untouched).
    Selects diverse active payloads (P0 Clear-All + highest-volume budgeted payloads) and
    assigns explicit integer per-payload budgets summing to EXACTLY `target_per_sheet` so
    Cycle 1 / Cycle 2 staging runs stay deterministic with zero uncapped Clear-All blowups.
    """
    cap = int(target_per_sheet or 0)
    if cap <= 0 or len(transformed_rows) <= 2:
        return transformed_rows

    out = [list(r) for r in transformed_rows]
    clear_all_indices: List[int] = []
    budgeted_entries: List[Tuple[int, int]] = []  # (row_idx, orig_budget)
    for i in range(2, len(out)):
        r = out[i]
        if not r or not str(r[0] or "").strip():
            continue
        b_str = str(r[5] if len(r) > 5 else "").replace(",", "").strip()
        if b_str == "":
            clear_all_indices.append(i)
        elif b_str.isdigit() and int(b_str) > 0:
            budgeted_entries.append((i, int(b_str)))

    # Sort budgeted payloads largest-first so Pass-2 shortfall backfill always has deep supply
    budgeted_entries.sort(key=lambda x: x[1], reverse=True)

    # Pick diverse mix: up to 2 P0 Clear-All payloads + top budgeted payloads
    max_active_payloads = min(max(4, cap // 2), 20)
    picked_p0 = clear_all_indices[: min(2, max(1, max_active_payloads // 5))] if clear_all_indices else []
    rem_slots = max(1, max_active_payloads - len(picked_p0))
    picked_budgeted = [idx for idx, _ in budgeted_entries[:rem_slots]]
    picked_all = picked_p0 + picked_budgeted
    if not picked_all:
        return out

    # Zero out every payload row first (eliminates uncapped "" Clear-All in staging)
    for i in range(2, len(out)):
        if len(out[i]) > 5:
            out[i][5] = "0"

    # Allocate exact `cap` across `picked_all`
    selected = picked_all[:cap]
    base = cap // len(selected)
    rem = cap % len(selected)
    for k, row_idx in enumerate(selected):
        out[row_idx][5] = str(base + (1 if k < rem else 0))
    return out


def load_payload_rows_for_sheet(
    gc,
    sheet_id: str,
    sheet_name: str = "Production Engine",
    sheet_num: Optional[int] = None,
    raise_on_error: bool = False,
    budget_context: str = "ingest",
) -> Tuple[List[List[str]], str]:
    """
    Loads payload rows strictly from the master budget spreadsheet configured in
    `.env` (`PAYLOAD_BUDGET_SHEET_ID` / `PAYLOAD_BUDGET_GID` / `PAYLOAD_BUDGET_TAB_NAME`).
    """
    fleet_cat, target_ws_name, resolved_num = resolve_fleet_and_sheet(sheet_id, sheet_num, sheet_name)
    fleet_label = "Testing / NIM Fleet" if fleet_cat == "test" else "Main Fleet"
    master_sid = get_master_budget_sheet_id()
    master_gid = get_master_budget_gid() if fleet_cat == "main" else None
    staging_cap = get_staging_budget_override(context=budget_context)

    if not master_sid:
        logger.error(f"[{sheet_name}] PAYLOAD_BUDGET_SHEET_ID is not configured in .env.")
        return [], "Missing PAYLOAD_BUDGET_SHEET_ID in .env"

    cache_key = (master_sid, target_ws_name, resolved_num, budget_context, staging_cap)
    now_m = time.monotonic()
    with _PAYLOAD_ROWS_LOCK:
        cached = _PAYLOAD_ROWS_CACHE.get(cache_key)
        if cached is not None and (now_m - cached[0]) < _PAYLOAD_ROWS_TTL_SEC:
            return [list(r) for r in cached[1]], cached[2]

    try:
        logger.info(
            f"[{sheet_name}] Loading {fleet_label} payloads from env PAYLOAD_BUDGET_SHEET_ID "
            f"({master_sid} -> '{target_ws_name}', gid={master_gid}) for Sheet {resolved_num}..."
        )
        master_sh = gc.open_by_key(master_sid)
        master_ws = None
        if master_gid is not None:
            try:
                master_ws = next((w for w in master_sh.worksheets() if getattr(w, "id", None) == master_gid), None)
            except Exception:
                master_ws = None
        if master_ws is None:
            master_ws = master_sh.worksheet(target_ws_name)

        raw_rows = master_ws.get_all_values()
        if len(raw_rows) < 2:
            if raise_on_error:
                raise RuntimeError(f"Master sheet '{target_ws_name}' returned no payload rows")
            return [], f"Master sheet '{target_ws_name}' has no payload rows"

        row0_norm = {c.strip().lower() for c in raw_rows[0] if c and c.strip()}
        is_row0_header = ("filter group name" in row0_norm) and (
            "payload" in row0_norm or "overall fleet budget" in row0_norm or "sub filter payload" in row0_norm
        )
        if is_row0_header:
            header_row = raw_rows[0]
            data_start_idx = 1
            transformed_rows = [
                ["MASTER PAYLOADS — " + target_ws_name],
                [
                    "Filter Group Name",
                    "Sub Filter Name",
                    "Filter ID",
                    "Sub Filter Payload",
                    "FunnelGroupID",
                    f"Sheet {resolved_num} Budget",
                    "funnelId",
                    "FilterGroup Wise Funnel Selection >>",
                    "",
                    "",
                    "Payload",
                    "Platform Payload",
                    "Platform Link",
                ],
            ]
        else:
            if len(raw_rows) < 3:
                return [], f"Master sheet '{target_ws_name}' has no payload rows"
            header_row = raw_rows[1]
            data_start_idx = 2
            transformed_rows = [raw_rows[0], raw_rows[1]]

        hdr_map: Dict[str, int] = {
            c.strip().lower(): i for i, c in enumerate(header_row) if c and str(c).strip()
        }
        has_named_headers = "filter group name" in hdr_map

        def _col(name: str, default_idx: Optional[int] = None) -> Optional[int]:
            return hdr_map.get(name.strip().lower(), default_idx)

        def _get(r_vals: List[str], col_idx: Optional[int], default: str = "") -> str:
            if col_idx is None or col_idx < 0 or col_idx >= len(r_vals):
                return default
            return str(r_vals[col_idx] or "")

        header_col_count = len(header_row)
        is_single_sheet_schema = (target_ws_name == TEST_BUDGET_WORKSHEET_NAME) or (
            not has_named_headers and header_col_count <= 12
        )

        if has_named_headers:
            fg_name_idx = _col("filter group name", 0)
            sf_name_idx = _col("sub filter name")
            fid_idx = _col("filter id")
            fgid_idx = _col("funnelgroupid")
            overall_idx = _col("overall fleet budget")
            fnid_idx = _col("funnelid")
            sel_idx = next((i for k, i in hdr_map.items() if "funnel selection" in k), None)
            sheet_col_idx = _col(f"sheet {resolved_num} budget")
            payload_col_idx = _col("new updated payload")
            sub_payload_idx = _col("payload", _col("sub filter payload"))
            platform_payload_col_idx = _col("platform payload")
            platform_link_col_idx = _col("platform link")
        else:
            fg_name_idx = 0
            sf_name_idx = 1
            fid_idx = 2
            sub_payload_idx = 3
            fgid_idx = 4
            overall_idx = 5
            fnid_idx = 6
            sel_idx = 7
            sheet_col_idx = 8 if is_single_sheet_schema else (7 + resolved_num)
            payload_col_idx = 9 if is_single_sheet_schema else 12
            platform_payload_col_idx = 10 if is_single_sheet_schema else 13
            platform_link_col_idx = 11 if is_single_sheet_schema else 14

        active_rot_idx = 0
        for idx in range(data_start_idx, len(raw_rows)):
            r = raw_rows[idx]
            if not r or not any(c.strip() for c in r[:4]):
                continue
            raw_overall_str = _get(r, overall_idx, "").replace(",", "").strip()
            raw_sheet_str = _get(r, sheet_col_idx, "").replace(",", "").strip() if sheet_col_idx is not None else ""

            # Preserve blank P0 "Clear-All" budgets as "" instead of turning them into "0"
            if raw_overall_str == "" and raw_sheet_str == "":
                sheet_b_str = ""
            else:
                try:
                    overall_b = int(raw_overall_str) if raw_overall_str else 0
                except ValueError:
                    overall_b = 0

                sheet_b_val = None
                if raw_sheet_str.isdigit():
                    sheet_b_val = int(raw_sheet_str)
                if sheet_b_val is None:
                    sheet_b_val = overall_b if is_single_sheet_schema else get_sheet_budget_slice(
                        overall_b, resolved_num, rotation_offset=active_rot_idx
                    )
                if overall_b > 0:
                    active_rot_idx += 1
                sheet_b_str = str(sheet_b_val)

            primary_payload = _get(r, payload_col_idx).strip() or _get(r, sub_payload_idx).strip()
            platform_link = _get(r, platform_link_col_idx).strip()
            filter_id_val = _get(r, fid_idx).strip()
            if not filter_id_val and platform_link:
                filter_id_val = platform_link.rstrip("/").split("/")[-1]
            funnel_id_val = _get(r, fnid_idx).strip() or get_central_funnel_id()

            transformed_rows.append([
                _get(r, fg_name_idx).strip(),
                _get(r, sf_name_idx).strip(),
                filter_id_val,
                primary_payload,
                _get(r, fgid_idx).strip(),
                sheet_b_str,
                funnel_id_val,
                _get(r, sel_idx, "All").strip() or "All",
                "",
                "",
                primary_payload,
                _get(r, platform_payload_col_idx).strip() or primary_payload,
                platform_link,
            ])

        if len(transformed_rows) <= 2 and raise_on_error:
            raise RuntimeError(f"Master sheet '{target_ws_name}' yielded 0 active payload rows")
        if staging_cap > 0:
            transformed_rows = apply_staging_budget_cap(transformed_rows, staging_cap)
            logger.info(
                f"[{sheet_name}] 🧪 Applied staging budget cap ({budget_context}={staging_cap}/sheet) across diverse payloads."
            )
        source_label = f"Env Master ({master_sid}) -> '{target_ws_name}' (Sheet {resolved_num})"
        with _PAYLOAD_ROWS_LOCK:
            _PAYLOAD_ROWS_CACHE[cache_key] = (time.monotonic(), [list(r) for r in transformed_rows], source_label)
        logger.info(
            f"[{sheet_name}] Loaded {len(transformed_rows) - 2} master payloads for {fleet_label} Sheet {resolved_num}."
        )
        return transformed_rows, source_label
    except Exception as e:
        logger.error(f"[{sheet_name}] Failed loading master payloads from {master_sid}: {e}")
        if raise_on_error:
            raise
        return [], f"Failed to load master payloads ({e})"


def clear_payload_rows_cache() -> None:
    """Clears the in-memory payload rows TTL cache (useful in tests and rollover reloads)."""
    with _PAYLOAD_ROWS_LOCK:
        _PAYLOAD_ROWS_CACHE.clear()
