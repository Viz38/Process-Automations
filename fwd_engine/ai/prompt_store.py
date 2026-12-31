"""Daily Google-Sheet-backed local CSV cache for all LLM prompts & taxonomy mappings.

Guarantees:
  - Zero prompts or proprietary taxonomy mappings are ever hardcoded in git.
  - Fetches once per IST day from `CONFIG_SHEET_ID` (`Discovery - Prompts`, `SR - Prompts`,
    `Companies Data - Prompts`, `Feed Check - Prompts`) and persists to gitignored
    `<runtime_root>/runtime/config_cache/{prompts_cache.csv,taxonomy_cache.csv,.config_sync_meta.json}`.
  - Subsequent reads on the same IST day serve straight from local CSV (0 Sheets API calls).
  - Survives transient Google Sheets outages cleanly by serving the latest local CSV snapshot.
  - Supports explicit on-demand refresh (`force=True`) via secure `/discovery/config/refresh`.
"""

from __future__ import annotations

import asyncio
import csv
import datetime
import json
import logging
import os
import tempfile
import threading
from typing import Any, Dict, List, Optional, Tuple

from fwd_engine.core.paths import get_runtime_root
from fwd_engine.core.sheet_registry import get_sheet_id

logger = logging.getLogger("PromptStore")
_PROMPT_CSV_LOCK = threading.Lock()
_IST_TZ = datetime.timezone(datetime.timedelta(hours=5, minutes=30))

CONFIG_SHEET_ID = get_sheet_id("CONFIG_SHEET_ID")

CSV_HEADERS = ["tab", "department", "process_step", "industry", "prompt", "extra_id", "tag", "tag_status"]
TAXONOMY_CSV_HEADERS = [
    "kind",
    "industry_funnel",
    "industry_funnel_id",
    "sl_no",
    "feed_name",
    "feed_id",
    "feed_type",
    "publishing_funnel_name",
    "publishing_funnel_id",
    "feed_curation_type",
    "definition",
]


def get_config_cache_dir() -> str:
    env_dir = os.getenv("CONFIG_CACHE_DIR", "").strip()
    if env_dir:
        return os.path.abspath(env_dir)
    return os.path.join(get_runtime_root(), "runtime", "config_cache")


def get_prompts_csv_path() -> str:
    env_p = os.getenv("PROMPTS_CACHE_CSV", "").strip()
    if env_p:
        return os.path.abspath(env_p)
    return os.path.join(get_config_cache_dir(), "prompts_cache.csv")


def get_taxonomy_csv_path() -> str:
    env_p = os.getenv("TAXONOMY_CACHE_CSV", "").strip()
    if env_p:
        return os.path.abspath(env_p)
    return os.path.join(get_config_cache_dir(), "taxonomy_cache.csv")


def get_sync_meta_path() -> str:
    return os.path.join(get_config_cache_dir(), ".config_sync_meta.json")


# Backward-compatible attribute for legacy callers/tests
PROMPTS_CSV_PATH = get_prompts_csv_path()


def _today_ist_iso() -> str:
    return datetime.datetime.now(_IST_TZ).strftime("%Y-%m-%d")


def _atomic_write_csv(path: str, fieldnames: List[str], rows: List[Dict[str, str]]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    with _PROMPT_CSV_LOCK:
        fd, tmp = tempfile.mkstemp(dir=parent, prefix=f".{os.path.basename(path)}.", suffix=".tmp")
        try:
            with os.fdopen(fd, mode="w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                for r in rows:
                    writer.writerow({k: str(r.get(k, "") or "") for k in fieldnames})
            os.replace(tmp, path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise


def _atomic_write_json(path: str, data: Dict[str, Any]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=f".{os.path.basename(path)}.", suffix=".tmp")
    try:
        with os.fdopen(fd, mode="w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def load_sync_meta() -> Dict[str, Any]:
    meta_path = get_sync_meta_path()
    if not os.path.exists(meta_path):
        return {}
    try:
        with open(meta_path, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def load_prompts_from_csv(csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    target = csv_path or get_prompts_csv_path()
    if not os.path.exists(target) or os.path.getsize(target) == 0:
        return []
    try:
        with open(target, mode="r", encoding="utf-8", newline="") as f:
            return [dict(r) for r in csv.DictReader(f)]
    except Exception as e:
        logger.warning(f"Failed to read prompts CSV {target}: {e}")
        return []


def save_prompts_to_csv(rows: List[Dict[str, str]], csv_path: Optional[str] = None) -> None:
    target = csv_path or get_prompts_csv_path()
    _atomic_write_csv(target, CSV_HEADERS, rows)


def load_taxonomy_from_csv(csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    target = csv_path or get_taxonomy_csv_path()
    if not os.path.exists(target) or os.path.getsize(target) == 0:
        return []
    try:
        with open(target, mode="r", encoding="utf-8", newline="") as f:
            return [dict(r) for r in csv.DictReader(f)]
    except Exception as e:
        logger.warning(f"Failed to read taxonomy CSV {target}: {e}")
        return []


def save_taxonomy_to_csv(rows: List[Dict[str, str]], csv_path: Optional[str] = None) -> None:
    target = csv_path or get_taxonomy_csv_path()
    _atomic_write_csv(target, TAXONOMY_CSV_HEADERS, rows)


def _extract_prompt_and_taxonomy_rows(
    tab_values: Dict[str, List[List[str]]],
) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    prompts_out: List[Dict[str, str]] = []
    taxonomy_out: List[Dict[str, str]] = []

    # 1. Discovery - Prompts (Cols A..E: Department, Process Step, Industry, Prompt, Industry Funnel ID)
    disc_vals = tab_values.get("Discovery - Prompts") or []
    if_pred_prompt_text = ""
    for r in disc_vals[1:]:
        if len(r) < 4:
            continue
        dept = str(r[0]).strip()
        step = str(r[1]).strip()
        ind = str(r[2]).strip()
        prompt_txt = str(r[3])
        if_id = str(r[4]).strip() if len(r) > 4 else ""
        if if_id == "-":
            if_id = ""
        prompts_out.append({
            "tab": "Discovery - Prompts",
            "department": dept,
            "process_step": step,
            "industry": ind,
            "prompt": prompt_txt,
            "extra_id": if_id,
        })
        if step.lower() == "industry prediction" and prompt_txt.strip():
            if_pred_prompt_text = prompt_txt
        if ind and ind.lower() != "all" and if_id:
            taxonomy_out.append({
                "kind": "industry_funnel",
                "industry_funnel": ind,
                "industry_funnel_id": if_id,
                "sl_no": "",
                "feed_name": "",
                "feed_id": "",
                "feed_type": "",
                "publishing_funnel_name": "",
                "publishing_funnel_id": "",
                "feed_curation_type": "",
                "definition": "",
            })

    # Dynamically link Industry Prediction serial numbers (1..N) onto industry_funnel taxonomy rows
    if if_pred_prompt_text and taxonomy_out:
        try:
            from fwd_engine.ai.industry_funnel_map import (
                _match_label_in_live_map,
                parse_if_prompt_categories,
            )

            live_if_map = {
                r["industry_funnel"].strip().lower(): (r["industry_funnel"].strip(), r["industry_funnel_id"].strip())
                for r in taxonomy_out
                if r.get("kind") == "industry_funnel" and r.get("industry_funnel") and r.get("industry_funnel_id")
            }
            if_id_to_num: Dict[str, str] = {}
            for num_str, cat_label in parse_if_prompt_categories(if_pred_prompt_text).items():
                if cat_label.upper() in {"MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER"}:
                    continue
                matched_name, matched_id = _match_label_in_live_map(cat_label, live_if_map)
                if matched_name and matched_id and matched_id not in if_id_to_num:
                    if_id_to_num[matched_id] = num_str
            for r in taxonomy_out:
                if r.get("kind") == "industry_funnel" and not r.get("sl_no"):
                    r["sl_no"] = if_id_to_num.get(r.get("industry_funnel_id", ""), "")
        except Exception as e:
            logger.debug(f"Could not derive IF serial numbers from Industry Prediction prompt: {e}")

    # 2. SR - Prompts (Cols A..I: Industry Funnel, Sl. No., Feed, Feed ID, Feed Type, PF Name, PF ID, Definition, Curation Type)
    sr_vals = tab_values.get("SR - Prompts") or []
    for r in sr_vals[1:]:
        if len(r) < 3:
            continue
        ind_f = str(r[0]).strip()
        sl_no = str(r[1]).strip()
        feed_name = str(r[2]).strip()
        feed_id = str(r[3]).strip() if len(r) > 3 else ""
        feed_type = str(r[4]).strip() if len(r) > 4 else ""
        pf_name = str(r[5]).strip() if len(r) > 5 else ""
        pf_id = str(r[6]).strip() if len(r) > 6 else ""
        definition = str(r[7]).strip() if len(r) > 7 else ""
        curation_type = str(r[8]).strip() if len(r) > 8 else ""
        if not ind_f and sl_no.lower() == "gemini prompt sd ld":
            prompts_out.append({
                "tab": "SR - Prompts",
                "department": "",
                "process_step": sl_no,
                "industry": "",
                "prompt": feed_name,
                "extra_id": "",
            })
            continue
        if feed_name or feed_id:
            taxonomy_out.append({
                "kind": "feed",
                "industry_funnel": ind_f,
                "industry_funnel_id": "",
                "sl_no": sl_no,
                "feed_name": feed_name,
                "feed_id": feed_id,
                "feed_type": feed_type,
                "publishing_funnel_name": pf_name,
                "publishing_funnel_id": pf_id,
                "feed_curation_type": curation_type,
                "definition": definition,
            })
            prompts_out.append({
                "tab": "SR - Prompts",
                "department": ind_f,
                "process_step": sl_no,
                "industry": feed_name,
                "prompt": definition,
                "extra_id": feed_id,
            })

    # 3. Companies Data - Prompts (Cols A..C: Department, Process Step, Prompt)
    cdp_vals = tab_values.get("Companies Data - Prompts") or []
    for r in cdp_vals[1:]:
        if len(r) < 3:
            continue
        prompts_out.append({
            "tab": "Companies Data - Prompts",
            "department": str(r[0]).strip(),
            "process_step": str(r[1]).strip(),
            "industry": "",
            "prompt": str(r[2]),
            "extra_id": "",
        })

    # 4. Feed Check - Prompts (Cols A..J: Sl.No, Date, Feed Name, Prompt, Feed ID, Feed Type, Prompt Link, MsgID, Tags, Tag Status)
    fc_vals = tab_values.get("Feed Check - Prompts") or []
    for r in fc_vals[1:]:
        if len(r) < 4:
            continue
        f_name = str(r[2]).strip()
        p_txt = str(r[3])
        fid = str(r[4]).strip() if len(r) > 4 else ""
        tag = str(r[8]).strip() if len(r) > 8 else ""
        tag_status = str(r[9]).strip() if len(r) > 9 else ""
        if f_name and p_txt.strip():
            prompts_out.append({
                "tab": "Feed Check - Prompts",
                "department": "Feed Check",
                "process_step": f_name,
                "industry": f_name,
                "prompt": p_txt,
                "extra_id": fid,
                "tag": tag,
                "tag_status": tag_status,
            })

    return prompts_out, taxonomy_out


def resolve_feed_check_tag(
    centralised_prompts: Optional[dict],
    feed_name: str,
    feed_id: str = "",
    feed_check_result: str = "",
) -> str:
    """Resolve the active Feed Check Col I tag for a domain that received Feed Check == 'Yes'.

    Lookup precedence:
      1. Exact Feed ID match (`feed_check_tags_by_feed_id`, populated only when Col J == 'Created').
      2. Case-insensitive Feed Name match (`feed_check_tags_by_feed`).
      3. If the feed has a dedicated specific prompt (`feed_check_prompts_by_feed`), return ''
         (never substitute the AllFeeds general tag for a specific-prompt row without a Created tag).
      4. Otherwise (AllFeeds general prompt), return `feed_check_general_tag` if populated & Created.
    """
    if not str(feed_check_result or "").strip().lower().startswith("yes"):
        return ""
    cp = centralised_prompts if isinstance(centralised_prompts, dict) else {}
    fid = str(feed_id or "").strip()
    fname = str(feed_name or "").strip().lower()
    tags_by_id = cp.get("feed_check_tags_by_feed_id") or {}
    tags_by_name = cp.get("feed_check_tags_by_feed") or {}
    prompts_by_name = cp.get("feed_check_prompts_by_feed") or {}

    if fid and fid in tags_by_id and str(tags_by_id[fid]).strip():
        return str(tags_by_id[fid]).strip()
    if fname and fname in tags_by_name and str(tags_by_name[fname]).strip():
        return str(tags_by_name[fname]).strip()
    if fname and fname in prompts_by_name:
        return ""
    return str(cp.get("feed_check_general_tag") or "").strip()


_FC_TAG_CACHE_STATE: Dict[str, Any] = {"path": "", "mtime": -1.0, "cp": {}}


def _load_feed_check_tag_maps_from_csv(csv_path: Optional[str] = None) -> Dict[str, Any]:
    """Load Feed Check Col I/J tag maps from local `prompts_cache.csv` (mtime-cached, supervisor-safe)."""
    target = csv_path or get_prompts_csv_path()
    try:
        mtime = os.path.getmtime(target)
    except OSError:
        return {}
    if _FC_TAG_CACHE_STATE["path"] == target and _FC_TAG_CACHE_STATE["mtime"] == mtime:
        return _FC_TAG_CACHE_STATE["cp"]
    prompts_by_name: Dict[str, str] = {}
    tags_by_name: Dict[str, str] = {}
    tags_by_id: Dict[str, str] = {}
    general_tag = ""
    for r in load_prompts_from_csv(target):
        if str(r.get("tab") or "").strip() != "Feed Check - Prompts":
            continue
        f_name = str(r.get("process_step") or r.get("industry") or "").strip().lower()
        p_txt = str(r.get("prompt") or "").strip()
        fid = str(r.get("extra_id") or "").strip()
        tag = str(r.get("tag") or "").strip()
        tag_st = str(r.get("tag_status") or "").strip().lower()
        if f_name == "allfeeds":
            if tag and tag_st == "created":
                general_tag = tag
            continue
        if f_name and p_txt:
            prompts_by_name[f_name] = p_txt
        if tag and tag_st == "created":
            if f_name:
                tags_by_name[f_name] = tag
            if fid:
                tags_by_id[fid] = tag
    cp = {
        "feed_check_prompts_by_feed": prompts_by_name,
        "feed_check_tags_by_feed": tags_by_name,
        "feed_check_tags_by_feed_id": tags_by_id,
        "feed_check_general_tag": general_tag,
    }
    _FC_TAG_CACHE_STATE["path"] = target
    _FC_TAG_CACHE_STATE["mtime"] = mtime
    _FC_TAG_CACHE_STATE["cp"] = cp
    return cp


def resolve_feed_check_tag_from_cache(
    feed_name: str,
    feed_id: str = "",
    feed_check_result: str = "",
    *,
    centralised_prompts: Optional[dict] = None,
    csv_path: Optional[str] = None,
) -> str:
    """Resolve the active Feed Check Col I tag from in-memory cache or daily `prompts_cache.csv`."""
    if not str(feed_check_result or "").strip().lower().startswith("yes"):
        return ""
    cp = centralised_prompts if (isinstance(centralised_prompts, dict) and "feed_check_tags_by_feed" in centralised_prompts) else None
    if cp is None:
        try:
            import fwd_engine.pipeline.engine as _pe
            rc = getattr(_pe, "_RUN_CACHE", None)
            rc_cp = rc.get("centralised_prompts") if isinstance(rc, dict) else None
            if isinstance(rc_cp, dict) and "feed_check_tags_by_feed" in rc_cp:
                cp = rc_cp
        except Exception:
            cp = None
    if cp is None:
        cp = _load_feed_check_tag_maps_from_csv(csv_path)
    return resolve_feed_check_tag(cp, feed_name, feed_id, feed_check_result)


def ensure_daily_config_synced(
    gc: Any,
    sheet_id: Optional[str] = None,
    *,
    force: bool = False,
) -> Dict[str, Any]:
    """
    Once-per-IST-day Config Sheet sync into gitignored `runtime/config_cache/`:
      - If `prompts_cache.csv` and `taxonomy_cache.csv` already exist for today IST and `force=False`,
        returns immediately from local CSV with ZERO Google Sheets API calls.
      - Otherwise fetches all 4 tabs in 1 batched call, atomically updates CSVs + metadata,
        and reloads the runtime taxonomy cache in memory.
      - On transient Google Sheets failure, preserves and returns existing local CSV caches.
    """
    today_iso = _today_ist_iso()
    prompts_path = get_prompts_csv_path()
    taxonomy_path = get_taxonomy_csv_path()
    meta = load_sync_meta()

    has_local_prompts = os.path.exists(prompts_path) and os.path.getsize(prompts_path) > 0
    has_local_taxonomy = os.path.exists(taxonomy_path) and os.path.getsize(taxonomy_path) > 0
    if not force and has_local_prompts and has_local_taxonomy and meta.get("synced_date_ist") == today_iso:
        existing_p = load_prompts_from_csv(prompts_path)
        existing_t = load_taxonomy_from_csv(taxonomy_path)
        return {
            "synced_from_sheet": False,
            "synced_date_ist": today_iso,
            "prompts_count": len(existing_p),
            "taxonomy_count": len(existing_t),
            "prompts_csv": prompts_path,
            "taxonomy_csv": taxonomy_path,
        }

    sid = (sheet_id or get_sheet_id("CONFIG_SHEET_ID") or CONFIG_SHEET_ID).strip()
    if gc is None or not sid:
        existing_p = load_prompts_from_csv(prompts_path)
        existing_t = load_taxonomy_from_csv(taxonomy_path)
        return {
            "synced_from_sheet": False,
            "synced_date_ist": meta.get("synced_date_ist", ""),
            "prompts_count": len(existing_p),
            "taxonomy_count": len(existing_t),
            "prompts_csv": prompts_path,
            "taxonomy_csv": taxonomy_path,
            "warning": "missing_gc_or_config_sheet_id",
        }

    tab_specs = (
        ("Discovery - Prompts", "'Discovery - Prompts'!A:E"),
        ("SR - Prompts", "'SR - Prompts'!A:I"),
        ("Companies Data - Prompts", "'Companies Data - Prompts'!A:C"),
        ("Feed Check - Prompts", "'Feed Check - Prompts'!A:J"),
    )

    try:
        sh = gc.open_by_key(sid)
        tab_values: Dict[str, List[List[str]]] = {}
        batched_ok = False
        if hasattr(sh, "values_batch_get"):
            try:
                resp = sh.values_batch_get([rng for _, rng in tab_specs])
                vranges = (resp or {}).get("valueRanges") if isinstance(resp, dict) else None
                if isinstance(vranges, list) and len(vranges) == len(tab_specs):
                    for (tab_name, _), vr in zip(tab_specs, vranges):
                        tab_values[tab_name] = (vr or {}).get("values") or []
                    batched_ok = True
            except Exception:
                batched_ok = False

        if not batched_ok:
            for tab_name, _ in tab_specs:
                try:
                    tab_values[tab_name] = sh.worksheet(tab_name).get_all_values()
                except Exception:
                    continue

        prompts_rows, taxonomy_rows = _extract_prompt_and_taxonomy_rows(tab_values)
        if prompts_rows:
            save_prompts_to_csv(prompts_rows, prompts_path)
        if taxonomy_rows:
            save_taxonomy_to_csv(taxonomy_rows, taxonomy_path)

        now_ist = datetime.datetime.now(_IST_TZ)
        new_meta = {
            "synced_date_ist": today_iso,
            "synced_at_ist": now_ist.isoformat(),
            "prompts_count": len(prompts_rows),
            "taxonomy_count": len(taxonomy_rows),
            "industry_funnels_count": sum(1 for r in taxonomy_rows if r.get("kind") == "industry_funnel"),
            "feeds_count": sum(1 for r in taxonomy_rows if r.get("kind") == "feed"),
        }
        _atomic_write_json(get_sync_meta_path(), new_meta)

        try:
            from fwd_engine.ai.industry_funnel_map import reload_taxonomy_cache
            reload_taxonomy_cache(taxonomy_path)
        except Exception:
            pass

        logger.info(
            f"✅ Daily Config Sync complete ({today_iso}): "
            f"{len(prompts_rows)} prompts, {new_meta['industry_funnels_count']} IFs, {new_meta['feeds_count']} feeds -> {get_config_cache_dir()}"
        )
        return {
            "synced_from_sheet": True,
            **new_meta,
            "prompts_csv": prompts_path,
            "taxonomy_csv": taxonomy_path,
        }
    except Exception as e:
        logger.warning(f"Daily Config Sheet sync failed ({e}); retaining cached CSVs in {get_config_cache_dir()}.")
        existing_p = load_prompts_from_csv(prompts_path)
        existing_t = load_taxonomy_from_csv(taxonomy_path)
        return {
            "synced_from_sheet": False,
            "synced_date_ist": meta.get("synced_date_ist", ""),
            "prompts_count": len(existing_p),
            "taxonomy_count": len(existing_t),
            "prompts_csv": prompts_path,
            "taxonomy_csv": taxonomy_path,
            "error": str(e),
        }


def sync_prompts_from_sheet(
    gc: Any,
    sheet_id: Optional[str] = None,
    csv_path: Optional[str] = None,
    force: bool = False,
) -> Tuple[List[Dict[str, str]], bool]:
    """
    Daily-cached prompt loader (builds local CSV if absent, refreshes once per IST day or on force=True).
    Returns `(rows, synced_from_sheet_bool)`.
    """
    res = ensure_daily_config_synced(gc, sheet_id=sheet_id, force=force)
    rows = load_prompts_from_csv(csv_path or res.get("prompts_csv"))
    return rows, bool(res.get("synced_from_sheet"))


def get_config_cache_status() -> Dict[str, Any]:
    """Returns non-secret metadata on the local daily prompt & taxonomy CSV caches."""
    meta = load_sync_meta()
    p_path = get_prompts_csv_path()
    t_path = get_taxonomy_csv_path()
    return {
        "cache_dir": get_config_cache_dir(),
        "prompts_csv_exists": os.path.exists(p_path) and os.path.getsize(p_path) > 0,
        "taxonomy_csv_exists": os.path.exists(t_path) and os.path.getsize(t_path) > 0,
        "synced_date_ist": meta.get("synced_date_ist", ""),
        "synced_at_ist": meta.get("synced_at_ist", ""),
        "is_current_day": meta.get("synced_date_ist") == _today_ist_iso(),
        "prompts_count": int(meta.get("prompts_count") or 0),
        "industry_funnels_count": int(meta.get("industry_funnels_count") or 0),
        "feeds_count": int(meta.get("feeds_count") or 0),
    }


async def start_prompt_sync_watcher(
    gc: Any,
    interval_sec: float = 3600.0,
    on_update: Optional[Any] = None,
) -> None:
    """Hourly background check that refreshes local Config Sheet CSVs automatically once per IST day."""
    while True:
        await asyncio.sleep(interval_sec)
        try:
            rows, changed = await asyncio.to_thread(sync_prompts_from_sheet, gc)
            if changed and on_update is not None:
                on_update(rows)
        except Exception as e:
            logger.debug(f"Daily prompt sync watcher error: {e}")
