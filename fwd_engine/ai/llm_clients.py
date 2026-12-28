"""Shared LLM utility clients: NIM SSL/content-hash cache, Gemini Context Cache, and Feed Check 5-Try."""

import asyncio
import datetime
import logging
import os
import re
import ssl
import threading
from typing import Any, Dict, Optional

import aiohttp
import requests

try:
    import certifi
except ImportError:
    certifi = None

from fwd_engine.ai.gemini_call_tracker import record_gemini_call
from fwd_engine.ai.prompt_loader import parse_feed_check_verdict
from fwd_engine.core.config import create_sheet_settings
from fwd_engine.core.llm_config import (
    get_feed_check_general_model,
    get_feed_check_specific_model,
    get_gemini_default_model,
)
from fwd_engine.core.local_cache import is_5am_ist_cutoff, is_nim_drain_cutoff_window
from fwd_engine.core.paths import get_sheet_dir
from fwd_engine.core.sheet_registry import get_sheet_id
from fwd_engine.reporting.sheet_io import open_sheet_with_fallback

try:
    _init_snum = int(os.getenv("FWD_SHEET_NUM") or os.getenv("ACTIVE_SHEET_NUM") or "1")
    settings = create_sheet_settings(_init_snum, base_dir=get_sheet_dir(_init_snum))
except Exception:
    settings = None

Config_Sheet_ID = get_sheet_id("CONFIG_SHEET_ID")
GEMINI_TOKEN: str = (
    getattr(settings, "GEMINI_TOKEN", "")
    or os.getenv("GEMINI_API_KEY")
    or os.getenv("GEMINI_TOKEN", "")
)
_NIM_CONTENT_HASH_CACHE: Dict[str, str] = {}
_NIM_CACHE_LOCK = threading.Lock()


class GeminiCacheError(RuntimeError):
    """Raised when a cached Gemini request fails (expired cache, 403, 404, or unresolvable error)."""
    pass


def get_nim_ssl_context() -> ssl.SSLContext:
    try:
        if certifi is not None:
            return ssl.create_default_context(cafile=certifi.where())
        ctx = ssl.create_default_context()
        return ctx
    except Exception:
        return ssl._create_unverified_context()


def get_cached_nim_summary(content_hash: str) -> Optional[str]:
    with _NIM_CACHE_LOCK:
        return _NIM_CONTENT_HASH_CACHE.get(content_hash)


def store_cached_nim_summary(content_hash: str, summary: str, max_entries: int = 5000) -> None:
    if not content_hash or not summary:
        return
    with _NIM_CACHE_LOCK:
        if len(_NIM_CONTENT_HASH_CACHE) >= max_entries:
            keys_to_remove = list(_NIM_CONTENT_HASH_CACHE.keys())[:500]
            for k in keys_to_remove:
                _NIM_CONTENT_HASH_CACHE.pop(k, None)
        _NIM_CONTENT_HASH_CACHE[content_hash] = summary


def Create_Daily_Cache_Non_ASYNC(Gemini_Token, system_instruction):
    model_name = get_gemini_default_model()
    if not model_name:
        logging.error("GEMINI_DEFAULT_MODEL is not configured in .env; cannot create Gemini cache.")
        return None
    url = f"https://generativelanguage.googleapis.com/v1beta/cachedContents?key={Gemini_Token}"
    
    formData = {
        "model": f"models/{model_name}",
        "contents": [
            {
                "parts": [{"text": system_instruction}],
                "role": "user"
            }
        ],
        "ttl": "86400s" # 24 hours
    }

    try:
        # Using requests.post instead of aiohttp
        response = requests.post(url, json=formData, timeout=30)
        res = response.json()

        if response.status_code == 200:
            print(f"? Daily Cache Created: {res['name']}")
            return res['name']
        else:
            print(f"? Cache Creation Failed: {res}")
            return None
            
    except Exception as e:
        print(f"? Request Error: {e}")
        return None


async def Create_Daily_Cache(Gemini_Token, system_instruction):
    model_name = get_gemini_default_model()
    if not model_name:
        logging.error("GEMINI_DEFAULT_MODEL is not configured in .env; cannot create Gemini cache.")
        return None
    url = f"https://generativelanguage.googleapis.com/v1beta/cachedContents?key={Gemini_Token}"
    
    formData = {
        "model": f"models/{model_name}",
        "contents": [
            {
                "parts": [{"text": system_instruction}],
                "role": "user"
            }
        ],
        "ttl": "86400s"
    }

    async with aiohttp.ClientSession() as session:
        async with session.post(url, json=formData) as response:
            res = await response.json()
            if response.status == 200:
                print(f"? Daily Cache Created: {res['name']}")
                return res['name']
            else:
                print(f"? Cache Creation Failed: {res}")
                return None


async def Delete_Cache(cache_name, Gemini_Token):
    url = f"https://generativelanguage.googleapis.com/v1beta/{cache_name}?key={Gemini_Token}"
    async with aiohttp.ClientSession() as session:
        async with session.delete(url) as response:
            if response.status == 200:
                print("?? Cache cleared successfully.")


async def Delete_All_Caches(cache_data, token):
    for sector, cache_id in cache_data.items():
        # Only attempt to delete if the cache_id is not None
        if cache_id:
            print(f"? Deleting cache for: {sector}...")
            await Delete_Cache(cache_id, token)
        else:
            print(f"? Skipping {sector} (No cache ID found)")


def get_gemini_cache_validity_hours(cache_name: str, Gemini_Token: str):
    """
    Directly queries Gemini API: GET https://generativelanguage.googleapis.com/v1beta/{cache_name}?key={token}
    Returns: (is_valid: bool, remaining_hours: float, metadata: dict or None)
    """
    if not cache_name or not Gemini_Token:
        return False, 0.0, None

    clean_name = cache_name.strip()
    if not clean_name.startswith("cachedContents/"):
        clean_name = f"cachedContents/{clean_name}"

    url = f"https://generativelanguage.googleapis.com/v1beta/{clean_name}?key={Gemini_Token}"
    try:
        response = requests.get(url, timeout=10)
        if response.status_code == 200:
            data = response.json()
            exp_str = data.get("expireTime", "")
            if exp_str:
                clean_exp = exp_str.split(".")[0].replace("Z", "")
                exp_dt = datetime.datetime.fromisoformat(clean_exp).replace(tzinfo=datetime.timezone.utc)
                now_utc = datetime.datetime.now(datetime.timezone.utc)
                remaining_secs = (exp_dt - now_utc).total_seconds()
                remaining_hours = remaining_secs / 3600.0
                if remaining_hours > 0:
                    return True, remaining_hours, data
                else:
                    return False, 0.0, data
            return True, 0.0, data
        else:
            return False, 0.0, None
    except Exception as e:
        logging.warning(f"Error checking Gemini Cache validity for {clean_name}: {e}")
        return False, 0.0, None


def ensure_valid_gemini_cache(
    gc: Any,
    current_cache_id: Optional[str],
    prompt_text: str,
    gemini_token: str,
    min_hours_required: float = 20.0,
):
    """
    Validates current_cache_id against Gemini API.
    Opt-in via ENABLE_GEMINI_IF_CONTEXT_CACHE=true (default OFF because IF runs on NVIDIA NIM).
    """
    if os.getenv("ENABLE_GEMINI_IF_CONTEXT_CACHE", "false").strip().lower() != "true":
        return current_cache_id or "", False

    tok = (
        gemini_token
        or getattr(settings, "GEMINI_TOKEN", "")
        or getattr(settings, "GEMINI_API_KEY", "")
        or os.getenv("GEMINI_API_KEY", "")
    )

    if current_cache_id and tok:
        is_valid, remaining_h, meta = get_gemini_cache_validity_hours(current_cache_id, tok)
        if is_valid and remaining_h >= min_hours_required:
            logging.info(
                f"✅ Gemini Cache ID {current_cache_id} is healthy with {remaining_h:.1f} hours remaining "
                f"(>= {min_hours_required:.1f}h requirement). Utilizing existing cache."
            )
            return current_cache_id, False
        else:
            if not is_valid:
                logging.warning(f"⚠️ Gemini Cache ID {current_cache_id} is INVALID or EXPIRED in Gemini API.")
            else:
                logging.warning(
                    f"⚠️ Gemini Cache ID {current_cache_id} has only {remaining_h:.1f} hours remaining "
                    f"(below required {min_hours_required:.1f}h). Proactively creating fresh 24h cache..."
                )

    if not tok or not prompt_text:
        logging.error("Cannot regenerate Gemini Cache: missing Gemini token or prompt text.")
        return current_cache_id or "", False

    cache_model = get_gemini_default_model()
    if not cache_model:
        logging.error("Cannot regenerate Gemini Cache: GEMINI_DEFAULT_MODEL missing in .env.")
        return current_cache_id or "", False

    logging.info(f"🚀 Creating fresh 24-hour Gemini Cache (ttl=86400s, model={cache_model})...")
    new_cache_name = Create_Daily_Cache_Non_ASYNC(tok, prompt_text)
    if not new_cache_name:
        logging.error("❌ Failed creating new 24-hour Gemini Cache.")
        return current_cache_id or "", False

    now_ist = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=5, minutes=30)))
    date_str = now_ist.strftime("%d/%b/%Y %H:%M:%S")

    # Persist to Config Sheet Row 3
    cfg_id = (
        Config_Sheet_ID
        or get_sheet_id("CONFIG_SHEET_ID")
        or getattr(settings, "Config_Sheet_ID", "")
    )
    if gc and cfg_id:
        try:
            try:
                cfg_sheet = gc.open_by_key(cfg_id)
            except Exception:
                cfg_sheet = open_sheet_with_fallback(gc, cfg_id)
            ws_bp = cfg_sheet.worksheet("Base_Prompt_FunnelWise (CF>>IF>>Feed)")
            ws_bp.update(range_name="F3", values=[[new_cache_name]], value_input_option="RAW")
            ws_bp.update(range_name="K3:M3", values=[[f"models/{cache_model}", date_str, "Success"]], value_input_option="USER_ENTERED")
            ws_bp.update(range_name="Q3", values=[["Success"]], value_input_option="USER_ENTERED")
            logging.info(f"✅ Persisted fresh 24h Gemini Cache ID {new_cache_name} to Config Sheet row 3.")
        except Exception as persist_err:
            logging.warning(f"Failed persisting fresh Cache ID to Config Sheet: {persist_err}")

    return new_cache_name, True


async def run_feed_check_verification_async(
    session: Optional[aiohttp.ClientSession],
    domain: str,
    feed_name: str,
    summary: str,
    centralised_prompts: Optional[dict] = None,
    gemini_token: str = GEMINI_TOKEN,
) -> str:
    """Feed Check via FEED_CHECK_SPECIFIC_MODEL / FEED_CHECK_GENERAL_MODEL.

    Sends the website extract only once (avoiding 50% duplicate input token waste when the
    prompt template already embeds YYYY/YYY) and returns the first clean "Yes"/"No" verdict
    at temperature=0.0. Retries internally only on empty/truncated output or transient HTTP
    errors; full Industry -> Feed -> Feed Check regeneration retries happen in Extract_AI_Engine_Output.
    """
    if is_nim_drain_cutoff_window() or is_5am_ist_cutoff():
        logging.info(f"⏰ [23:30 IST Prediction Cutoff] Skipping Feed Check verification for {domain}.")
        return ""
    if not feed_name or not summary or not gemini_token or session is None:
        return ""
    cp_fc = centralised_prompts if isinstance(centralised_prompts, dict) else {}
    fc_spec = cp_fc.get("feed_check_prompts_by_feed") or (cp_fc.get("feed_check", {}) or {}).get("prompts_by_feed") or {}
    fc_gen = cp_fc.get("feed_check_general_prompt") or (cp_fc.get("feed_check", {}) or {}).get("general_prompt") or ""
    f_key = str(feed_name).strip().lower()
    if f_key in fc_spec and fc_spec[f_key]:
        fc_prompt = fc_spec[f_key]
        fc_model = get_feed_check_specific_model()
    else:
        fc_prompt = fc_gen
        fc_model = get_feed_check_general_model()
    if not fc_prompt or not fc_model:
        if fc_prompt and not fc_model:
            logging.error("Feed Check model env var (FEED_CHECK_SPECIFIC_MODEL / FEED_CHECK_GENERAL_MODEL) is missing.")
        return ""
    feed_def = ""
    try:
        import fwd_engine.pipeline.engine as _pe
        fmap = (
            getattr(_pe, "config_feed_name_funnel_map", None)
            or (getattr(_pe, "_RUN_CACHE", {}) or {}).get("feed_mappings", {}).get("FeedNameFunnelMap")
            or {}
        )
        frow = fmap.get(str(feed_name).strip()) or fmap.get(f_key)
        if isinstance(frow, (list, tuple)) and len(frow) > 7 and frow[7] is not None:
            feed_def = str(frow[7]).strip()
    except Exception:
        feed_def = ""
    # Detect whether the prompt template already embeds the website extract placeholder
    _had_summary_placeholder = bool(re.search(r"YYYY|YYY", fc_prompt))
    # Single-pass placeholder substitution (handles XXXX/XXX, YYYY/YYY, ZZZ/ZZ cleanly)
    _ph_map = {
        "XXXX": domain or "",
        "XXX": domain or "",
        "YYYY": summary or "",
        "YYY": summary or "",
        "ZZZ": feed_def,
        "ZZ": feed_def,
    }
    fc_prompt = re.sub(
        r"XXXX|XXX|YYYY|YYY|ZZZ|ZZ",
        lambda m: _ph_map.get(m.group(0), m.group(0)),
        fc_prompt,
    )
    fc_temp = float(os.getenv("GEMINI_FEED_CHECK_TEMP", "0") or 0.0)
    try:
        max_attempts = max(1, min(5, int(os.getenv("GEMINI_FEED_CHECK_HTTP_RETRIES", "3") or 3)))
    except Exception:
        max_attempts = 3

    user_text = (
        f"Domain: {domain}\nFeed Name: {feed_name}"
        if _had_summary_placeholder
        else f"Domain: {domain}\nFeed Name: {feed_name}\n\nWebsite Extract:\n{summary}"
    )

    fc_url = f"https://generativelanguage.googleapis.com/v1beta/models/{fc_model}:generateContent?key={gemini_token}"
    for attempt in range(max_attempts):
        try:
            fc_payload = {
                "system_instruction": {"parts": [{"text": fc_prompt}]},
                "contents": [{"parts": [{"text": user_text}]}],
                "generationConfig": {"temperature": fc_temp, "maxOutputTokens": 2048},
            }
            record_gemini_call("feed_check")
            async with session.post(fc_url, json=fc_payload, timeout=aiohttp.ClientTimeout(total=60), ssl=False) as fc_resp:
                if fc_resp.status == 200:
                    fc_json = await fc_resp.json()
                    raw_fc = (
                        (fc_json or {}).get("candidates", [{}])[0]
                        .get("content", {})
                        .get("parts", [{}])[0]
                        .get("text", "")
                        .strip()
                    )
                    verdict = parse_feed_check_verdict(raw_fc)
                    if verdict in ("Yes", "No"):
                        return verdict
                    if attempt + 1 < max_attempts:
                        logging.info(f"Feed Verification returned unparseable output (attempt {attempt + 1}/{max_attempts}) for {domain}; retrying...")
                        continue
                elif fc_resp.status in (429, 500, 502, 503, 504) and attempt + 1 < max_attempts:
                    backoff = min(8.0, 1.5 * (2 ** attempt))
                    logging.warning(f"Feed Verification HTTP {fc_resp.status} for {domain} (attempt {attempt + 1}/{max_attempts}); backing off {backoff:.1f}s")
                    await asyncio.sleep(backoff)
                    continue
                else:
                    err_body = (await fc_resp.text())[:200]
                    logging.warning(f"Feed Verification non-200 HTTP {fc_resp.status} for {domain} (attempt {attempt + 1}/{max_attempts}): {err_body}")
        except Exception as fc_err:
            logging.warning(f"Feed Verification (Col AP) attempt {attempt + 1}/{max_attempts} failed for {domain}: {fc_err}")
            if attempt + 1 < max_attempts:
                await asyncio.sleep(min(4.0, 1.0 * (attempt + 1)))
    return ""

