"""Tracxn Write API actions (v2.2): CF->IF, IF->PF, Snooze, Irrelevant, Escalate, and Hashtag Sync."""

import asyncio
import contextvars
import datetime
import json
import logging
import os
import time
from typing import Any, Dict, List, Optional, Sequence, Tuple

import aiohttp
import requests

from fwd_engine.core.key_manager import TracxnKeyManager, get_sheet_tracxn_tokens
from fwd_engine.core.llm_config import get_central_funnel_id, get_tracxn_request_source
from fwd_engine.core.local_cache import is_5am_ist_cutoff, is_tracxn_write_cutoff_window, safe_str
from fwd_engine.core.paths import ROOT_DIR as _ROOT_DIR
from fwd_engine.ingestion.tracxn_client import TracxnClient

_FORCE_EXPLICIT_TRACXN_TOKEN: contextvars.ContextVar[bool] = contextvars.ContextVar("_FORCE_EXPLICIT_TRACXN_TOKEN", default=False)
_EXPLICIT_API_MAX_RETRIES: contextvars.ContextVar[Optional[int]] = contextvars.ContextVar("_EXPLICIT_API_MAX_RETRIES", default=None)

Discovery_Processing_TAG_NAME: str = "bu_llm_discovery_processing"
CURRENT_SHEET_NUM: int = 1
TRACXN_KEY_MANAGER: Optional[TracxnKeyManager] = None
TRACXN_CLIENT: Optional[TracxnClient] = None
Tracxn_API_Token: str = os.getenv("TRACXN_API_TOKEN", "")
STOP_FILE: str = ""


def configure_tracxn_actions(
    key_manager: Optional[TracxnKeyManager] = None,
    client: Optional[TracxnClient] = None,
    api_token: Optional[str] = None,
    stop_file: Optional[str] = None,
    sheet_num: Optional[int] = None,
) -> None:
    """Syncs active sheet's Tracxn key manager, client, token, stop-file, and sheet_num."""
    global TRACXN_KEY_MANAGER, TRACXN_CLIENT, Tracxn_API_Token, STOP_FILE, CURRENT_SHEET_NUM
    if key_manager is not None:
        TRACXN_KEY_MANAGER = key_manager
    if client is not None:
        TRACXN_CLIENT = client
    if api_token is not None:
        Tracxn_API_Token = api_token
    if stop_file is not None:
        STOP_FILE = stop_file
    if sheet_num is not None:
        CURRENT_SHEET_NUM = int(sheet_num)


def get_api_result(payload=None, api_url="https://platform.tracxn.com/api/2.2/domains", method='POST', token=None, max_retries=3):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        logging.info(f"⏰ [23:45 IST Tracxn Cutoff] Skipping outbound get_api_result({method} {api_url}).")
        return {'error': 'Tracxn 23:45 IST cutoff active'}
    if method == '':
        method = 'POST'
    if payload is None:
        payload = {}
    if 'dataset' not in payload:
        payload['dataset'] = 'internal'

    for attempt in range(max_retries):
        if token and str(token).strip() and token != Tracxn_API_Token:
            tok = str(token).strip()
        elif 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
            tok = TRACXN_KEY_MANAGER.acquire_sync() if hasattr(TRACXN_KEY_MANAGER, "acquire_sync") else TRACXN_KEY_MANAGER.get_token()
        else:
            tok = token or Tracxn_API_Token

        if not tok:
            print("Please pass the Token as it is mandatory for this project")
            return {'error': 'Missing Tracxn token'}

        headers = {
            "X-Request-Source": get_tracxn_request_source("Domain Search/Ingestion"),
            "accessToken": tok,
            "cache-control": "no-cache",
            "Content-Type": "application/json"
        }
        options = {
            'headers': headers,
            'allow_redirects': True
        }
        if 'blank' not in payload:
            options['json'] = payload

        try:
            options.setdefault("timeout", 30)
            if method.upper() == 'POST':
                response = requests.post(api_url, **options)
            elif method.upper() == 'PUT':
                response = requests.put(api_url, headers=headers, json=payload, timeout=30)
            else:
                raise ValueError("Invalid HTTP method. Use 'POST' or 'PUT'.")

            if response.status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status_code)
                if attempt < max_retries - 1:
                    continue
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            status_code = getattr(getattr(e, 'response', None), 'status_code', None)
            if status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, status_code)
                if attempt < max_retries - 1:
                    continue
            print(f"Error in getting API result (attempt {attempt+1}): {e}")
            if attempt == max_retries - 1:
                return {'error': str(e)}
    return {'error': 'Max retries exceeded'}


async def get_api_result_async(payload=None, api_url="https://platform.tracxn.com/api/2.2/domains", method='POST', token=None, session: aiohttp.ClientSession = None, max_retries: int = 3):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        logging.info(f"⏰ [23:45 IST Tracxn Cutoff] Skipping outbound get_api_result_async({method} {api_url}).")
        return {'error': 'Tracxn 23:45 IST cutoff active'}
    if method == '':
        method = 'POST'
    if payload is None:
        payload = {}
    if 'dataset' not in payload:
        payload['dataset'] = 'internal'

    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True

    override_retries = _EXPLICIT_API_MAX_RETRIES.get()
    effective_retries = override_retries if override_retries is not None else max_retries
    force_explicit = _FORCE_EXPLICIT_TRACXN_TOKEN.get()

    try:
        for attempt in range(effective_retries):
            if force_explicit and token and str(token).strip():
                tok = str(token).strip()
            elif attempt > 0 and 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
                tok = await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()
            elif token and str(token).strip() and token != Tracxn_API_Token:
                tok = str(token).strip()
            elif 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
                tok = await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()
            else:
                tok = token or Tracxn_API_Token

            if not tok:
                print("Please pass the Token as it is mandatory for this project")
                return {'error': 'Missing Tracxn token'}

            headers = {
                "X-Request-Source": get_tracxn_request_source("Domain Search/Ingestion"),
                "accessToken": tok,
                "cache-control": "no-cache",
                "Content-Type": "application/json"
            }

            try:
                req_timeout = aiohttp.ClientTimeout(total=30)
                if method.upper() == 'POST':
                    async with active_sess.post(api_url, json=payload, headers=headers, timeout=req_timeout) as response:
                        if response.status in (401, 403, 429, 502, 503, 504) and 'TRACXN_KEY_MANAGER' in globals():
                            TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
                            if attempt < effective_retries - 1:
                                await asyncio.sleep(1.0 * (2 ** attempt))
                                continue
                        response.raise_for_status()
                        return await response.json()
                elif method.upper() == 'PUT':
                    async with active_sess.put(api_url, json=payload, headers=headers, timeout=req_timeout) as response:
                        if response.status in (401, 403, 429, 502, 503, 504) and 'TRACXN_KEY_MANAGER' in globals():
                            TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
                            if attempt < effective_retries - 1:
                                await asyncio.sleep(1.0 * (2 ** attempt))
                                continue
                        response.raise_for_status()
                        return await response.json()
                else:
                    raise ValueError("Invalid HTTP method. Use 'POST' or 'PUT'.")
            except aiohttp.ClientResponseError as e:
                if e.status in (401, 403, 429, 502, 503, 504) and 'TRACXN_KEY_MANAGER' in globals():
                    TRACXN_KEY_MANAGER.handle_http_error(tok, e.status)
                    if attempt < effective_retries - 1:
                        await asyncio.sleep(1.0 * (2 ** attempt))
                        continue
                print(f"Error in getting API result (attempt {attempt+1}): {e}")
                if attempt == effective_retries - 1:
                    return {'error': str(e)}
            except aiohttp.ClientError as e:
                print(f"Network error in getting API result (attempt {attempt+1}): {e}")
                if attempt < effective_retries - 1:
                    await asyncio.sleep(1.0 * (2 ** attempt))
                    continue
                return {'error': str(e)}
        return {'error': 'Max retries exceeded'}
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


def _is_tracxn_write_apis_enabled() -> bool:
    return os.getenv("ENABLE_TRACXN_WRITE_APIS", "true").strip().lower() not in ("false", "0", "no")


def Domain_HashTag(domain, newtag='NO', token=None):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        return 'NO'
    if not _is_tracxn_write_apis_enabled():
        logging.info(f"[DRY-RUN] ENABLE_TRACXN_WRITE_APIS=false — skipping Domain_HashTag({domain}, {newtag})")
        return 'DRY_RUN_SKIPPED'
    payload = {"filter": {"domain": [domain]}, "dataset": "internal"}
    api_url = "https://platform.tracxn.com/api/2.2/domains"


    response = get_api_result(payload,api_url,'POST',token)


    if response and response.get("result") and response["result"][0] is not None:
        result = response["result"][0]

    else :
        print("Error Response in Company API : ",response)
        return 'NO'

    hastags = []
    msg = "-"
    dp = ''
    domainprofileid = ''

    try:
        domainprofileid = result["domainProfileId"]
    except KeyError:
        dp = 'NO'

    # print('New Tag : ', newtag)

    if dp == 'NO' or newtag == 'NO':
        return 'NO'

    # if result.get("keywords") and result["keywords"].get("hashTags"):
    if result.get('keywords') and result['keywords'].get('hashTags') is not None: 
        hastags = result['keywords']['hashTags']
    
    # print("HashTag Present : ",hastags)

    if newtag in hastags:
        return 'YES'
    elif newtag != 'NO' and newtag not in hastags:  
        hastags.append(newtag)   #hastags.append(newtag)   #[newtag]
        # print("Modified HashTag to Add : ",hastags)        
        Payload = {"id": domainprofileid, "name": domain, "domain": domain, "keywords": {"value": {"HASHTAGS": hastags}}, "dataset": "internal"}
        API_URL = f"https://platform.tracxn.com/data/entities/2.0/domain-profile?domain={domain}&tab=COMPANY_PROFILE"
#         print(API_URL)

        writestatus = get_api_result(Payload,API_URL,'PUT',token)

#         print('Tag writestatus', writestatus)

        if "errorCode" in writestatus and writestatus["errorCode"] is not None and writestatus["errorCode"] != 400000000 and writestatus["message"] is not None:
            return 'NO'
        else:
            return 'YES'


async def Domain_HashTag_async(domain, newtag='NO', token=None, session: aiohttp.ClientSession = None):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        return 'NO'
    if not _is_tracxn_write_apis_enabled():
        logging.info(f"[DRY-RUN] ENABLE_TRACXN_WRITE_APIS=false — skipping Domain_HashTag_async({domain}, {newtag})")
        return 'DRY_RUN_SKIPPED'
    payload = {"filter": {"domain": [domain]}, "dataset": "internal"}
    api_url = "https://platform.tracxn.com/api/2.2/domains"

    response = await get_api_result_async(payload, api_url, 'POST', token, session=session)

    if response and response.get("result") and response["result"][0] is not None:
        result = response["result"][0]
    else:
        print("Error Response in Company API: ", response)
        return 'NO'

    hashtags = []
    msg = "-"
    dp = ''
    domainprofileid = ''

    try:
        domainprofileid = result["domainProfileId"]
    except KeyError:
        dp = 'NO'

    if dp == 'NO' or newtag == 'NO':
        return 'NO'

    if result.get('keywords') and result['keywords'].get('hashTags') is not None:
        hashtags = result['keywords']['hashTags']

    if isinstance(newtag, (list, tuple, set)):
        tags_to_add = [str(t).strip() for t in newtag if str(t).strip() and str(t).strip() != 'NO']
    else:
        tags_to_add = [str(newtag).strip()] if newtag and str(newtag).strip() != 'NO' else []

    if not tags_to_add:
        return 'NO'

    needed = [t for t in tags_to_add if t not in hashtags]
    if not needed:
        return 'YES'

    hashtags.extend(needed)
    Payload = {"id": domainprofileid, "name": domain, "domain": domain, "keywords": {"value": {"HASHTAGS": hashtags}}, "dataset": "internal"}
    API_URL = f"https://platform.tracxn.com/data/entities/2.0/domain-profile?domain={domain}&tab=COMPANY_PROFILE"

    writestatus = await get_api_result_async(Payload, API_URL, 'PUT', token, session=session)

    if "errorCode" in writestatus and writestatus["errorCode"] is not None and writestatus["errorCode"] != 400000000 and writestatus["message"] is not None:
        return 'NO'
    else:
        return 'YES'


def _get_all_available_tracxn_tokens(preferred_token: Optional[str] = None) -> List[str]:
    """Collects all unique valid Tracxn tokens across configured key managers/env."""
    seen = set()
    ordered: List[str] = []

    def _add(tok: Any):
        s = str(tok).strip() if tok else ""
        if s and s != "NO" and s not in seen:
            seen.add(s)
            ordered.append(s)

    if preferred_token:
        _add(preferred_token)

    km = globals().get("TRACXN_KEY_MANAGER")
    if km is not None and hasattr(km, "tokens"):
        try:
            tok_list = list(km.tokens or [])
        except Exception:
            tok_list = []
        for t in tok_list:
            _add(t)

    tc = globals().get("TRACXN_CLIENT")
    if tc is not None:
        rot = getattr(tc, "token_rotator", None)
        if rot is not None and hasattr(rot, "tokens"):
            try:
                for t in list(rot.tokens or []):
                    _add(t)
            except Exception:
                pass
        if getattr(tc, "token", None):
            _add(tc.token)

    # Fall back to sheet-assigned tokens ONLY if no active tokens came from KeyManager/Client
    # (prevents cross-sheet token collision and avoids resurrecting expired 401/403 tokens).
    if not ordered or (len(ordered) == 1 and preferred_token and ordered[0] == str(preferred_token).strip()):
        for t in get_sheet_tracxn_tokens(CURRENT_SHEET_NUM, include_idle_sibling=True, root_dir=_ROOT_DIR):
            _add(t)
        _add(globals().get("Tracxn_API_Token"))
    return ordered


async def ensure_domain_hashtags_with_retry(
    domain: str,
    newtag,
    token: Optional[str] = None,
    session: aiohttp.ClientSession = None,
    delay_sec: float = 0.25,
) -> str:
    """
    Retries adding hashtag(s) until 'YES', cycling through every available Tracxn token
    at least once (and at least 3 total attempts if fewer than 3 tokens are configured).
    """
    if not domain or not newtag or newtag == "NO":
        return "NO"

    tokens = _get_all_available_tracxn_tokens(preferred_token=token)
    if not tokens:
        tokens = [token] if token else [None]

    attempts = list(tokens)
    while len(attempts) < max(len(tokens), 3):
        attempts.extend(tokens)
    attempts = attempts[:max(len(tokens), 3)]

    tok_flag = _FORCE_EXPLICIT_TRACXN_TOKEN.set(True)
    retry_flag = _EXPLICIT_API_MAX_RETRIES.set(1)
    try:
        for idx, tok in enumerate(attempts):
            if os.path.exists(STOP_FILE):
                break
            try:
                res = await Domain_HashTag_async(domain, newtag, token=tok, session=session)
                if str(res).strip().upper() in ("YES", "TRUE"):
                    return "YES"
            except Exception as err:
                logging.warning(f"Hashtag retry {idx + 1}/{len(attempts)} failed for {domain} ({newtag}): {err}")
            if idx < len(attempts) - 1 and delay_sec > 0:
                await asyncio.sleep(delay_sec)
        return "NO"
    finally:
        _FORCE_EXPLICIT_TRACXN_TOKEN.reset(tok_flag)
        _EXPLICIT_API_MAX_RETRIES.reset(retry_flag)


async def sync_post_movement_hashtags_async(
    domain: str,
    cf_if_status: str,
    if_pf_status: str,
    tag_status_if: str,
    tag_status_pf: str,
    tag_status_discovery: str,
    *,
    industry_funnel_id: str = "",
    output_data_if: str = "",
    token: Optional[str] = None,
    session: aiohttp.ClientSession = None,
    is_moved: Optional[bool] = None,
    feed_check_tag: str = "",
    existing_hashtags: Optional[Sequence[str]] = None,
    extra_tag_status_out: Optional[Dict[str, str]] = None,
) -> Tuple[str, str, str, str]:
    """
    Post-movement hashtag synchronization & retry helper:
      1. CF->IF == 'DONE' (moved to Industry Funnel) -> add bu_llm_industry_prediction (Col BB).
      2. IF->PF == 'DONE' -> add bu_llm_feed_prediction (Col BC).
      3. BOTH CF->IF == 'DONE' and IF->PF == 'DONE' -> add bu_llm_discovery_processing and Col BE='yes', else 'no'/''.
      4. Optional `feed_check_tag` (Feed Check - Prompts Col I, Col J == 'Created') -> merged into the
         single batched PUT strictly when IF->PF == 'DONE'. Status is reported in `extra_tag_status_out`.
    Returns (tag_status_if, tag_status_pf, tag_status_discovery, discovery_bq).
    """
    valid_movement_terminals = {
        "DONE", "YES", "TRUE", "MOVED", "MOVED_OUT",
        "SNOOZED", "MARKED_IRRELEVANT", "MARKED_FOR_LATER", "ESCALATED", "SKIPPED_UNASSIGNABLE"
    }
    cf_up = safe_str(cf_if_status).strip().upper()
    pf_up = safe_str(if_pf_status).strip().upper()
    ind_id = safe_str(industry_funnel_id).strip()
    if_val = safe_str(output_data_if).strip().upper()

    is_non_if_terminal = (
        cf_up in ("MARKED_IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED_FOR_LATER", "SKIPPED_UNASSIGNABLE")
        or (
            not ind_id
            and (
                any(term in if_val for term in ("22", "23", "IRRELEVANT", "ESCALATED", "SNOOZED", "MARKED"))
                or not if_val
            )
        )
    )
    cf_moved_to_if = (cf_up == "DONE") and not is_non_if_terminal
    pf_moved_done = (pf_up == "DONE")
    both_done = cf_moved_to_if and pf_moved_done

    tag_name_if = "bu_llm_industry_prediction"
    tag_name_pf = "bu_llm_feed_prediction"

    cur_tag_if = safe_str(tag_status_if).strip()
    cur_tag_pf = safe_str(tag_status_pf).strip()
    cur_tag_disc = safe_str(tag_status_discovery).strip()

    clean_fc_tag = safe_str(feed_check_tag).strip()
    existing_lower = {safe_str(t).strip().lower() for t in (existing_hashtags or []) if safe_str(t).strip()}
    fc_tag_already_present = bool(clean_fc_tag) and (clean_fc_tag.lower() in existing_lower)

    need_if = cf_moved_to_if and (cur_tag_if.upper() not in ("YES", "TRUE"))
    need_pf = pf_moved_done and (cur_tag_pf.upper() not in ("YES", "TRUE"))
    need_disc = both_done and (cur_tag_disc.upper() not in ("YES", "TRUE"))
    need_fc_tag = bool(clean_fc_tag) and pf_moved_done and not fc_tag_already_present

    # Merge all missing post-movement hashtags into a single Tracxn GET+PUT call
    tags_to_add = []
    if need_if:
        tags_to_add.append(tag_name_if)
    if need_pf:
        tags_to_add.append(tag_name_pf)
    if need_disc:
        tags_to_add.extend([Discovery_Processing_TAG_NAME, "Unified_Engine_Processed"])
    if need_fc_tag and clean_fc_tag.lower() not in {t.lower() for t in tags_to_add}:
        tags_to_add.append(clean_fc_tag)

    batch_res = ""
    if tags_to_add:
        batch_res = await ensure_domain_hashtags_with_retry(
            domain, tags_to_add, token=token, session=session
        )
        if need_if:
            cur_tag_if = batch_res
        if need_pf:
            cur_tag_pf = batch_res
        if need_disc:
            cur_tag_disc = batch_res

    if extra_tag_status_out is not None:
        if not clean_fc_tag or not pf_moved_done:
            extra_tag_status_out["feed_check_tag"] = ""
        elif fc_tag_already_present:
            extra_tag_status_out["feed_check_tag"] = "YES"
        else:
            extra_tag_status_out["feed_check_tag"] = batch_res

    if both_done:
        discovery_bq = "yes" if safe_str(cur_tag_disc).strip().upper() in ("YES", "TRUE") else "no"
    else:
        cur_tag_disc = ""
        moved_any = is_moved if is_moved is not None else (
            cf_up in valid_movement_terminals or pf_up in valid_movement_terminals
        )
        discovery_bq = "no" if moved_any else ""

    return cur_tag_if, cur_tag_pf, cur_tag_disc, discovery_bq


async def Domain_HashTag_Remove_async(domain, remove_tag='NO', token=None, session: aiohttp.ClientSession = None):
    if not _is_tracxn_write_apis_enabled():
        logging.info(f"[DRY-RUN] ENABLE_TRACXN_WRITE_APIS=false — skipping Domain_HashTag_Remove_async({domain}, {remove_tag})")
        return 'DRY_RUN_SKIPPED'
    payload = {"filter": {"domain": [domain]}, "dataset": "internal"}
    api_url = "https://platform.tracxn.com/api/2.2/domains"

    response = await get_api_result_async(payload, api_url, 'POST', token, session=session)

    if response and response.get("result") and response["result"][0] is not None:
        result = response["result"][0]
    else:
        print("? Error in company API response: ", response)
        return 'NO'

    hashtags = []
    dp = ''
    domain_profile_id = ''

    try:
        domain_profile_id = result["domainProfileId"]
    except KeyError:
        dp = 'NO'

    if dp == 'NO' or remove_tag == 'NO':
        return 'NO'

    if result.get('keywords') and result['keywords'].get('hashTags'):
        hashtags = result['keywords']['hashTags']

    print("? Current hashtags:", hashtags)

    if remove_tag in hashtags:
        new_hashtags = [h for h in hashtags if h != remove_tag]
        print("? New hashtags after removal:", new_hashtags)

        update_payload = {
            "id": domain_profile_id,
            "keywords": {"value": {"HASHTAGS": new_hashtags}},
            "dataset": "internal"
        }

        update_url = f"https://platform.tracxn.com/data/entities/2.0/domain-profile?domain={domain}&tab=COMPANY_PROFILE"
        write_status = await get_api_result_async(update_payload, update_url, 'PUT', token, session=session)

        if (
            "errorCode" in write_status and write_status["errorCode"] is not None
            and write_status["errorCode"] != 400000000
            and write_status.get("message") is not None
        ):
            return 'NO'
        else:
            return 'YES'
    else:
        print("?? Remove tag not found in hashtags.")
        return 'YES'


def _resolve_tracxn_sync_token(token=None) -> str:
    if token and str(token).strip() and token != Tracxn_API_Token:
        return str(token).strip()
    if 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
        return TRACXN_KEY_MANAGER.acquire_sync() if hasattr(TRACXN_KEY_MANAGER, "acquire_sync") else TRACXN_KEY_MANAGER.get_token()
    return token or Tracxn_API_Token


async def _resolve_tracxn_async_token(token=None) -> str:
    if token and str(token).strip() and token != Tracxn_API_Token:
        return str(token).strip()
    if 'TRACXN_KEY_MANAGER' in globals() and TRACXN_KEY_MANAGER is not None:
        return await TRACXN_KEY_MANAGER.acquire() if hasattr(TRACXN_KEY_MANAGER, "acquire") else TRACXN_KEY_MANAGER.get_token()
    return token or Tracxn_API_Token


def WriteAPI_Domain_Funnel(domainProfileId, source_funnelID, filterGroupId, filterId, dest_Funnel, status, comments, token=None, is_pf_move: bool = False):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        return 'FALSE'
    if not _is_tracxn_write_apis_enabled():
        logging.info(f"[DRY-RUN] ENABLE_TRACXN_WRITE_APIS=false — skipping WriteAPI_Domain_Funnel({domainProfileId}, {status} -> {dest_Funnel})")
        return 'DRY_RUN_SKIPPED'
    effective_source_funnel = str(source_funnelID or "").strip()
    if not effective_source_funnel or effective_source_funnel == "-":
        effective_source_funnel = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None else get_central_funnel_id()
    if not domainProfileId or not effective_source_funnel or not dest_Funnel or not status:
        return 'FALSE'
    tok = _resolve_tracxn_sync_token(token)
    ret = 'NO'
    if status in ('SNOOZED', 'MARKED_IRRELEVANT', 'MARKED_FOR_LATER', 'ESCALATED'):
        Domain_Funnel_Assign(domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, tok)
        time.sleep(0.5)
        ret = Change_Domain_Funnel_Status(domainProfileId, effective_source_funnel, filterGroupId, filterId, status, comments, tok)
    elif status == 'MOVED_OUT':
        Domain_Funnel_Assign(domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, tok)
        time.sleep(0.5)
        ret = Change_Domain_Funnel_Moved_Out(domainProfileId, effective_source_funnel, filterGroupId, filterId, dest_Funnel, comments, tok)
    return 'TRUE' if ret == 'YES' else 'FALSE'


async def WriteAPI_Domain_Funnel_async(domainProfileId, source_funnelID, filterGroupId, filterId, dest_Funnel, status, comments, token=None, session: aiohttp.ClientSession = None, is_pf_move: bool = False, snooze_days: str = "30"):
    if is_tracxn_write_cutoff_window() or is_5am_ist_cutoff():
        return 'FALSE'
    if not _is_tracxn_write_apis_enabled():
        logging.info(f"[DRY-RUN] ENABLE_TRACXN_WRITE_APIS=false — skipping WriteAPI_Domain_Funnel_async({domainProfileId}, {status} -> {dest_Funnel})")
        return 'DRY_RUN_SKIPPED'
    cf_central_fid = getattr(TRACXN_CLIENT, "CENTRAL_FUNNEL_ID", get_central_funnel_id()) if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None else get_central_funnel_id()
    effective_source_funnel = str(source_funnelID or "").strip()
    if not effective_source_funnel or effective_source_funnel == "-":
        effective_source_funnel = cf_central_fid

    if not domainProfileId or not effective_source_funnel or not dest_Funnel or not status:
        return 'FALSE'

    # Auto-detect IF -> PF movement: source is not Central Funnel and filter details are None
    if not is_pf_move and (filterGroupId is None and filterId is None and effective_source_funnel != cf_central_fid and dest_Funnel != cf_central_fid):
        is_pf_move = True

    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True

    try:
        tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
        if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
            # Bind single user token across all actions for this domain to preserve assignment identity
            tok = await TRACXN_CLIENT._acquire_token(tok)
            if status == 'MOVED_OUT':
                # Pre-move to Central Funnel is ONLY required for external/Backlog batches moving to an Industry Funnel.
                # It MUST NEVER run for IF -> PF movements (which move directly from IF to PF without touching CF).
                if not is_pf_move and effective_source_funnel != cf_central_fid and dest_Funnel != cf_central_fid:
                    pre_move_res = await TRACXN_CLIENT.ensure_domain_in_central_funnel_async(
                        active_sess, domainProfileId, current_funnel_id=effective_source_funnel,
                        filter_group_id=filterGroupId, filter_id=filterId, comments="Pre-move to Central Funnel", token=tok
                    )
                    if pre_move_res in ("YES", "ALREADY_MOVED"):
                        effective_source_funnel = cf_central_fid

                # Safely unsnoozes (if snoozed), force-assigns, and moves under the SAME user token
                move_res = await TRACXN_CLIENT.unsnooze_and_move_domain(
                    active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, dest_Funnel, comments, token=tok, is_snoozed=True
                )
                if move_res in ("YES", "ALREADY_MOVED"):
                    return 'TRUE'

                # If movement failed due to domain outside CF on a CF->IF move, attempt CF pre-placement recovery
                if not is_pf_move and move_res in ("UNASSIGNABLE", "NO") and effective_source_funnel == cf_central_fid and dest_Funnel != cf_central_fid:
                    logging.info(f"Move from CF to {dest_Funnel} failed for {domainProfileId} ({move_res}). Attempting CF pre-placement recovery...")
                    pre_cf_res = await TRACXN_CLIENT.ensure_domain_in_central_funnel_async(
                        active_sess, domainProfileId, current_funnel_id=None,
                        filter_group_id=filterGroupId, filter_id=filterId, comments="Recovery pre-move to Central Funnel", token=tok
                    )
                    if pre_cf_res in ("YES", "ALREADY_MOVED"):
                        retry_res = await TRACXN_CLIENT.unsnooze_and_move_domain(
                            active_sess, domainProfileId, cf_central_fid, filterGroupId, filterId, dest_Funnel, comments, token=tok, is_snoozed=True
                        )
                        if retry_res in ("YES", "ALREADY_MOVED"):
                            return 'TRUE'

                if move_res == "UNASSIGNABLE":
                    return 'SKIPPED_UNASSIGNABLE'
                return 'FALSE'
            else:
                if status == 'SNOOZED':
                    ret = await TRACXN_CLIENT.snooze_domain_safe(
                        active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, comments,
                        snooze_days=str(snooze_days or "30"), token=tok
                    )
                    if ret == 'YES':
                        return 'TRUE'
                    if ret == 'UNASSIGNABLE':
                        return 'SKIPPED_UNASSIGNABLE'
                    return 'FALSE'
                assign_res = await TRACXN_CLIENT.force_assign_domain(
                    active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, token=tok
                )
                if assign_res == "UNASSIGNABLE":
                    return 'SKIPPED_UNASSIGNABLE'
                ret = "NO"
                if status == 'ESCALATED':
                    ret = await TRACXN_CLIENT.escalate_domain(
                        active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, token=tok
                    )
                elif status == 'MARKED_FOR_LATER':
                    ret = await TRACXN_CLIENT.mark_domain_for_later(
                        active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, token=tok
                    )
                elif status == 'MARKED_IRRELEVANT':
                    ret = await TRACXN_CLIENT.mark_domain_irrelevant(
                        active_sess, domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, token=tok
                    )
                if ret == 'YES':
                    return 'TRUE'
                if ret == 'UNASSIGNABLE':
                    return 'SKIPPED_UNASSIGNABLE'
                return 'FALSE'
        else:
            await Domain_Funnel_Assign_async(domainProfileId, effective_source_funnel, filterGroupId, filterId, comments, tok, session=active_sess)
            await asyncio.sleep(0.5)
            if status in ('SNOOZED', 'MARKED_IRRELEVANT', 'MARKED_FOR_LATER', 'ESCALATED'):
                ret = await Change_Domain_Funnel_Status_async(domainProfileId, effective_source_funnel, filterGroupId, filterId, status, comments, tok, session=active_sess)
            elif status == 'MOVED_OUT':
                ret = await Change_Domain_Funnel_Moved_Out_async(domainProfileId, effective_source_funnel, filterGroupId, filterId, dest_Funnel, comments, tok, session=active_sess)
            else:
                ret = "NO"
            return 'TRUE' if ret == 'YES' else 'FALSE'
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


def Change_Domain_Funnel_Status(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None):
    ret = "NO"
    tok = _resolve_tracxn_sync_token(token)
    if status == 'SNOOZED':
        ret = Domain_Snoozed(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, tok)
    elif status == 'MARKED_IRRELEVANT':
        ret = Domain_MARKED_IRRELEVANT(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, tok)
    elif status == "ESCALATED":
        ret = asyncio.run(Domain_ESCALATED_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, tok))
    elif status == "MARKED_FOR_LATER":
        ret = asyncio.run(Domain_MARKED_FOR_LATER_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, tok))
    return ret


async def Change_Domain_Funnel_Status_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None, session: aiohttp.ClientSession = None):
    ret = "NO"
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            if status == 'SNOOZED':
                ret = await TRACXN_CLIENT.snooze_domain(active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok)
            elif status == 'MARKED_IRRELEVANT':
                ret = await TRACXN_CLIENT.mark_domain_irrelevant(active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok)
            elif status == "ESCALATED":
                ret = await TRACXN_CLIENT.escalate_domain(active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok)
            elif status == "MARKED_FOR_LATER":
                ret = await TRACXN_CLIENT.mark_domain_for_later(active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok)
            return ret
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    if status == 'SNOOZED':
        ret = await Domain_Snoozed_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token, session=session)
    elif status == 'MARKED_IRRELEVANT':
        ret = await Domain_MARKED_IRRELEVANT_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token, session=session)
    elif status == "ESCALATED":
        ret = await Domain_ESCALATED_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token, session=session)
    elif status == "MARKED_FOR_LATER":
        ret = await Domain_MARKED_FOR_LATER_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token, session=session)
    return ret


def Change_Domain_Funnel_Moved_Out(domainProfileId, currentfunnelID, filterGroupId, filterId, dest_Funnel, comments, token=None):
    tok = _resolve_tracxn_sync_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/move"
    headers = {"accessToken": tok, "Content-Type": 'application/json', "X-Request-Source": get_tracxn_request_source("Funnel Movement")}
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "movedTo": [dest_Funnel],
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    time.sleep(1)
    response = requests.put(url, headers=headers, json=data, timeout=30)
    if response.status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
        TRACXN_KEY_MANAGER.handle_http_error(tok, response.status_code)
    return "YES" if response.status_code == 200 else "NO"


async def Change_Domain_Funnel_Moved_Out_async(domainProfileId, currentfunnelID, filterGroupId, filterId, dest_Funnel, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.move_domain_funnel(
                active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, dest_Funnel, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/move"
    headers = {
        "accessToken": tok,
        "Content-Type": "application/json",
        "X-Request-Source": get_tracxn_request_source("Funnel Movement")
    }
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "movedTo": [dest_Funnel],
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=data) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


def Domain_Snoozed(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None):
    tok = _resolve_tracxn_sync_token(token)
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    url = "https://platform.tracxn.com/data/funnel-action/snooze"
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        },
        "snoozeMethod": {
            "type": "period",
            "value": "30"
        }
    }
    response = requests.put(url, headers=headers, json=data, timeout=30)
    if response.status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
        TRACXN_KEY_MANAGER.handle_http_error(tok, response.status_code)
    return "YES" if response.status_code == 200 else "NO"


async def Domain_Snoozed_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.snooze_domain(
                active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    url = "https://platform.tracxn.com/data/funnel-action/snooze"
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        },
        "snoozeMethod": {
            "type": "period",
            "value": "30"
        }
    }
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=data) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


async def Domain_ESCALATED_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.escalate_domain(
                active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/escalate"
    payload = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {"source": "Write API", "sourceData": {}}
    }
    if filterGroupId:
        payload["sourceDetails"]["sourceData"] = {
            "view": "Card",
            "tab": "Funnel Filter Group",
            "tabData": {"id": filterGroupId}
        }
        if filterId:
            payload["sourceDetails"]["sourceData"]["tabData"]["funnelFilterId"] = filterId

    headers = {"accessToken": tok, "Content-Type": "application/json"}
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=payload) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


async def Domain_MARKED_FOR_LATER_With_Tab_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.mark_domain_for_later(
                active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/mark-for-later"
    payload = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {"source": "Write API", "sourceData": {}}
    }
    if filterGroupId:
        payload["sourceDetails"]["sourceData"] = {
            "view": "Card",
            "tab": "Funnel Filter Group",
            "tabData": {"id": filterGroupId}
        }
        if filterId:
            payload["sourceDetails"]["sourceData"]["tabData"]["funnelFilterId"] = filterId

    headers = {"accessToken": tok, "Content-Type": "application/json"}
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=payload) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


def Domain_MARKED_IRRELEVANT(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None):
    tok = _resolve_tracxn_sync_token(token)
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    url = "https://platform.tracxn.com/data/funnel-action/mark-irrelevant"
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    response = requests.put(url, headers=headers, json=data, timeout=30)
    if response.status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
        TRACXN_KEY_MANAGER.handle_http_error(tok, response.status_code)
    return "YES" if response.status_code == 200 else "NO"


async def Domain_MARKED_IRRELEVANT_async(domainProfileId, currentfunnelID, filterGroupId, filterId, status, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.mark_domain_irrelevant(
                active_sess, domainProfileId, currentfunnelID, filterGroupId, filterId, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    url = "https://platform.tracxn.com/data/funnel-action/mark-irrelevant"
    data = {
        "funnelId": currentfunnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=data) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass


def Domain_Funnel_Assign(domainProfileId, funnelID, filterGroupId, filterId, comments, token=None):
    tok = _resolve_tracxn_sync_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/force-assign"
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    data = {
        "funnelId": funnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    time.sleep(1)
    response = requests.put(url, headers=headers, json=data, timeout=30)
    if response.status_code in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
        TRACXN_KEY_MANAGER.handle_http_error(tok, response.status_code)
    return "YES" if response.status_code == 200 else "NO"


async def Domain_Funnel_Assign_async(domainProfileId, funnelID, filterGroupId, filterId, comments, token=None, session: aiohttp.ClientSession = None):
    if 'TRACXN_CLIENT' in globals() and TRACXN_CLIENT is not None:
        close_sess = False
        active_sess = session
        if active_sess is None:
            active_sess = aiohttp.ClientSession()
            close_sess = True
        try:
            tok = str(token).strip() if (token and str(token).strip() and token != Tracxn_API_Token) else None
            return await TRACXN_CLIENT.force_assign_domain(
                active_sess, domainProfileId, funnelID, filterGroupId, filterId, comments, token=tok
            )
        finally:
            if close_sess:
                try:
                    await active_sess.close()
                except Exception:
                    pass

    tok = await _resolve_tracxn_async_token(token)
    url = "https://platform.tracxn.com/data/funnel-action/force-assign"
    headers = {"accessToken": tok, "Content-Type": "application/json"}
    data = {
        "funnelId": funnelID,
        "domainProfileId": domainProfileId,
        "comment": comments,
        "sourceDetails": {
            "source": "Write API",
            "sourceData": {
                "view": "Card",
                "tab": "Funnel Filter Group",
                "tabData": {
                    "id": filterGroupId,
                    "funnelFilterId": filterId
                }
            }
        }
    }
    await asyncio.sleep(1)
    close_sess = False
    active_sess = session
    if active_sess is None:
        active_sess = aiohttp.ClientSession()
        close_sess = True
    try:
        async with active_sess.put(url, headers=headers, json=data) as response:
            if response.status in (401, 403, 429) and 'TRACXN_KEY_MANAGER' in globals():
                TRACXN_KEY_MANAGER.handle_http_error(tok, response.status)
            return "YES" if response.status == 200 else "NO"
    finally:
        if close_sess:
            try:
                await active_sess.close()
            except Exception:
                pass

