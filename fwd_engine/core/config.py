"""Shared Settings factory for FWD Engine sheets (Sheet1..4).

Replaces 4 duplicated 68-line `Sheet*/config.py` dataclasses while preserving exact
per-sheet defaults (service names, ports, host worker env vars, and review tags).
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from dotenv import load_dotenv

from fwd_engine.core.key_manager import get_combined_nim_keys_from_env
from fwd_engine.core.llm_config import (
    get_nvidia_endpoint,
    get_nvidia_feed_model,
    get_nvidia_if_model,
    get_nvidia_sd_ld_model,
)
from fwd_engine.core.sheet_registry import get_main_sheet_id, get_sheet_id, get_sheet_str

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# (service_name, full_name, default_port, default_host_workers_env)
_SHEET_DEFAULTS: Dict[int, Tuple[str, str, int, str]] = {
    1: (
        "CF-1",
        "Discovery AI - CF >> IF Automation (NVDEIA) - Nandan Domains DB - CF-1-Python Automation",
        8769,
        "MAX_WORKERS_5080",
    ),
    2: (
        "CF-2",
        "Discovery AI - CF >> IF Automation (NVDEIA) - Nandan Domains DB - CF-2-Python Automation",
        8770,
        "MAX_WORKERS_5080",
    ),
    3: (
        "CF-3",
        "Discovery AI - CF >> IF Automation (NVDEIA) - Nandan Domains DB - CF-3-Python Automation",
        8771,
        "MAX_WORKERS_5321",
    ),
    4: (
        "Filter-V2",
        "Discovery AI - CF >> IF Automation (NVDEIA) - Nandan Filter-V2-Python Automation",
        8772,
        "MAX_WORKERS_5321",
    ),
}


@dataclass
class SheetSettings:
    SERVICE_NAME: str
    FULL_NAME: str
    SERVICE_AUTH_TOKEN: str
    DISCOVERY_PORT: int

    # Google Sheets Configuration
    CF_SHEET_ID: str
    CF_EXTRACTING_SHEET_NAME: str
    IF_EXTRACTING_SHEET_NAME: str
    Config_Sheet_ID: str

    # Credentials File
    CREDENTIALS_FILE: str
    GOOGLE_SERVICE_ACCOUNT_JSON: str
    GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON: str

    # Tokens & API Configurations
    GEMINI_TOKEN: str
    Tracxn_API_Token: str

    MAX_WORKERS: int
    BATCH_SIZE: int

    # Nvidia NIM Configuration
    Nvidia_Base_Model: str
    Nvidia_IF_Model: str
    Nvidia_Feed_Model: str
    Nvidia_Endpoint: str
    NIM_API_KEYS: List[str] = field(default_factory=get_combined_nim_keys_from_env)

    # Review tags
    To_Review_TAG_NAME: str = "bu_llm_domainformanualreview"
    Wrong_Validated_IF_Tag_Name: str = "bu_llm_domainwrong_if_validation"
    Wrong_Validated_Feed_Tag_Name: str = "bu_llm_domainwrong_feed_validation"
    Discovery_Processing_TAG_NAME: str = "bu_llm_discovery_processing"
    COMMENT: str = "This is a Write API Movement by Gemini"
    Wrong_Validation_COMMENT: str = "This is a Write API Movement by Gemini(Marked for Manager review)"


def create_sheet_settings(sheet_num: int, base_dir: Optional[str] = None) -> SheetSettings:
    """Builds a `SheetSettings` instance for `sheet_num` (1..4), loading root then sheet `.env`."""
    s_num = int(sheet_num)
    if s_num not in _SHEET_DEFAULTS:
        raise ValueError(f"Unsupported FWD sheet_num: {s_num} (expected 1..4)")

    load_dotenv(os.path.join(ROOT_DIR, ".env"))
    if base_dir:
        load_dotenv(os.path.join(base_dir, ".env"))

    svc_name, full_name, default_port, default_host_env = _SHEET_DEFAULTS[s_num]
    if s_num == 1:
        fleet_host_id = os.getenv("FLEET_HOST_ID", "").strip()
        host_env_key = f"MAX_WORKERS_{fleet_host_id}" if fleet_host_id else default_host_env
    else:
        host_env_key = default_host_env

    max_workers_raw = os.getenv(
        f"MAX_WORKERS_SHEET{s_num}",
        os.getenv(host_env_key, os.getenv("MAX_WORKERS", "13")),
    )

    return SheetSettings(
        SERVICE_NAME=svc_name,
        FULL_NAME=full_name,
        SERVICE_AUTH_TOKEN=os.getenv("SERVICE_AUTH_TOKEN", ""),
        DISCOVERY_PORT=int(os.getenv(f"SHEET{s_num}_PORT", os.getenv("DISCOVERY_PORT", str(default_port)))),
        CF_SHEET_ID=get_main_sheet_id(s_num),
        CF_EXTRACTING_SHEET_NAME=get_sheet_str("CF_EXTRACTING_SHEET_NAME"),
        IF_EXTRACTING_SHEET_NAME=get_sheet_str("IF_EXTRACTING_SHEET_NAME"),
        Config_Sheet_ID=get_sheet_id("CONFIG_SHEET_ID"),
        CREDENTIALS_FILE=os.getenv("CREDENTIALS_FILE", ""),
        GOOGLE_SERVICE_ACCOUNT_JSON=os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON", ""),
        GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON=os.getenv("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON", ""),
        GEMINI_TOKEN=os.getenv("GEMINI_API_KEY") or os.getenv("GEMINI_TOKEN", ""),
        Tracxn_API_Token=os.getenv("TRACXN_API_TOKEN", ""),
        MAX_WORKERS=int(max_workers_raw),
        BATCH_SIZE=int(os.getenv("BATCH_SIZE", "100")),
        Nvidia_Base_Model=get_nvidia_sd_ld_model(),
        Nvidia_IF_Model=get_nvidia_if_model(),
        Nvidia_Feed_Model=get_nvidia_feed_model(),
        Nvidia_Endpoint=get_nvidia_endpoint(),
        NIM_API_KEYS=get_combined_nim_keys_from_env(),
    )
