"""Strict `.env`-only configuration resolver for LLM models, endpoints, Tracxn APIs, and funnel IDs.

Zero model names, endpoints, emails, or 24-hex funnel IDs are hardcoded in this codebase.
Every value is read dynamically from environment / `.env`, failing closed with clear logs
when a required setting is absent.
"""

from __future__ import annotations

import logging
import os
from typing import Any, Dict, List

from fwd_engine.core.sheet_registry import ensure_env_loaded

logger = logging.getLogger("fwd_engine.llm_config")


def _env_first(*keys: str) -> str:
    ensure_env_loaded()
    for k in keys:
        val = os.getenv(k)
        if val is not None and val.strip():
            return val.strip().strip('"').strip("'")
    return ""


def get_nvidia_endpoint() -> str:
    return _env_first("NVIDIA_ENDPOINT")


def get_nvidia_models_url() -> str:
    ep = get_nvidia_endpoint()
    if not ep:
        return ""
    if ep.endswith("/chat/completions"):
        return ep[: -len("/chat/completions")] + "/models"
    return ep.rstrip("/") + "/models"


def get_nvidia_sd_ld_model() -> str:
    return _env_first("NVIDIA_SD_LD_MODEL", "NVIDIA_BASE_MODEL")


def get_nvidia_if_model() -> str:
    return _env_first("NVIDIA_IF_MODEL")


def get_nvidia_feed_model() -> str:
    return _env_first("NVIDIA_FEED_GENERATION_MODEL", "NVIDIA_FEED_MODEL", "NVIDIA_Feed_MODEL")


def get_nvidia_cdp_model() -> str:
    return _env_first("NVIDIA_CDP_MODEL", "NVIDIA_IF_MODEL", "NVIDIA_SD_LD_MODEL", "NVIDIA_BASE_MODEL")


def get_gemini_default_model() -> str:
    return _env_first("GEMINI_DEFAULT_MODEL", "GEMINI_FEED_CHECK_MODEL", "FEED_CHECK_GENERAL_MODEL")


def get_feed_check_specific_model() -> str:
    return _env_first("FEED_CHECK_SPECIFIC_MODEL", "GEMINI_DEFAULT_MODEL")


def get_feed_check_general_model() -> str:
    return _env_first("FEED_CHECK_GENERAL_MODEL", "GEMINI_FEED_CHECK_MODEL", "GEMINI_DEFAULT_MODEL")


def get_tracxn_base_url() -> str:
    return _env_first("TRACXN_BASE_URL").rstrip("/")


def get_tracxn_url(path: str) -> str:
    base = get_tracxn_base_url()
    if not base:
        return ""
    p = "/" + str(path or "").lstrip("/")
    return f"{base}{p}"


def get_tracxn_request_source(purpose: str) -> str:
    email = _env_first("TRACXN_REQUEST_SOURCE_EMAIL")
    app_name = _env_first("TRACXN_APP_NAME") or "FWD Engine"
    return f"{email} | Python | {purpose} | {app_name}"


def get_central_funnel_id() -> str:
    return _env_first("CENTRAL_FUNNEL_ID")


def get_backlog_funnel_id() -> str:
    return _env_first("BACKLOG_FUNNEL_ID")


def get_fleet_domain() -> str:
    return _env_first("FLEET_DOMAIN")


def build_redacted_config_status() -> Dict[str, Any]:
    """Returns non-secret runtime config status for secure operational/testing APIs."""
    ensure_env_loaded()
    models = {
        "nvidia_sd_ld": get_nvidia_sd_ld_model(),
        "nvidia_if": get_nvidia_if_model(),
        "nvidia_feed": get_nvidia_feed_model(),
        "nvidia_cdp": get_nvidia_cdp_model(),
        "gemini_default": get_gemini_default_model(),
        "feed_check_general": get_feed_check_general_model(),
        "feed_check_specific": get_feed_check_specific_model(),
    }
    required_checks = {
        "NVIDIA_ENDPOINT": bool(get_nvidia_endpoint()),
        "NVIDIA_SD_LD_MODEL": bool(models["nvidia_sd_ld"]),
        "NVIDIA_IF_MODEL": bool(models["nvidia_if"]),
        "NVIDIA_FEED_GENERATION_MODEL": bool(models["nvidia_feed"]),
        "NVIDIA_CDP_MODEL": bool(models["nvidia_cdp"]),
        "FEED_CHECK_GENERAL_MODEL": bool(models["feed_check_general"]),
        "FEED_CHECK_SPECIFIC_MODEL": bool(models["feed_check_specific"]),
        "GEMINI_DEFAULT_MODEL": bool(models["gemini_default"]),
        "CONFIG_SHEET_ID": bool(_env_first("CONFIG_SHEET_ID")),
        "CENTRAL_FUNNEL_ID": bool(get_central_funnel_id()),
        "TRACXN_BASE_URL": bool(get_tracxn_base_url()),
        "TRACXN_REQUEST_SOURCE_EMAIL": bool(_env_first("TRACXN_REQUEST_SOURCE_EMAIL")),
    }
    missing: List[str] = [k for k, ok in required_checks.items() if not ok]
    return {
        "models": models,
        "nvidia_endpoint_configured": required_checks["NVIDIA_ENDPOINT"],
        "tracxn_base_configured": required_checks["TRACXN_BASE_URL"],
        "central_funnel_configured": required_checks["CENTRAL_FUNNEL_ID"],
        "backlog_funnel_configured": bool(get_backlog_funnel_id()),
        "enable_tracxn_write_apis": os.getenv("ENABLE_TRACXN_WRITE_APIS", "false").strip().lower() == "true",
        "credentials_present": {
            "service_auth_token": bool(_env_first("SERVICE_AUTH_TOKEN")),
            "google_service_account": bool(_env_first("GOOGLE_SERVICE_ACCOUNT_JSON")),
            "google_backup_service_account": bool(_env_first("GOOGLE_BACKUP_SERVICE_ACCOUNT_JSON")),
            "gemini_api_key": bool(_env_first("GEMINI_API_KEY", "GEMINI_TOKEN")),
            "serper_api_key": bool(_env_first("SERPER_API_KEY")),
            "companyenrich_api_key": bool(_env_first("COMPANYENRICH_API_KEY")),
            "railway_api_url": bool(_env_first("RAILWAY_API_URL")),
        },
        "missing_required_env_keys": missing,
        "healthy": len(missing) == 0,
    }
