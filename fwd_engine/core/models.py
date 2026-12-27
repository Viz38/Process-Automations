"""Shared Pydantic request/response models for FWD Engine supervisors (Sheet1..4)."""

from __future__ import annotations

from typing import Any, Dict, Optional

from pydantic import BaseModel


class RunRequest(BaseModel):
    model_config = {"extra": "ignore"}
    start_row: int = 3
    mode: str = "full"
    sheet_id: Optional[str] = None
    force: bool = False


class ProgressState(BaseModel):
    current: int = 0
    total: int = 0
    success: int = 0
    fail: int = 0


class APIResponse(BaseModel):
    status: str
    message: Optional[str] = None
    data: Optional[Dict[str, Any]] = None


class FleetSummarizeRequest(BaseModel):
    items: list[Dict[str, Any]]
