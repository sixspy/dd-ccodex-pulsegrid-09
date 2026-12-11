"""遥测册、隔离廊、链路窗。"""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request

from pulsegrid.http.deps import get_principal
from pulsegrid.security.hmac_session import Principal

router = APIRouter()


@router.get("/telemetry")
def telemetry(
    request: Request,
    bay: str = "",
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_telemetry(limit=limit, bay=bay.strip())}


@router.get("/quarantine")
def quarantine(
    request: Request,
    limit: int = Query(default=200, ge=1, le=500),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    return {"rows": request.app.state.store.list_quarantine(limit=limit)}


@router.get("/link-board")
def link_board(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    del principal
    return {"rows": request.app.state.store.list_link_board()}


@router.get("/wrap-readings")
def wrap_readings(request: Request, principal: Principal = Depends(get_principal)) -> dict:
    """pulsegrid-09 三处读数同源核对：序号窗口面 / 遥测册 / 前进灯与回绕事件。"""
    del principal
    return {"rows": request.app.state.pipeline.wrap_readings()}


@router.get("/wrap-events")
def wrap_events(
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    common_addr: int = Query(default=0, ge=0, le=65535),
    principal: Principal = Depends(get_principal),
) -> dict:
    del principal
    ca = common_addr or None
    return {"rows": request.app.state.store.list_wrap_events(limit=limit, common_addr=ca)}
