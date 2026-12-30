"""Backend API FastAPI pour la Console Anti-Fraude & Supervision NoSQL."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from webapp.services import BENCH_RESULTS_DIR, PolyglotService

WEBAPP_DIR = Path(__file__).resolve().parent
STATIC_DIR = WEBAPP_DIR / "static"
service = PolyglotService()


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncGenerator[None, None]:
    try:
        service.initialize()
        service.warm_caches()
        yield
    finally:
        service.close()


app = FastAPI(
    title="SentinelNoSQL — Console Anti-Fraude & Supervision",
    version="1.0.0",
    lifespan=lifespan,
)


class AlertActionPayload(BaseModel):
    status: Literal["OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"]
    analyst: str = Field(default="analyst-inpt", min_length=2, max_length=64)
    comment: str = Field(default="", max_length=300)
    blacklist_account: bool = False
    blacklist_device: bool = False


class SimulatePayload(BaseModel):
    scenario: Literal["LEGIT", "CARDING", "IMPOSSIBLE_TRAVEL", "CIRCULAR_RING", "CORRUPT_DLQ"] = "LEGIT"
    account_id: str | None = Field(default=None, min_length=3, max_length=64)
    amount: float = Field(default=120.0, gt=0.0)
    channel: Literal["CARD", "TRANSFER", "MOBILE", "ATM"] = "CARD"
    city: str = Field(default="Paris", min_length=1, max_length=80)
    country: str = Field(default="FR", min_length=2, max_length=2)
    auto_process: bool = False


@app.get("/")
def serve_index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/health")
def api_health() -> dict[str, Any]:
    return {"status": "ok"}


@app.get("/api/dashboard")
def api_dashboard() -> dict[str, Any]:
    return service.get_dashboard()


@app.get("/api/supervision")
def api_supervision() -> dict[str, Any]:
    return service.get_supervision()


@app.get("/api/alerts")
def api_list_alerts(
    status: Literal[
        "ALL", "OPEN", "INVESTIGATING", "CONFIRMED_FRAUD", "FALSE_POSITIVE"
    ] | None = Query(default=None),
    rule: str | None = Query(default=None),
    min_score: float | None = Query(default=None, ge=0, le=100),
    search: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=100),
) -> dict[str, Any]:
    return service.list_alerts(
        status=status,
        rule=rule,
        min_score=min_score,
        search=search,
        page=page,
        page_size=page_size,
    )


@app.get("/api/alerts/{alert_id}")
def api_alert_detail(alert_id: str) -> dict[str, Any]:
    result = service.get_alert_detail(alert_id)
    if result.get("not_found"):
        raise HTTPException(status_code=404, detail=result["error"])
    if not result.get("ok"):
        raise HTTPException(status_code=503, detail=result.get("error", "MongoDB indisponible"))
    return result


@app.post("/api/alerts/{alert_id}/action")
def api_alert_action(alert_id: str, payload: AlertActionPayload) -> dict[str, Any]:
    result = service.apply_alert_action(
        alert_id=alert_id,
        new_status=payload.status,
        analyst=payload.analyst,
        comment=payload.comment,
        blacklist_account=payload.blacklist_account,
        blacklist_device=payload.blacklist_device,
    )
    if result.get("not_found"):
        raise HTTPException(status_code=404, detail=result["error"])
    if not result.get("ok"):
        raise HTTPException(status_code=503, detail=result.get("error", "Action indisponible"))
    return result


@app.get("/api/audit-logs")
def api_audit_logs(limit: int = Query(default=40, ge=1, le=200)) -> dict[str, Any]:
    return service.list_audit_logs(limit=limit)


@app.get("/api/graph/samples")
def api_graph_samples() -> dict[str, Any]:
    return service.get_graph_samples()


@app.get("/api/graph/{account_id}")
def api_graph_explore(account_id: str, depth: int = Query(default=2, ge=1, le=3)) -> dict[str, Any]:
    return service.explore_account_graph(account_id=account_id, depth=depth)


@app.post("/api/simulate", status_code=201)
def api_simulate(payload: SimulatePayload) -> dict[str, Any]:
    pub = service.simulate_scenario(
        scenario=payload.scenario,
        account_id=payload.account_id,
        amount=payload.amount,
        channel=payload.channel,
        city=payload.city,
        country=payload.country,
    )
    if not pub.get("ok"):
        raise HTTPException(status_code=503, detail=pub.get("error", "Publication impossible"))
    if pub.get("ok") and payload.auto_process:
        proc = service.drain_pipeline_once(idle_stop=1.8)
        pub["pipeline"] = proc
    return pub


@app.post("/api/pipeline/process")
def api_pipeline_process() -> dict[str, Any]:
    result = service.drain_pipeline_once(idle_stop=2.0)
    if not result.get("ok"):
        raise HTTPException(status_code=503, detail=result.get("error", "Pipeline indisponible"))
    return result


@app.get("/api/dlq")
def api_dlq(limit: int = Query(default=15, ge=1, le=50)) -> dict[str, Any]:
    return service.get_recent_dlq(limit=limit)


@app.get("/api/benchmarks")
def api_benchmarks() -> dict[str, Any]:
    return service.get_benchmarks()


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
plots_dir = BENCH_RESULTS_DIR / "plots"
if plots_dir.exists():
    app.mount("/plots", StaticFiles(directory=str(plots_dir)), name="plots")
