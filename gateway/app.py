"""灰度网关 FastAPI 应用。

职责：
- 对外暴露统一的 /track 查询入口，按灰度状态决定走新版还是旧版；
- 新版报错/超时时回落旧版答复，并把该笔记为一次失败；
- 向值班员页面提供试跑开关、故障注入代理、状态与逐笔答复版本查询。
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager
from typing import Any, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .state import state

V1_BASE = os.getenv("V1_BASE", "http://v1:8000")
V2_BASE = os.getenv("V2_BASE", "http://v2:8000")
V2_TIMEOUT = float(os.getenv("GATEWAY_V2_TIMEOUT", "2.0"))
# 控制面/旧版调用使用较宽松超时；V2_TIMEOUT 只约束试跑中的新版调用
CONTROL_TIMEOUT = 10.0

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "web")


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 用于试跑分流调用新版：严格超时，超时即回落
    app.state.v2_client = httpx.AsyncClient(timeout=V2_TIMEOUT)
    # 用于旧版回落与故障注入控制面
    app.state.default_client = httpx.AsyncClient(timeout=CONTROL_TIMEOUT)
    yield
    await app.state.v2_client.aclose()
    await app.state.default_client.aclose()


app = FastAPI(title="parcel-gray-gateway", version="1.0.0", lifespan=lifespan)


class SimConfig(BaseModel):
    mode: str = Field(default="normal", pattern="^(normal|error|slow|flaky)$")
    delay: float = Field(default=0.0, ge=0.0, le=60.0)
    error_rate: float = Field(default=1.0, ge=0.0, le=1.0)


class V1SimConfig(BaseModel):
    mode: str = Field(default="normal", pattern="^(normal|error|slow)$")
    delay: float = Field(default=0.0, ge=0.0, le=60.0)


async def _call_service(client: httpx.AsyncClient, base: str, tracking_no: str) -> dict:
    resp = await client.get(f"{base}/track", params={"tracking_no": tracking_no})
    resp.raise_for_status()
    return resp.json()


@app.get("/health")
async def health() -> dict:
    return {"status": "ok", "service": "gateway", "v2_timeout_s": V2_TIMEOUT}


@app.get("/track")
async def track(tracking_no: str = Query(..., description="包裹单号")) -> dict[str, Any]:
    """统一查件入口。答复中带 answered_by 标明实际答复版本。

    关键时序：新版一有结果就立刻 ``record_v2_result`` 记账（成功/失败），
    切流判定不必等旧版回落结束；逐笔记录只在整笔查件真正结束时写入。
    """
    started = time.perf_counter()
    round_id, target, trial_dispatch = await state.reserve()

    if target == "v1":
        try:
            payload = await _call_service(app.state.default_client, V1_BASE, tracking_no)
        except httpx.HTTPError as exc:
            # 旧版本身不可用属于基础设施故障，直接 502
            elapsed = int((time.perf_counter() - started) * 1000)
            await state.record_completion(
                round_id, tracking_no, "v1", None, False, 502, elapsed,
                f"v1_error:{type(exc).__name__}",
            )
            raise HTTPException(status_code=502, detail=f"v1 service error: {exc}") from exc
        elapsed = int((time.perf_counter() - started) * 1000)
        await state.record_completion(
            round_id, tracking_no, "v1", "v1", False, 200, elapsed, "direct_v1"
        )
        return {
            "tracking_no": tracking_no,
            "round_id": round_id,
            "target": "v1",
            "answered_by": "v1",
            "fallback": False,
            "elapsed_ms": elapsed,
            "data": payload,
        }

    # target == "v2"：试跑分流或全量切换后的查询
    v2_client: httpx.AsyncClient = app.state.v2_client
    fallback = False
    detail = "v2_ok"
    http_status = 200
    v2_ok = True
    try:
        payload = await _call_service(v2_client, V2_BASE, tracking_no)
        answered_by: Optional[str] = "v2"
    except httpx.TimeoutException:
        v2_ok = False
        fallback = True
        detail = f"v2_timeout(>{V2_TIMEOUT}s)->fallback_v1"
        payload = None
        answered_by = "v1"
    except httpx.HTTPStatusError as exc:
        v2_ok = False
        fallback = True
        detail = f"v2_http_{exc.response.status_code}->fallback_v1"
        payload = None
        answered_by = "v1"
    except httpx.HTTPError as exc:
        v2_ok = False
        fallback = True
        detail = f"v2_error:{type(exc).__name__}->fallback_v1"
        payload = None
        answered_by = "v1"

    # 新版结果一到就记账：不等旧版回落；这是切流判定的唯一输入
    if trial_dispatch:
        await state.record_v2_result(round_id, tracking_no, v2_ok, detail)

    if fallback:
        try:
            payload = await _call_service(app.state.default_client, V1_BASE, tracking_no)
        except httpx.HTTPError as exc:
            # 新版失败 + 旧版也失败：照常完成本笔，记 HTTP 502
            elapsed = int((time.perf_counter() - started) * 1000)
            detail = f"{detail}; fallback_v1_failed:{type(exc).__name__}"
            await state.record_completion(
                round_id, tracking_no, "v2", None, True, 502, elapsed, detail,
                fallback_started=trial_dispatch,
            )
            raise HTTPException(
                status_code=502, detail=f"v2 and fallback v1 both failed: {exc}"
            ) from exc
        http_status = 200  # 客户端仍拿到成功答复，只是来自旧版

    elapsed = int((time.perf_counter() - started) * 1000)
    await state.record_completion(
        round_id, tracking_no, "v2", answered_by, fallback, http_status, elapsed, detail,
        fallback_started=trial_dispatch and fallback,
    )
    return {
        "tracking_no": tracking_no,
        "round_id": round_id,
        "target": "v2",
        "answered_by": answered_by,
        "fallback": fallback,
        "elapsed_ms": elapsed,
        "data": payload,
    }


# ---------------- 灰度控制 ----------------
@app.get("/api/status")
async def get_status() -> dict:
    snap = state.snapshot()
    snap["v2_timeout_s"] = V2_TIMEOUT
    return snap


@app.post("/api/trial/start")
async def start_trial() -> dict:
    r = await state.start_trial()
    return {"ok": True, "round_id": r.round_id, "mode": r.mode.value}


@app.post("/api/trial/stop")
async def stop_trial() -> dict:
    r, changed = await state.stop_trial()
    if r is None:
        raise HTTPException(status_code=409, detail="没有进行中的试跑")
    return {
        "ok": True,
        "round_id": r.round_id,
        "mode": r.mode.value,
        "reason": r.end_reason,
        "changed": changed,  # 已停止时重复调用为幂等 no-op
    }


@app.get("/api/simulate")
async def get_simulate() -> dict:
    resp = await app.state.default_client.get(f"{V2_BASE}/control/simulate")
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate")
async def set_simulate(cfg: SimConfig) -> dict:
    resp = await app.state.default_client.post(
        f"{V2_BASE}/control/simulate", json=cfg.model_dump()
    )
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate/reset")
async def reset_simulate() -> dict:
    resp = await app.state.default_client.post(f"{V2_BASE}/control/reset")
    resp.raise_for_status()
    return resp.json()


# ---------------- 旧版故障注入（演示双端失败 502） ----------------
@app.get("/api/simulate/v1")
async def get_v1_simulate() -> dict:
    resp = await app.state.default_client.get(f"{V1_BASE}/control/simulate")
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate/v1")
async def set_v1_simulate(cfg: V1SimConfig) -> dict:
    resp = await app.state.default_client.post(
        f"{V1_BASE}/control/simulate", json=cfg.model_dump()
    )
    resp.raise_for_status()
    return resp.json()


@app.post("/api/simulate/v1/reset")
async def reset_v1_simulate() -> dict:
    resp = await app.state.default_client.post(f"{V1_BASE}/control/reset")
    resp.raise_for_status()
    return resp.json()


# ---------------- 值班员页面 ----------------
@app.get("/")
async def index() -> FileResponse:
    return FileResponse(os.path.join(WEB_DIR, "index.html"))


app.mount("/static", StaticFiles(directory=WEB_DIR), name="static")
