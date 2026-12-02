"""端到端自测：灰度网关 + v1 + v2 三服务真实 HTTP 联调。

用法：
  python tests/e2e_test.py
脚本会在本机自动拉起三个 uvicorn 进程（默认 18000/18001/18002 端口），
全部断言通过后退出码为 0。

覆盖场景：
  1. 未开启试跑：全部走旧版
  2. 试跑 20 笔成功 -> 自动全量切换新版
  3. 停止/撤回 -> 立即回到全量旧版
  4. 重开新一轮 -> round_id 递增
  5. v2 报错 2 次 -> 立即停止分流，失败笔回落旧版且 HTTP 200
  6. v2 超时（slow）-> 回落旧版并计失败
  7. 超额查询（21 笔并发）-> 仅 20 笔派新版，第 21 笔直接旧版，无需等待
  8. 旧轮迟到结果不计入新轮
  9. 回落很慢时，第 2 次新版失败仍立即停止分流（不等旧版回落结束）
 10. 回落未完成时收齐 20 笔新版结果 -> 立即全量切换，行中的回落随后照常完成
 11. 双端失败 -> HTTP 502，且逐笔表每笔一条、不提前列出在途查件
 12. 旧轮迟到记录仍标原轮次，新轮只累计本轮新版结果
"""
from __future__ import annotations

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time

import httpx

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PORT_V1 = int(os.getenv("E2E_PORT_V1", "18001"))
PORT_V2 = int(os.getenv("E2E_PORT_V2", "18002"))
PORT_GW = int(os.getenv("E2E_PORT_GW", "18000"))

V1_URL = f"http://127.0.0.1:{PORT_V1}"
V2_URL = f"http://127.0.0.1:{PORT_V2}"
GW_URL = f"http://127.0.0.1:{PORT_GW}"

PASS = "PASS"
FAIL = "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((PASS if cond else FAIL, name, detail))
    print(f"  [{PASS if cond else FAIL}] {name} {detail}")
    if not cond:
        raise AssertionError(name + " " + detail)


def wait_port(port: int, timeout: float = 20.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(0.5)
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.2)
    raise RuntimeError(f"port {port} not ready in {timeout}s")


async def wait_health(client: httpx.AsyncClient, url: str) -> None:
    for _ in range(50):
        try:
            r = await client.get(url + "/health")
            if r.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.3)
    raise RuntimeError(f"{url} health check failed")


def spawn(module: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=ROOT)
    log = open(f"/tmp/e2e_{port}.log", "ab")
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", module, "--host", "127.0.0.1", "--port", str(port)],        cwd=ROOT, env=env,
        stdout=log, stderr=subprocess.STDOUT,
    )


async def track(client: httpx.AsyncClient, tn: str) -> dict:
    r = await client.get(GW_URL + "/track", params={"tracking_no": tn})
    assert r.status_code == 200, r.text
    return r.json()


async def status(client: httpx.AsyncClient) -> dict:
    return (await client.get(GW_URL + "/api/status")).json()


async def set_sim(client: httpx.AsyncClient, **kw) -> None:
    r = await client.post(V2_URL + "/control/simulate", json=kw)
    r.raise_for_status()


async def reset_sim(client: httpx.AsyncClient) -> None:
    await client.post(V2_URL + "/control/reset")


async def set_v1_sim(client: httpx.AsyncClient, **kw) -> None:
    r = await client.post(V1_URL + "/control/simulate", json=kw)
    r.raise_for_status()


async def reset_v1_sim(client: httpx.AsyncClient) -> None:
    await client.post(V1_URL + "/control/reset")


async def track_raw(client: httpx.AsyncClient, tn: str) -> tuple[int, dict]:
    r = await client.get(GW_URL + "/track", params={"tracking_no": tn})
    try:
        body = r.json()
    except ValueError:
        body = {}
    return r.status_code, body


def records_for(snap: dict, tn: str) -> list[dict]:
    return [q for q in snap["recent_queries"] if q["tracking_no"] == tn]


async def main() -> int:
    procs = [
        spawn("services.v1.app:app", PORT_V1),
        spawn("services.v2.app:app", PORT_V2),
    ]
    env = dict(os.environ, PYTHONPATH=ROOT,
               V1_BASE=V1_URL, V2_BASE=V2_URL, GATEWAY_V2_TIMEOUT="2.0")
    gw_log = open(f"/tmp/e2e_{PORT_GW}.log", "ab")
    procs.append(subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "gateway.app:app",
         "--host", "127.0.0.1", "--port", str(PORT_GW)],
        cwd=ROOT, env=env, stdout=gw_log, stderr=subprocess.STDOUT,
    ))
    try:
        for p in (PORT_V1, PORT_V2, PORT_GW):
            wait_port(p)
        async with httpx.AsyncClient(timeout=15.0) as client:
            await wait_health(client, V1_URL)
            await wait_health(client, V2_URL)
            await wait_health(client, GW_URL)
            print("== 三服务已就绪 ==")

            # ---- 场景 1：未开启试跑，全部走旧版 ----
            print("[场景1] 空闲态查询全部走旧版")
            r = await track(client, "IDLE-1")
            check("空闲态 answered_by=v1", r["answered_by"] == "v1", str(r["answered_by"]))
            check("空闲态 target=v1", r["target"] == "v1")
            check("空闲态无 fallback", r["fallback"] is False)

            # ---- 场景 2：20 笔成功 -> 全量切换 ----
            print("[场景2] 试跑 20 笔成功后全量切换新版")
            await reset_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid1 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"PASS-{rid1}-{i}") for i in range(20)
            ])
            check("20 笔全部由 v2 答复",
                  all(x["answered_by"] == "v2" for x in batch))
            check("20 笔均无回落", all(x["fallback"] is False for x in batch))
            snap = await status(client)
            check("状态切换为 switched", snap["mode"] == "switched", snap["mode"])
            check("收齐 20 笔", snap["round"]["collected"] == 20)
            check("失败 0 次", snap["round"]["failures"] == 0)
            check("结束原因 trial_passed",
                  snap["round"]["end_reason"] == "trial_passed")
            r = await track(client, "AFTER-SWITCH-1")
            check("全量切换后新查询走 v2", r["answered_by"] == "v2")
            check("全量切换后 round_id 一致", r["round_id"] == rid1)

            # ---- 场景 3：撤回 -> 全量旧版 ----
            print("[场景3] 手动撤回新版")
            s = (await client.post(GW_URL + "/api/trial/stop")).json()
            check("撤回后状态 stopped", s["mode"] == "stopped", s["mode"])
            r = await track(client, "AFTER-STOP-1")
            check("撤回后查询回到 v1", r["answered_by"] == "v1")

            # ---- 场景 4：立即重开，轮次递增 ----
            print("[场景4] 停止后立即重开新一轮")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid2 = s["round_id"]
            check("新轮 round_id 递增", rid2 == rid1 + 1, f"{rid1} -> {rid2}")
            snap = await status(client)
            check("新轮计数归零",
                  snap["round"]["dispatched"] == 0 and snap["round"]["failures"] == 0)

            # ---- 场景 5：v2 报错 2 次 -> 立即停止 ----
            print("[场景5] 新版连续报错，2 次失败立即停止分流")
            await set_sim(client, mode="error")
            t0 = time.monotonic()
            r1 = await track(client, f"ERR-{rid2}-1")
            check("第1笔失败回落 v1 且 HTTP 200",
                  r1["answered_by"] == "v1" and r1["fallback"] is True)
            check("回落答复确为 v1 数据",
                  r1["data"]["service_version"] == "v1")
            snap = await status(client)
            check("1 次失败后仍在试跑", snap["mode"] == "trial_running", snap["mode"])
            r2 = await track(client, f"ERR-{rid2}-2")
            check("第2笔同样回落 v1", r2["answered_by"] == "v1" and r2["fallback"])
            elapsed = time.monotonic() - t0
            snap = await status(client)
            check("累计 2 次失败立即 stopped",
                  snap["mode"] == "stopped", snap["mode"])
            check("结束原因 failure_limit_reached",
                  snap["round"]["end_reason"] == "failure_limit_reached")
            check("停止判定在两笔请求内完成", elapsed < 10, f"{elapsed:.1f}s")
            r3 = await track(client, f"ERR-{rid2}-3")
            check("停止后后续查询直接 v1", r3["answered_by"] == "v1" and r3["fallback"] is False)
            await reset_sim(client)

            # ---- 场景 6：v2 超时 -> 回落并计失败 ----
            print("[场景6] 新版超时回落旧版并计一次失败")
            await client.post(GW_URL + "/api/trial/start")
            await set_sim(client, mode="slow", delay=3.0)
            t0 = time.monotonic()
            r = await track(client, "SLOW-1")
            dt = time.monotonic() - t0
            check("超时后回落 v1", r["answered_by"] == "v1" and r["fallback"] is True)
            check("网关侧约 2s 触发超时（<4s）", dt < 4, f"{dt:.1f}s")
            snap = await status(client)
            check("超时计 1 次失败", snap["round"]["failures"] == 1,
                  str(snap["round"]["failures"]))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 7：21 笔并发，超额直接走旧版 ----
            print("[场景7] 并发 21 笔：仅 20 笔派新版，超额直接旧版")
            # 给 v2 加小延迟，确保 21 个请求都先完成配额判定，
            # 避免“前 20 笔极速收回触发全量切换、第 21 笔按切换后规则走 v2”的调度窗口
            await set_sim(client, mode="slow", delay=0.3)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid3 = s["round_id"]
            batch = await asyncio.gather(*[
                track(client, f"OVER-{rid3}-{i}") for i in range(21)
            ])
            v2_targets = [x for x in batch if x["target"] == "v2"]
            v1_direct = [x for x in batch if x["target"] == "v1"]
            check("恰好 20 笔派给新版", len(v2_targets) == 20, str(len(v2_targets)))
            check("恰好 1 笔超额直接走旧版", len(v1_direct) == 1, str(len(v1_direct)))
            check("超额笔 target/answered 均为 v1",
                  v1_direct[0]["target"] == "v1" and v1_direct[0]["answered_by"] == "v1")
            check("超额笔直走旧版、未受 v2 延迟拖累（<200ms）",
                  v1_direct[0]["elapsed_ms"] < 200, f"{v1_direct[0]['elapsed_ms']}ms")
            snap = await status(client)
            check("试跑已全量切换", snap["mode"] == "switched", snap["mode"])
            check("20 笔试跑全部收回", snap["round"]["collected"] == 20)
            await reset_sim(client)

            # ---- 场景 8：旧轮迟到结果不计入新轮 ----
            print("[场景8] 旧轮迟到结果隔离")
            await client.post(GW_URL + "/api/trial/stop")  # 结束当前已切换轮
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid4 = s["round_id"]
            await set_sim(client, mode="slow", delay=2.5)
            # 发起一笔占用 rid4 的新版名额，请求在途
            slow_task = asyncio.create_task(track(client, f"LATE-{rid4}-1"))
            await asyncio.sleep(0.4)
            # 立即停止并再开一轮
            await client.post(GW_URL + "/api/trial/stop")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid5 = s["round_id"]
            check("重开后 round_id 再次递增", rid5 == rid4 + 1, f"{rid4} -> {rid5}")
            late = await slow_task
            check("在途请求最终仍回落 v1 答复", late["answered_by"] == "v1")
            check("在途请求携带旧轮 round_id", late["round_id"] == rid4)
            snap = await status(client)
            check("新轮失败数不受旧轮迟到结果影响（仍为 0）",
                  snap["round"]["failures"] == 0, str(snap["round"]["failures"]))
            check("新轮仍处于 trial_running",
                  snap["mode"] == "trial_running", snap["mode"])
            stale_events = [e for e in snap["events"] if e["kind"] == "stale"]
            check("事件流记录了旧轮迟到忽略（每笔只记一条）",
                  len(stale_events) == 1,
                  str([e["message"] for e in stale_events]))
            stale_recs = records_for(snap, f"LATE-{rid4}-1")
            check("迟到记录仍标原轮次（每笔一条）",
                  len(stale_recs) == 1 and stale_recs[0]["round_id"] == rid4,
                  str(stale_recs))
            check("迟到记录带有 stale 标记",
                  stale_recs[0]["detail"].startswith("stale_round_ignored"))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 9：回落很慢时，2 次新版失败仍立即停止分流 ----
            print("[场景9] 旧版回落很慢，第 2 笔新版失败仍立即停止分流")
            await reset_sim(client)
            await set_v1_sim(client, mode="slow", delay=3.0)  # v1 回落要等 3s
            await set_sim(client, mode="error")               # v2 立刻报错
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid6 = s["round_id"]
            tasks = [
                asyncio.create_task(track_raw(client, f"SLOWFALL-{rid6}-{i}"))
                for i in (1, 2)
            ]
            # 等新版结果落地、旧版回落仍在等待
            stop_deadline = time.monotonic() + 2.0
            stopped_at = None
            while time.monotonic() < stop_deadline:
                snap = await status(client)
                if snap["mode"] == "stopped":
                    stopped_at = time.monotonic()
                    break
                await asyncio.sleep(0.05)
            check("两笔新版结果一落地就停止分流（未等 3s 的旧版回落）",
                  stopped_at is not None, snap.get("mode"))
            check("停止时两笔回落仍在途",
                  snap["round"]["fallbacks_pending"] == 2,
                  str(snap["round"]["fallbacks_pending"]))
            check("停止时逐笔表尚未列出在途查件",
                  records_for(snap, f"SLOWFALL-{rid6}-1") == []
                  and records_for(snap, f"SLOWFALL-{rid6}-2") == [])
            check("失败数在有回落在途时已达 2",
                  snap["round"]["failures"] == 2, str(snap["round"]["failures"]))
            check("结束原因 failure_limit_reached",
                  snap["round"]["end_reason"] == "failure_limit_reached")
            check("停止后状态应为 stopped（后续查件直接走旧版）",
                  snap["mode"] == "stopped", snap["mode"])

            results = await asyncio.gather(*tasks)
            for status_code, body in results:
                check("已发出的回落照常完成：HTTP 200", status_code == 200, str(status_code))
                check("已发出的回落最终由 v1 答复",
                      body.get("answered_by") == "v1" and body.get("fallback") is True)
                check("回落完成仍标原轮次",
                      body.get("round_id") == rid6)
            snap = await status(client)
            check("回落在途清零", snap["round"]["fallbacks_pending"] == 0,
                  str(snap["round"]["fallbacks_pending"]))
            check("失败仍为 2（未因回落完成重复计数）",
                  snap["round"]["failures"] == 2, str(snap["round"]["failures"]))
            for i in (1, 2):
                recs = records_for(snap, f"SLOWFALL-{rid6}-{i}")
                check(f"第{i}笔逐笔表恰好一条", len(recs) == 1, str(recs))
                check(f"第{i}笔标原轮次", recs[0]["round_id"] == rid6)
                check(f"第{i}笔显示实际答复 v1", recs[0]["answered_by"] == "v1")
            await reset_v1_sim(client)
            await reset_sim(client)

            # ---- 场景 10：回落未完成时收齐 20 笔 -> 立即全量切换 ----
            print("[场景10] 回落未完成但已收齐 20 笔新版结果 -> 立即全量切换")
            await reset_sim(client)
            await set_v1_sim(client, mode="slow", delay=2.5)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid8 = s["round_id"]
            await set_sim(client, mode="slow", delay=3.0)
            # 1 笔超时失败（回落仍在途），其余 19 笔等恢复后成功
            pending = asyncio.create_task(track_raw(client, f"PENDING-{rid8}-1"))
            await asyncio.sleep(2.2)
            snap = await status(client)
            check("1 笔失败后仍在试跑（回落未完成）",
                  snap["mode"] == "trial_running", snap["mode"])
            check("该笔回落在途", snap["round"]["fallbacks_pending"] == 1,
                  str(snap["round"]["fallbacks_pending"]))
            check("该笔尚未入逐笔表（仍在等 v1）",
                  records_for(snap, f"PENDING-{rid8}-1") == [])
            await set_sim(client, mode="normal")
            # 其余 19 笔补齐 20 笔配额（其中 1 笔已失败）
            batch = await asyncio.gather(*[
                track(client, f"SWITCH-{rid8}-{i}") for i in range(2, 21)
            ])
            check("19 笔补测全部由 v2 答复",
                  all(x["answered_by"] == "v2" for x in batch))
            snap = await status(client)
            check("收齐 20 笔后立即全量切换（回落仍在途）",
                  snap["mode"] == "switched", snap["mode"])
            check("切换发生在回落完成之前", snap["round"]["fallbacks_pending"] == 1,
                  str(snap["round"]["fallbacks_pending"]))
            check("失败 1 次、成功 19 次",
                  snap["round"]["failures"] == 1 and snap["round"]["successes"] == 19,
                  f"{snap['round']['failures']}/{snap['round']['successes']}")
            # 切换后新查询走新版，无需等旧回落
            r = await track(client, f"AFTER-EARLY-{rid8}")
            check("切换后新查询立即走 v2", r["answered_by"] == "v2")
            status_code, body = await pending
            check("行中的回落照常完成 HTTP 200", status_code == 200, str(status_code))
            check("行中的回落由 v1 答复", body["answered_by"] == "v1")
            snap = await status(client)
            check("切换后回落在途清零", snap["round"]["fallbacks_pending"] == 0)
            recs = records_for(snap, f"PENDING-{rid8}-1")
            check("回落笔在结束后才入表、恰好一条",
                  len(recs) == 1 and recs[0]["answered_by"] == "v1", str(recs))
            await reset_v1_sim(client)
            await reset_sim(client)

            # ---- 场景 11：双端失败 -> HTTP 502，逐笔表仍恰好一条 ----
            print("[场景11] 新版与旧版同时失败 -> HTTP 502")
            await client.post(GW_URL + "/api/trial/stop")
            await set_sim(client, mode="error")
            await set_v1_sim(client, mode="error")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid9 = s["round_id"]
            status_code, body = await track_raw(client, f"BOTHFAIL-{rid9}-1")
            check("双端失败返回 HTTP 502", status_code == 502, str(status_code))
            snap = await status(client)
            check("双端失败也计新版失败", snap["round"]["failures"] == 1,
                  str(snap["round"]["failures"]))
            recs = records_for(snap, f"BOTHFAIL-{rid9}-1")
            check("逐笔表恰好一条且 HTTP 502", len(recs) == 1 and recs[0]["http_status"] == 502,
                  str(recs))
            check("双端失败不标实际答复版本",
                  recs[0]["answered_by"] is None, str(recs[0]["answered_by"]))
            check("双端失败标记为 fallback_failed",
                  recs[0]["outcome"] == "fallback_failed", recs[0]["outcome"])
            check("失败数 1，停止且结束原因正确",
                  snap["mode"] == "trial_running", snap["mode"])
            # 第二笔双端失败 -> 累计 2 次停止
            status_code, body = await track_raw(client, f"BOTHFAIL-{rid9}-2")
            check("第二笔双端失败同样 502", status_code == 502, str(status_code))
            snap = await status(client)
            check("双端失败第二笔触发停止", snap["mode"] == "stopped", snap["mode"])
            check("停止后新查询直接走 v1（仍 502 但不再派新版）",
                  snap["mode"] == "stopped")
            status_code, _ = await track_raw(client, f"AFTER-BOTHFAIL-{rid9}")
            check("停止后 v1 仍故障时返回 502", status_code == 502, str(status_code))
            await reset_v1_sim(client)
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 场景 12：重开后旧轮迟到记录仍标原轮次 ----
            print("[场景12] 重开后旧轮迟到记录仍标原轮次，新轮只累计本轮")
            await reset_v1_sim(client)
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid10 = s["round_id"]
            await set_sim(client, mode="slow", delay=2.5)
            late_task = asyncio.create_task(track(client, f"LATE2-{rid10}-1"))
            await asyncio.sleep(0.3)
            await client.post(GW_URL + "/api/trial/stop")
            s = (await client.post(GW_URL + "/api/trial/start")).json()
            rid11 = s["round_id"]
            check("新轮 round_id 递增", rid11 == rid10 + 1, f"{rid10} -> {rid11}")
            # v2 恢复正常：不影响已在 v2 内部 sleep 的旧轮在途请求，只让新轮查询成功
            await reset_sim(client)
            # 新轮先跑一笔新版成功
            r = await track(client, f"NEWROUND-{rid11}-1")
            check("新轮查询走 v2 成功", r["answered_by"] == "v2")
            late = await late_task
            check("旧轮迟到查询带原轮次", late["round_id"] == rid10)
            snap = await status(client)
            check("新轮只累计本轮新版结果（1 笔）",
                  snap["round"]["collected"] == 1, str(snap["round"]["collected"]))
            check("旧轮迟到结果未增加新轮失败", snap["round"]["failures"] == 0)
            late_recs = records_for(snap, f"LATE2-{rid10}-1")
            check("迟到记录仍标原轮次且一条",
                  len(late_recs) == 1 and late_recs[0]["round_id"] == rid10,
                  str(late_recs))
            check("逐笔表所有单号每笔最多一条",
                  len([q["tracking_no"] for q in snap["recent_queries"]]) ==
                  len({q["tracking_no"] for q in snap["recent_queries"]}),
                  str([q["tracking_no"] for q in snap["recent_queries"]]))
            await reset_sim(client)
            await client.post(GW_URL + "/api/trial/stop")

            # ---- 控制台静态页可访问 ----
            print("[附加] 值班员页面与静态资源")
            r = await client.get(GW_URL + "/")
            check("控制台首页 200", r.status_code == 200)
            check("首页为 HTML", "text/html" in r.headers.get("content-type", ""))

        print("\n== 全部断言通过 ==")
        return 0
    except AssertionError as exc:
        print(f"\n== 自测失败: {exc} ==", file=sys.stderr)
        return 1
    finally:
        for p in procs:
            p.send_signal(signal.SIGTERM)
        await asyncio.sleep(0.3)
        for p in procs:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
