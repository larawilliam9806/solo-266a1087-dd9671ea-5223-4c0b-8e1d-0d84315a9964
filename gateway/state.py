"""灰度分流状态机。

规则（与需求逐条对应）：
1. 每轮试跑最多把 TRIAL_QUOTA(=20) 笔查询交给新版，超额的直接走旧版，无需等待试跑结束。
2. 试跑中，每笔派给新版的查询**一拿到新版结果就立即记账**：成功计成功，报错/超时计失败，
   不再等待旧版回落结束。
3. 累计 FAILURE_LIMIT(=2) 次失败 -> 立即停止分流（回落全量旧版）。已经发出的回落照常完成。
4. 收齐 20 笔新版结果且失败不足 2 次 -> 全量切换到新版，即使仍有查件在等旧版回落答复。
5. 每个请求只在真正结束时写一条逐笔记录；在途查件不出现在逐笔表里。
6. 停止后可马上重开；旧轮迟到的结果仍标原轮次、不计入新轮（round_id 校验）。
"""
from __future__ import annotations

import asyncio
import itertools
import time
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Deque, Optional

TRIAL_QUOTA = 20
FAILURE_LIMIT = 2
LOG_LIMIT = 200


class Mode(str, Enum):
    IDLE = "idle"                      # 未开始试跑：全部走旧版
    TRIAL_RUNNING = "trial_running"    # 试跑中：按 20 笔配额分流
    SWITCHED = "switched"              # 试跑达标：全量新版
    STOPPED = "stopped"                # 失败达标/手动停止：全部走旧版，可重开


@dataclass
class Round:
    round_id: int
    mode: Mode
    dispatched: int = 0          # 已派给新版的笔数（含在途），上限 20
    collected: int = 0           # 已收回新版结果的笔数（成功+失败）
    failures: int = 0            # 新版报错/超时累计
    successes: int = 0
    v2_in_flight: int = 0        # 已派新版、尚未拿到新版结果的笔数
    fallbacks_pending: int = 0   # 新版已失败、仍在等旧版回落答复的笔数
    started_at: float = field(default_factory=time.time)
    ended_at: Optional[float] = None
    end_reason: Optional[str] = None


@dataclass
class QueryRecord:
    """一笔**已结束**的查件。每笔查询只会生成一条。"""
    seq: int
    tracking_no: str
    round_id: Optional[int]
    target: str                    # 实际首选版本 v1/v2
    answered_by: Optional[str]     # 最终答复版本 v1/v2；双端失败为 None
    fallback: bool                 # 是否发生 v2->v1 回落
    outcome: str                   # success / fallback / old_direct / fallback_failed / v1_failed
    http_status: int
    elapsed_ms: int
    detail: str
    at: float = field(default_factory=time.time)


class GrayState:
    """进程内灰度状态；uvicorn 单 worker 下有效。"""

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._counter = itertools.count(1)
        self.round: Optional[Round] = None
        self.records: Deque[QueryRecord] = deque(maxlen=LOG_LIMIT)
        self.events: Deque[dict] = deque(maxlen=LOG_LIMIT)
        self._record_seq = itertools.count(1)

    # ---------- 内部工具 ----------
    def _log_event(self, kind: str, message: str) -> None:
        self.events.appendleft(
            {"at": time.time(), "kind": kind, "message": message}
        )

    def snapshot(self) -> dict[str, Any]:
        r = self.round
        return {
            "mode": r.mode.value if r else Mode.IDLE.value,
            "round": None
            if r is None
            else {
                "round_id": r.round_id,
                "mode": r.mode.value,
                "dispatched": r.dispatched,
                "collected": r.collected,
                "successes": r.successes,
                "failures": r.failures,
                "v2_in_flight": r.v2_in_flight,
                "fallbacks_pending": r.fallbacks_pending,
                "quota": TRIAL_QUOTA,
                "failure_limit": FAILURE_LIMIT,
                "started_at": r.started_at,
                "ended_at": r.ended_at,
                "end_reason": r.end_reason,
            },
            # 只包含已结束的查件：每笔一条
            "recent_queries": [vars(q) for q in list(self.records)[:50]],
            "events": list(self.events)[:30],
        }

    # ---------- 值班员操作 ----------
    async def start_trial(self) -> Round:
        """开启新一轮试跑。停止后可立即重开，旧轮即刻作废。"""
        async with self._lock:
            rid = next(self._counter)
            self.round = Round(round_id=rid, mode=Mode.TRIAL_RUNNING)
            self._log_event("start", f"第 {rid} 轮试跑开始，配额 {TRIAL_QUOTA} 笔")
            return self.round

    async def stop_trial(self, reason: str = "manual_stop") -> tuple[Optional[Round], bool]:
        """手动停止当前轮（SWITCHED 状态下即撤回新版，回到全量旧版）。

        返回 (当前轮, 是否本次真正执行了停止)。已停止的轮次再次调用为幂等 no-op。
        """
        async with self._lock:
            r = self.round
            if r is None or r.mode not in (Mode.TRIAL_RUNNING, Mode.SWITCHED):
                return r, False
            r.mode = Mode.STOPPED
            r.ended_at = time.time()
            r.end_reason = reason
            self._log_event("stop", f"第 {r.round_id} 轮已停止：{reason}")
            return r, True

    # ---------- 查询路由 ----------
    async def reserve(self) -> tuple[Optional[int], str, bool]:
        """决定一笔查询的首选版本，并在锁内原子占用配额。

        返回 (round_id, target, trial_dispatch)：
        - target 为 "v2" 时走新版；
        - trial_dispatch 为 True 表示这笔占用本轮试跑配额，其新版结果才参与试跑计数。
        """
        async with self._lock:
            r = self.round
            if r is None:
                return None, "v1", False
            if r.mode == Mode.TRIAL_RUNNING:
                if r.dispatched >= TRIAL_QUOTA:
                    # 超额直接走旧版，不必等试跑结束
                    return r.round_id, "v1", False
                r.dispatched += 1
                r.v2_in_flight += 1
                return r.round_id, "v2", True
            if r.mode == Mode.SWITCHED:
                # 全量切换后所有查询都走新版，但不占试跑配额、不参与试跑计数
                return r.round_id, "v2", False
            return r.round_id, "v1", False

    async def record_v2_result(
        self,
        round_id: Optional[int],
        tracking_no: str,
        success: bool,
        detail: str,
    ) -> None:
        """记录一笔试跑查件的新版结果（成功或失败），**不等待旧版回落**。

        这是切流判定的唯一入口：第 2 次失败会在秒级内停止分流；第 20 笔结果
        会在秒级内触发全量切换，即使另有一些查件还在等旧版答复。
        """
        async with self._lock:
            r = self.round
            if r is None or round_id != r.round_id:
                # 旧轮新版结果不计入当前轮；逐笔记录在查件结束时统一标记迟到
                return

            if r.v2_in_flight > 0:
                r.v2_in_flight -= 1

            # 回落在途计数与轮次状态无关，保证与 record_completion 的扣减配对
            if not success:
                r.fallbacks_pending += 1

            # 本轮已经停止/切换后，在途的新版结果只用于完成该笔查件，不再改计数
            if r.mode != Mode.TRIAL_RUNNING:
                return

            r.collected += 1
            if success:
                r.successes += 1
            else:
                r.failures += 1
                self._log_event(
                    "failure",
                    f"第 {r.round_id} 轮失败 +1（{r.failures}/{FAILURE_LIMIT}）："
                    f"{tracking_no} {detail}",
                )

            # 规则 3：累计 2 次失败立即停止分流（优先于达标切换）
            if r.failures >= FAILURE_LIMIT:
                r.mode = Mode.STOPPED
                r.ended_at = time.time()
                r.end_reason = "failure_limit_reached"
                self._log_event(
                    "auto_stop",
                    f"第 {r.round_id} 轮累计 {r.failures} 次失败，立即停止分流，回退全量旧版",
                )
                return

            # 规则 4：收齐 20 笔新版结果且失败不足 2 次 -> 全量切换
            if r.collected >= TRIAL_QUOTA and r.failures < FAILURE_LIMIT:
                r.mode = Mode.SWITCHED
                r.ended_at = time.time()
                r.end_reason = "trial_passed"
                self._log_event(
                    "switch",
                    f"第 {r.round_id} 轮收齐 {TRIAL_QUOTA} 笔新版结果"
                    f"（成功 {r.successes}，失败 {r.failures}），全量切换新版",
                )

    async def record_completion(
        self,
        round_id: Optional[int],
        tracking_no: str,
        target: str,
        answered_by: Optional[str],
        fallback: bool,
        http_status: int,
        elapsed_ms: int,
        detail: str,
        fallback_started: bool = False,
    ) -> None:
        """记录一笔**已结束**的查件（成功答复、回落答复或双端失败 502）。

        只负责逐笔展示与回落在途计数，不再推进切流判定；切流判定已经在
        ``record_v2_result`` 中按新版结果时刻完成。
        """
        async with self._lock:
            r = self.round
            same_round = r is not None and round_id == r.round_id
            stale = round_id is not None and not same_round

            if same_round and fallback_started and r.fallbacks_pending > 0:
                r.fallbacks_pending -= 1

            if http_status == 502:
                outcome = "fallback_failed" if target == "v2" else "v1_failed"
            elif target == "v1" and answered_by == "v1" and not fallback:
                outcome = "old_direct"
            elif fallback:
                outcome = "fallback"
            else:
                outcome = "success"

            rec = QueryRecord(
                seq=next(self._record_seq),
                tracking_no=tracking_no,
                round_id=round_id,
                target=target,
                answered_by=answered_by,
                fallback=fallback,
                outcome=outcome,
                http_status=http_status,
                elapsed_ms=elapsed_ms,
                detail=("stale_round_ignored " if stale else "") + detail,
            )
            self.records.appendleft(rec)

            if stale:
                self._log_event(
                    "stale",
                    f"第 {round_id} 轮迟到结果（{tracking_no}，"
                    f"{answered_by or f'HTTP {http_status}'}）已忽略，"
                    f"当前为第 {r.round_id if r else None} 轮",
                )
            elif http_status == 502:
                self._log_event(
                    "fallback_failed",
                    f"第 {round_id} 轮双端失败（{tracking_no}）：{detail}",
                )


state = GrayState()
