"""PHASE 2.3 多任务共享请求权重与限频控制器（禁止通过切换 IP 规避限频）。"""

from __future__ import annotations

import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable


class SharedRateLimitExceededError(RuntimeError):
    """共享限频等待超过非阻塞阈值或处于冷却期。"""


class SharedWeightRateLimiter:
    """线程安全的多任务共享权重滑动窗口限频器（支持服务端 X-MBX-USED-WEIGHT-1M 准入与共享冷却）。"""

    def __init__(
        self,
        *,
        max_weight_per_minute: int = 600,
        window_seconds: float = 60.0,
        max_block_seconds: float = 30.0,
        clock_fn: Callable[[], datetime] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_weight_per_minute <= 0:
            raise ValueError("max_weight_per_minute 必须为正整数")
        self.max_weight_per_minute = max_weight_per_minute
        self.window_seconds = window_seconds
        self.max_block_seconds = max_block_seconds
        self._clock_fn = clock_fn or (lambda: datetime.now(timezone.utc))
        self._sleep_fn = sleep_fn
        self._lock = threading.Lock()
        self._events: dict[str, deque[tuple[float, int]]] = {}
        self._cooldowns: dict[str, datetime] = {}
        self._server_weights: dict[str, tuple[int, int]] = {}  # scope -> (minute_bucket, max_used_weight)
        self.last_reported_used_weight: int | None = None

    def _prune(self, scope: str, now_ts: float) -> int:
        q = self._events.setdefault(scope, deque())
        cutoff = now_ts - self.window_seconds
        while q and q[0][0] <= cutoff:
            q.popleft()
        return sum(w for _, w in q)

    def current_weight(self, scope: str = "default") -> int:
        with self._lock:
            now = self._clock_fn()
            now_ts = now.timestamp()
            local_used = self._prune(scope, now_ts)
            cur_bucket = int(now_ts // self.window_seconds)
            srv_bucket, srv_used = self._server_weights.get(scope, (-1, 0))
            if srv_bucket == cur_bucket:
                return max(local_used, srv_used)
            return local_used

    def get_cooldown(self, scope: str = "default") -> datetime | None:
        with self._lock:
            return self._cooldowns.get(scope)

    def set_cooldown(self, until_dt: datetime, scope: str = "default") -> None:
        with self._lock:
            cur = self._cooldowns.get(scope)
            if cur is None or until_dt > cur:
                self._cooldowns[scope] = until_dt

    def update_from_headers(
        self,
        headers: dict[str, str] | Any,
        *,
        scope: str = "default",
        now: datetime | None = None,
    ) -> None:
        raw = None
        for key in ("X-MBX-USED-WEIGHT-1M", "x-mbx-used-weight-1m", "X-MBX-USED-WEIGHT"):
            if key in headers:
                raw = headers[key]
                break
        if raw is None:
            return
        try:
            used = int(str(raw).strip())
        except (TypeError, ValueError):
            return
        ref_now = now or self._clock_fn()
        cur_bucket = int(ref_now.timestamp() // self.window_seconds)
        with self._lock:
            self.last_reported_used_weight = used
            prev_bucket, prev_used = self._server_weights.get(scope, (-1, 0))
            if cur_bucket > prev_bucket:
                self._server_weights[scope] = (cur_bucket, used)
            elif cur_bucket == prev_bucket:
                # 防止乱序响应错误降低已使用权重
                self._server_weights[scope] = (cur_bucket, max(prev_used, used))

    def acquire(self, weight: int = 1, *, scope: str = "default") -> None:
        if weight <= 0:
            return
        if weight > self.max_weight_per_minute:
            raise ValueError(
                f"单次请求权重 ({weight}) 超过总容量 ({self.max_weight_per_minute})，拒绝访问"
            )
        while True:
            wait_sec = 0.0
            with self._lock:
                now = self._clock_fn()
                cd = self._cooldowns.get(scope)
                if cd is not None and now < cd:
                    rem = (cd - now).total_seconds()
                    raise SharedRateLimitExceededError(
                        f"共享限频器 [{scope}] 处于冷却状态至 {cd.isoformat()} (剩余 {rem:.1f}s)"
                    )
                now_ts = now.timestamp()
                local_used = self._prune(scope, now_ts)
                cur_bucket = int(now_ts // self.window_seconds)
                srv_bucket, srv_used = self._server_weights.get(scope, (-1, 0))
                effective_used = max(local_used, srv_used) if srv_bucket == cur_bucket else local_used

                if effective_used + weight <= self.max_weight_per_minute:
                    self._events.setdefault(scope, deque()).append((now_ts, weight))
                    return

                q = self._events.get(scope)
                if q:
                    wait_sec = max((q[0][0] + self.window_seconds) - now_ts, 0.01)
                else:
                    # 由服务端权重触发的限流，等待至下一个分钟窗口重置
                    wait_sec = max(((cur_bucket + 1) * self.window_seconds) - now_ts, 0.01)

                if wait_sec > self.max_block_seconds:
                    raise SharedRateLimitExceededError(
                        f"共享请求权重 [{scope}] 已满 ({effective_used}/{self.max_weight_per_minute})，预计等待 {wait_sec:.1f}s 超过上限 {self.max_block_seconds}s"
                    )
            self._sleep_fn(wait_sec)
