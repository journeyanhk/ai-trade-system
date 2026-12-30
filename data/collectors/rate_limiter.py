"""PHASE 2.3 多任务共享请求权重与限频控制器（服务端已确认权重 + 本地未确认预占）。"""

from __future__ import annotations

import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Callable


class SharedRateLimitExceededError(RuntimeError):
    """共享限频等待超过非阻塞阈值或处于冷却期。"""


class SharedWeightRateLimiter:
    """线程安全的多任务共享权重滑动窗口限频器（R2-P0-03：服务端快照 + 未确认本地预占）。"""

    def __init__(
        self,
        *,
        max_weight_per_minute: int = 600,
        max_requests_per_minute: int | None = None,
        window_seconds: float = 60.0,
        max_block_seconds: float = 30.0,
        clock_fn: Callable[[], datetime] | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if max_weight_per_minute <= 0:
            raise ValueError("max_weight_per_minute 必须为正整数")
        if max_requests_per_minute is not None and max_requests_per_minute <= 0:
            raise ValueError("max_requests_per_minute 必须为正整数")
        self.max_weight_per_minute = max_weight_per_minute
        self.max_requests_per_minute = max_requests_per_minute
        self.window_seconds = window_seconds
        self.max_block_seconds = max_block_seconds
        self._clock_fn = clock_fn or (lambda: datetime.now(timezone.utc))
        self._sleep_fn = sleep_fn
        self._lock = threading.Lock()
        self._seq_counter: int = 0
        self._events: dict[str, deque[tuple[float, int]]] = {}
        self._unacked: dict[str, list[tuple[int, int, float, int]]] = {}
        self._cooldowns: dict[str, datetime] = {}
        self._server_weights: dict[str, tuple[int, int, int]] = {}  # scope -> (bucket, confirmed_weight, last_ack_seq)
        self.last_reported_used_weight: int | None = None

    def _prune(self, scope: str, now_ts: float, cur_bucket: int) -> int:
        q = self._events.setdefault(scope, deque())
        cutoff = now_ts - self.window_seconds
        while q and q[0][0] <= cutoff:
            q.popleft()
        unacked = self._unacked.setdefault(scope, [])
        self._unacked[scope] = [item for item in unacked if item[1] == cur_bucket and item[2] > cutoff]
        return sum(w for _, w in q)

    def _effective_used(self, scope: str, now_ts: float) -> int:
        cur_bucket = int(now_ts // self.window_seconds)
        local_used = self._prune(scope, now_ts, cur_bucket)
        srv = self._server_weights.get(scope)
        if srv is not None and srv[0] == cur_bucket:
            unacked_sum = sum(item[3] for item in self._unacked.get(scope, []))
            return max(local_used, srv[1] + unacked_sum)
        return local_used

    def current_weight(self, scope: str = "default") -> int:
        with self._lock:
            return self._effective_used(scope, self._clock_fn().timestamp())

    def get_cooldown(self, scope: str = "default") -> datetime | None:
        with self._lock:
            sc = self._cooldowns.get(scope)
            glob = self._cooldowns.get("__ip_global__")
            if sc is None:
                return glob
            if glob is None:
                return sc
            return max(sc, glob)

    def set_cooldown(self, until_dt: datetime, scope: str = "default", *, ip_global: bool = False) -> None:
        target_scope = "__ip_global__" if ip_global else scope
        with self._lock:
            cur = self._cooldowns.get(target_scope)
            if cur is None or until_dt > cur:
                self._cooldowns[target_scope] = until_dt

    def update_from_headers(
        self,
        headers: dict[str, str] | Any,
        *,
        scope: str = "default",
        request_seq: int | None = None,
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
            prev = self._server_weights.get(scope)
            seq_val = request_seq if request_seq is not None else self._seq_counter
            if prev is None or cur_bucket > prev[0]:
                self._server_weights[scope] = (cur_bucket, used, seq_val)
            elif cur_bucket == prev[0]:
                # R3-P0-03: 同窗口内无论响应顺序，取更高可信服务端权重，绝不回退
                self._server_weights[scope] = (cur_bucket, max(prev[1], used), max(prev[2], seq_val))
            # R3-P0-03: 仅精确清除本次响应对应的 request_seq 预占，绝不提前释放较早未确认请求
            if request_seq is not None:
                self._unacked[scope] = [
                    item for item in self._unacked.get(scope, []) if item[0] != request_seq
                ]

    def acquire(self, weight: int = 1, *, scope: str = "default") -> int:
        if weight <= 0:
            return 0
        if weight > self.max_weight_per_minute:
            raise ValueError(
                f"单次请求权重 ({weight}) 超过总容量 ({self.max_weight_per_minute})，拒绝访问"
            )
        while True:
            wait_sec = 0.0
            with self._lock:
                now = self._clock_fn()
                cd_sc = self._cooldowns.get(scope)
                cd_glob = self._cooldowns.get("__ip_global__")
                if cd_sc is None:
                    cd = cd_glob
                elif cd_glob is None:
                    cd = cd_sc
                else:
                    cd = max(cd_sc, cd_glob)
                if cd is not None and now < cd:
                    rem = (cd - now).total_seconds()
                    reason = "全局 IP 冷却" if (cd_glob is not None and cd == cd_glob) else f"[{scope}] 局部冷却"
                    raise SharedRateLimitExceededError(
                        f"共享限频器处于 {reason} 状态至 {cd.isoformat()} (剩余 {rem:.1f}s)"
                    )
                now_ts = now.timestamp()
                cur_bucket = int(now_ts // self.window_seconds)
                effective_used = self._effective_used(scope, now_ts)
                req_count = len(self._events.get(scope, ()))
                count_ok = self.max_requests_per_minute is None or (req_count + 1 <= self.max_requests_per_minute)

                if effective_used + weight <= self.max_weight_per_minute and count_ok:
                    self._seq_counter += 1
                    seq = self._seq_counter
                    self._events.setdefault(scope, deque()).append((now_ts, weight))
                    self._unacked.setdefault(scope, []).append((seq, cur_bucket, now_ts, weight))
                    return seq

                q = self._events.get(scope)
                srv = self._server_weights.get(scope)
                if srv is not None and srv[0] == cur_bucket:
                    wait_sec = max(((cur_bucket + 1) * self.window_seconds) - now_ts, 0.01)
                elif q:
                    wait_sec = max((q[0][0] + self.window_seconds) - now_ts, 0.01)
                else:
                    wait_sec = max(((cur_bucket + 1) * self.window_seconds) - now_ts, 0.01)

                if wait_sec > self.max_block_seconds:
                    raise SharedRateLimitExceededError(
                        f"共享请求权重 [{scope}] 已满 ({effective_used}/{self.max_weight_per_minute})，预计等待 {wait_sec:.1f}s 超过上限 {self.max_block_seconds}s"
                    )
            self._sleep_fn(wait_sec)


_SHARED_LIMITERS_LOCK = threading.Lock()
_SHARED_LIMITERS: dict[str, SharedWeightRateLimiter] = {}


def get_shared_rate_limiter(
    exchange_key: str = "binance",
    *,
    max_weight_per_minute: int = 600,
    max_requests_per_minute: int = 120,
    clock_fn: Callable[[], datetime] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> SharedWeightRateLimiter:
    """R3-P0-03 / FINAL-P1-01: 可信运行时共享预算协调器工厂（默认同时启用权重与请求次数双重预算）。"""
    key = exchange_key.strip().lower()
    with _SHARED_LIMITERS_LOCK:
        lim = _SHARED_LIMITERS.get(key)
        if lim is None:
            lim = SharedWeightRateLimiter(
                max_weight_per_minute=max_weight_per_minute,
                max_requests_per_minute=max_requests_per_minute,
                clock_fn=clock_fn,
                sleep_fn=sleep_fn,
            )
            _SHARED_LIMITERS[key] = lim
        return lim


def reset_shared_rate_limiters_for_test() -> None:
    with _SHARED_LIMITERS_LOCK:
        _SHARED_LIMITERS.clear()
