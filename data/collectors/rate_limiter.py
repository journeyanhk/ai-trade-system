"""PHASE 2.3 多任务共享请求权重与限频控制器（禁止通过切换 IP 规避限频）。"""

from __future__ import annotations

import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Callable


class SharedRateLimitExceededError(RuntimeError):
    """共享限频等待超过非阻塞阈值或处于冷却期。"""


class SharedWeightRateLimiter:
    """线程安全的多任务共享权重滑动窗口限频器。"""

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
        self._events: deque[tuple[float, int]] = deque()
        self._cooldown_until: datetime | None = None
        self.last_reported_used_weight: int | None = None

    def _prune(self, now_ts: float) -> int:
        cutoff = now_ts - self.window_seconds
        while self._events and self._events[0][0] <= cutoff:
            self._events.popleft()
        return sum(w for _, w in self._events)

    def current_weight(self) -> int:
        with self._lock:
            now_ts = self._clock_fn().timestamp()
            return self._prune(now_ts)

    @property
    def cooldown_until(self) -> datetime | None:
        with self._lock:
            return self._cooldown_until

    def set_cooldown(self, until_dt: datetime) -> None:
        with self._lock:
            if self._cooldown_until is None or until_dt > self._cooldown_until:
                self._cooldown_until = until_dt

    def update_from_headers(self, headers: dict[str, str] | Any) -> None:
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
        with self._lock:
            self.last_reported_used_weight = used

    def acquire(self, weight: int = 1) -> None:
        if weight <= 0:
            return
        while True:
            wait_sec = 0.0
            with self._lock:
                now = self._clock_fn()
                if self._cooldown_until is not None and now < self._cooldown_until:
                    rem = (self._cooldown_until - now).total_seconds()
                    raise SharedRateLimitExceededError(
                        f"共享限频器处于冷却状态至 {self._cooldown_until.isoformat()} (剩余 {rem:.1f}s)"
                    )
                now_ts = now.timestamp()
                used = self._prune(now_ts)
                if used + weight <= self.max_weight_per_minute:
                    self._events.append((now_ts, weight))
                    return
                # 计算最早事件过期所需等待时间
                oldest_ts = self._events[0][0]
                wait_sec = max((oldest_ts + self.window_seconds) - now_ts, 0.01)
                if wait_sec > self.max_block_seconds:
                    raise SharedRateLimitExceededError(
                        f"共享请求权重已满 ({used}/{self.max_weight_per_minute})，预计等待 {wait_sec:.1f}s 超过上限 {self.max_block_seconds}s"
                    )
            self._sleep_fn(wait_sec)
