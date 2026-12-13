from __future__ import annotations

import time
from collections import deque
from threading import Lock


class RateLimitExceeded(OSError):
    pass


class RateLimit:
    def __init__(self, spacing, limit, window):
        self.spacing = spacing
        self.limit = limit
        self.window = window
        self._starts = deque()
        self._blocked_until = 0.0
        self._lock = Lock()

    def acquire(self, deadline: float) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                while self._starts and self._starts[0] + self.window <= now:
                    self._starts.popleft()
                ready_at = self._blocked_until
                if self._starts:
                    ready_at = max(ready_at, self._starts[-1] + self.spacing)
                if len(self._starts) >= self.limit:
                    ready_at = max(ready_at, self._starts[0] + self.window)
                if now >= deadline:
                    raise RateLimitExceeded("request budget exhausted")
                if ready_at <= now:
                    self._starts.append(now)
                    return
                if ready_at >= deadline:
                    raise RateLimitExceeded("rate limited")
            time.sleep(ready_at - now)

    def defer(self, delay: float) -> None:
        with self._lock:
            self._blocked_until = max(self._blocked_until, time.monotonic() + delay)
