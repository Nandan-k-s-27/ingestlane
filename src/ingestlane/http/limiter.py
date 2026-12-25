import threading
import time
from collections.abc import Callable


class TokenBucket:
    """Allows `capacity` requests at once, then a steady `rate` per second.

    The capacity defaults to 1. A larger one lets up to `capacity + rate * t` requests through in `t` seconds,
    which breaks a strict "5 per second" limit in the first second.
    """

    def __init__(
        self,
        rate: float,
        capacity: int = 1,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate <= 0 or capacity < 1:
            raise ValueError("rate must be positive and capacity at least 1")
        self._rate, self._capacity = rate, capacity
        self._clock, self._sleep = clock, sleep
        self._tokens, self._updated = float(capacity), clock()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        with self._lock:
            now = max(self._clock(), self._updated)
            self._tokens = min(self._capacity, self._tokens + (now - self._updated) * self._rate)
            self._updated = now
            if self._tokens < 1:
                wait = (1 - self._tokens) / self._rate
                self._sleep(wait)
                self._tokens, self._updated = 1.0, now + wait
            self._tokens -= 1
