from __future__ import annotations

import random


class ExponentialBackoff:
    def __init__(
        self,
        minimum: float = 0.25,
        maximum: float = 30.0,
        factor: float = 2.0,
        jitter: float = 0.2,
    ) -> None:
        self.minimum = minimum
        self.maximum = maximum
        self.factor = factor
        self.jitter = jitter
        self._attempt = 0

    def reset(self) -> None:
        self._attempt = 0

    def next_delay(self) -> float:
        base = min(self.maximum, self.minimum * (self.factor**self._attempt))
        self._attempt += 1
        return max(0.0, base * random.uniform(1.0 - self.jitter, 1.0 + self.jitter))
