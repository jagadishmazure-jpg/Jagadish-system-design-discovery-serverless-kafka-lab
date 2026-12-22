"""Serverless functions: triggers, cold/warm starts, scale to zero, cost.

A function has no memory between calls: anything it must remember
lives in a database or storage. It is billed while running, not
while idle. Spiky work loves that; steady heavy work can cost more
than always-on containers.
"""


class Function:
    def __init__(self, name, cold_start_ms=800, warm_ms=40,
                 price_per_second=0.00002, idle_timeout_ticks=5):
        self.name = name
        self.cold_start_ms = cold_start_ms
        self.warm_ms = warm_ms
        self.price_per_second = price_per_second
        self.idle_timeout_ticks = idle_timeout_ticks
        self.instances = 0
        self._last_call_tick = None
        self.total_billed_seconds = 0.0
        self.cold_starts = 0
        self.calls = 0

    def invoke(self, tick, run_ms=100, trigger="http"):
        """One invocation. Cold if scaled to zero or idle too long."""
        idle = (self._last_call_tick is None
                or tick - self._last_call_tick > self.idle_timeout_ticks)
        cold = idle or self.instances == 0
        if cold:
            self.cold_starts += 1
            self.instances = 1
        latency = (self.cold_start_ms if cold else self.warm_ms) + run_ms
        billed = run_ms / 1000.0  # billed while running, not while idle
        self.total_billed_seconds += billed
        self.calls += 1
        self._last_call_tick = tick
        return {"trigger": trigger, "cold": cold, "latency_ms": latency,
                "billed_seconds": billed}

    def scale_to_zero_check(self, tick):
        if (self._last_call_tick is not None
                and tick - self._last_call_tick > self.idle_timeout_ticks):
            self.instances = 0
        return self.instances

    def cost(self):
        return round(self.total_billed_seconds * self.price_per_second, 6)


def compare_costs(calls_per_day, run_ms, price_per_second=0.00002,
                  container_daily_cost=1.20):
    """Spiky vs steady: serverless bills running seconds only."""
    serverless = calls_per_day * (run_ms / 1000.0) * price_per_second
    return {"serverless_daily": round(serverless, 4),
            "container_daily": container_daily_cost,
            "cheaper": "serverless" if serverless < container_daily_cost else "containers"}
