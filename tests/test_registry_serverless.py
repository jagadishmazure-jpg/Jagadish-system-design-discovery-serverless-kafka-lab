from discoverykafka.registry import Registry
from discoverykafka.serverless import Function, compare_costs


def test_register_and_discover():
    r = Registry()
    r.register("checkout", "10.0.0.11", tick=0)
    assert r.healthy("checkout", tick=5) == ["10.0.0.11"]


def test_heartbeat_expiry_evicts_dead_instance():
    r = Registry(heartbeat_window=30)
    r.register("checkout", "10.0.0.11", tick=0)
    r.register("checkout", "10.0.0.12", tick=0)
    r.heartbeat("checkout", "10.0.0.11", tick=40)
    assert r.healthy("checkout", tick=40) == ["10.0.0.11"]


def test_client_side_round_robin():
    r = Registry()
    for a in ["10.0.0.11", "10.0.0.12"]:
        r.register("checkout", a, tick=0)
    picks = [r.discover_client_side("checkout", tick=1) for _ in range(4)]
    assert picks == ["10.0.0.11", "10.0.0.12", "10.0.0.11", "10.0.0.12"]


def test_balancer_discovery_uses_stable_name():
    r = Registry()
    r.register("checkout", "10.0.0.11", tick=0)
    result = r.discover_via_balancer("checkout", tick=1)
    assert result["via"] == "checkout.internal"
    assert result["instance"] == "10.0.0.11"


def test_discovery_returns_none_when_all_dead():
    r = Registry(heartbeat_window=10)
    r.register("checkout", "10.0.0.11", tick=0)
    assert r.discover_client_side("checkout", tick=100) is None


def test_deregister_removes_instance():
    r = Registry()
    r.register("checkout", "10.0.0.11", tick=0)
    r.deregister("checkout", "10.0.0.11")
    assert r.healthy("checkout", tick=1) == []


def test_first_call_is_cold_second_is_warm():
    fn = Function("receipt")
    first = fn.invoke(tick=0)
    second = fn.invoke(tick=1)
    assert first["cold"] and not second["cold"]
    assert first["latency_ms"] > second["latency_ms"]


def test_scale_to_zero_then_cold_again():
    fn = Function("receipt", idle_timeout_ticks=5)
    fn.invoke(tick=0)
    assert fn.scale_to_zero_check(tick=100) == 0
    assert fn.invoke(tick=101)["cold"]


def test_billing_counts_running_time_only():
    fn = Function("receipt")
    fn.invoke(tick=0, run_ms=100)
    fn.invoke(tick=1000, run_ms=100)  # long idle gap is not billed
    assert round(fn.total_billed_seconds, 2) == 0.2


def test_spiky_work_is_cheaper_serverless():
    assert compare_costs(2000, 100)["cheaper"] == "serverless"


def test_steady_heavy_work_is_cheaper_on_containers():
    assert compare_costs(5_000_000, 100)["cheaper"] == "containers"
