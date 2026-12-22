"""NorthHarvest (fictional): discovery, a spiky function, and an order log."""
from .registry import Registry
from .serverless import Function, compare_costs
from .kafka_log import Topic, SimpleQueue
from .gate import check_gate


def run_scenario():
    lines = []
    reg = Registry(heartbeat_window=30)
    for addr in ["10.0.0.11", "10.0.0.12", "10.0.0.13"]:
        reg.register("checkout", addr, tick=0)
    reg.heartbeat("checkout", "10.0.0.11", tick=40)
    reg.heartbeat("checkout", "10.0.0.12", tick=40)
    # 10.0.0.13 stopped heartbeating: it expires and is never returned.
    live = reg.healthy("checkout", tick=40)
    pick = reg.discover_client_side("checkout", tick=40)
    via = reg.discover_via_balancer("checkout", tick=40)
    lines.append(f"01 Discovery: healthy={','.join(live)} client_pick={pick} "
                 f"via={via['via']}->{via['instance']}")

    fn = Function("receipt-email")
    first = fn.invoke(tick=0, trigger="queue")
    second = fn.invoke(tick=1, trigger="queue")
    fn.scale_to_zero_check(tick=100)
    third = fn.invoke(tick=101, trigger="queue")
    lines.append(f"02 Serverless: first_cold={first['cold']} latency={first['latency_ms']}ms "
                 f"warm_latency={second['latency_ms']}ms after_idle_cold={third['cold']} "
                 f"billed_s={round(fn.total_billed_seconds, 2)}")
    spiky = compare_costs(calls_per_day=2000, run_ms=100)
    steady = compare_costs(calls_per_day=5_000_000, run_ms=100)
    lines.append(f"03 Cost: spiky_cheaper={spiky['cheaper']} "
                 f"steady_cheaper={steady['cheaper']} "
                 f"(serverless bills running time only)")

    topic = Topic("orders", partitions=3, replication=2)
    for i in range(1, 7):
        topic.produce(f"order-{i}", f"placed:{i}")
    topic.produce("order-1", "paid:1")
    groups = ["billing", "shipping", "analytics", "fraud", "search"]
    counts = {g: len(topic.read_all(g)) for g in groups}
    lines.append(f"04 Kafka log: messages={topic.total_messages()} "
                 f"five_consumers_each_read={sorted(set(counts.values()))} "
                 f"(nothing deleted)")

    topic.rewind("analytics", topic.partition_for("order-1"), offset=0)
    replayed = topic.read("analytics", topic.partition_for("order-1"))
    order1 = [m["value"] for m in replayed if m["key"] == "order-1"]
    topic.kill_broker("broker-0")
    lines.append(f"05 Replay+replication: order-1_history={','.join(order1)} "
                 f"partitions_available_after_broker_loss={len(topic.available_partitions())}/3")

    q = SimpleQueue()
    q.put("job-1")
    taken = q.take()
    lines.append(f"06 Queue contrast: took={taken} remaining={len(q)} "
                 f"(queue deletes; log keeps)")

    allowed, reason = check_gate("rewind_offsets")
    allowed2, reason2 = check_gate("rewind_offsets", approver="Priya Nair",
                                   role="data_lead", approved_action="rewind_offsets")
    lines.append(f"07 Gate: rewind without approval allowed={allowed}; "
                 f"with named approval allowed={allowed2}")
    return lines


if __name__ == "__main__":
    for line in run_scenario():
        print(line)
