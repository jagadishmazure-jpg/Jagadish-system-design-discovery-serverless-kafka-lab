from discoverykafka.kafka_log import Topic, SimpleQueue
from discoverykafka.gate import check_gate
from discoverykafka.scenario import run_scenario


def filled():
    t = Topic("orders", partitions=3, replication=2)
    for i in range(1, 7):
        t.produce(f"order-{i}", f"placed:{i}")
    return t


def test_same_key_same_partition():
    t = Topic("orders", partitions=3)
    assert t.partition_for("order-1") == t.partition_for("order-1")


def test_offsets_increase_within_partition():
    t = Topic("orders", partitions=1)
    a = t.produce("order-1", "placed")
    b = t.produce("order-1", "paid")
    assert (a["offset"], b["offset"]) == (0, 1)


def test_order_preserved_per_key():
    t = Topic("orders", partitions=3)
    t.produce("order-1", "placed")
    t.produce("order-2", "placed")
    t.produce("order-1", "paid")
    msgs = t.read("billing", t.partition_for("order-1"))
    assert [m["value"] for m in msgs if m["key"] == "order-1"] == ["placed", "paid"]


def test_five_consumers_each_read_everything():
    t = filled()
    for group in ["billing", "shipping", "analytics", "fraud", "search"]:
        assert len(t.read_all(group)) == 6
    assert t.total_messages() == 6  # reading deletes nothing


def test_consumer_offset_advances_and_stops():
    t = filled()
    assert len(t.read_all("billing")) == 6
    assert t.read_all("billing") == []


def test_rewind_replays_history():
    t = filled()
    t.read_all("analytics")
    for p in range(3):
        t.rewind("analytics", p, offset=0)
    assert len(t.read_all("analytics")) == 6


def test_replication_survives_one_broker_loss():
    t = filled()
    t.kill_broker("broker-0")
    assert t.available_partitions() == [0, 1, 2]


def test_queue_deletes_after_one_take():
    q = SimpleQueue()
    q.put("job-1")
    assert q.take() == "job-1"
    assert len(q) == 0 and q.take() is None


def test_gate_blocks_rewind_without_approval():
    allowed, reason = check_gate("rewind_offsets")
    assert not allowed and "approval_missing" in reason


def test_gate_blocks_wrong_role_and_mismatch():
    a, r1 = check_gate("delete_topic", approver="Sam", role="intern",
                       approved_action="delete_topic")
    b, r2 = check_gate("delete_topic", approver="Priya Nair", role="data_lead",
                       approved_action="rewind_offsets")
    assert not a and "role_not_allowed" in r1
    assert not b and "approval_mismatch" in r2


def test_gate_allows_named_approval_and_routine():
    allowed, _ = check_gate("rewind_offsets", approver="Priya Nair",
                            role="data_lead", approved_action="rewind_offsets")
    assert allowed
    assert check_gate("produce")[0]


def test_scenario_runs_end_to_end():
    lines = run_scenario()
    assert len(lines) == 7
    assert "five_consumers_each_read=[7]" in lines[3]
    assert "allowed=False" in lines[6]
