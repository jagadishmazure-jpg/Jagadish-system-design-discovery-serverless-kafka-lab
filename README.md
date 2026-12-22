# Jagadish-system-design-discovery-serverless-kafka-lab

**Recruiter summary.** Service discovery, serverless, and Kafka as
tested, offline code: a registry with heartbeats and expiry so dead
instances are never returned, client-side versus load-balancer
discovery (the Kubernetes Service name pattern), serverless functions
with triggers, cold and warm starts, scale to zero, billed-while-running
cost, and a spiky-versus-steady cost comparison against containers; and
a Kafka-style log with key-chosen partitions, per-key order, offsets,
rewind and replay, replication surviving broker loss, and five consumer
groups each reading everything — contrasted with a queue that deletes
after one take. Rewinding offsets or deleting a topic sits behind a
named-human confirmation gate with bypass tests. One fictional scenario
runs end to end at fictional NorthHarvest. **23 tests, all passing
locally; standard library only, no real broker, network, or keys.**
Every external system is a labelled deterministic stand-in.

## Test count

```text
23 tests
```

## Demo

```text
01 Discovery: healthy=10.0.0.11,10.0.0.12 client_pick=10.0.0.11 via=checkout.internal->10.0.0.11
02 Serverless: first_cold=True latency=900ms warm_latency=140ms after_idle_cold=True billed_s=0.3
03 Cost: spiky_cheaper=serverless steady_cheaper=containers (serverless bills running time only)
04 Kafka log: messages=7 five_consumers_each_read=[7] (nothing deleted)
05 Replay+replication: order-1_history=placed:1,paid:1 partitions_available_after_broker_loss=3/3
06 Queue contrast: took=job-1 remaining=0 (queue deletes; log keeps)
07 Gate: rewind without approval allowed=False; with named approval allowed=True
```

## What is modelled

- `discoverykafka/registry.py` — register, heartbeat, expiry eviction,
  deregister, client-side round-robin, balancer-side stable name.
- `discoverykafka/serverless.py` — cold/warm latency, idle scale to
  zero, running-time billing, spiky-vs-steady cost comparison.
- `discoverykafka/kafka_log.py` — partitions by key, offsets, consumer
  groups, rewind/replay, replica availability after broker loss, and
  the queue contrast.
- `discoverykafka/gate.py` — confirmation gate for rewind/delete/purge,
  with missing-approval, wrong-role, and mismatch bypass tests.
- `discoverykafka/scenario.py` — the NorthHarvest story above.

## Run it

```bash
python3 scripts/demo.py
uv run --with pytest python -m pytest -q
python3 scripts/count_tests.py
```

## Honest limits

This is a teaching model, not a broker or a cloud. It does not run
Kafka, Azure Functions, AWS Lambda, or Google Cloud Run, and it holds
no state outside the process. Ordering, replication, and billing are
simplified to the decisions a system designer must explain and test.

By Aventure Cloud.
