# 1 TB/day webhooks
**System design · Rover engineering exercise**  
[Design and incident walkthrough](DESIGN.md) · [AI conversation](chat.html) · [Executable model](inbox.py) · [Tests](test_inbox.py)

A sender times out. Did we lose its event? Retry with the same ID. Either the original transaction committed and returns a receipt, or the retry creates the first durable record. Downstream health never enters that decision.

## Reproduce the failure cases

From the repository root on Python 3.10+ with SQLite 3.24+ run

```sh
python3 -m unittest -v
```

No dependencies, cloud credentials or running services. Each test creates and removes its own database. Two tests terminate actual child processes using os._exit. A failed assertion or unexpected exit fails the suite.

| Test | Evidence to look for |
|---|---|
| lost_ack | Sender retries after the process exits following commit. Exactly one pending row survives. |
| worker_death_and_replay | Uncommitted increment disappears. Recovery plus explicit replay leaves one effect and one increment. |
| retry_storm | 100 submissions across 12 threads produce one 202 and 99 matching 200s. |
| scope_conflict_and_limits | Different sources and tenants may reuse IDs. Changed bytes cannot overwrite the first body. Oversize requests fail. |
| outage_and_concurrent_drain | 100 pending events accumulate without a worker. Six competing threads drain all 100 once. |

The Python model starts after authentication and returns simulated HTTP codes. SQLite serializes writers. It retains rows indefinitely, puts work and payload in one table and models a local transactional effect. It does not implement the network edge, distributed replication, archive, expiration or production throughput. Those are design proposals with acceptance tests in the design.

For a five-minute review, trace a lost response in §2, run the worker crash test, then ask what happens when the archive stops for six hours (§4–5).
