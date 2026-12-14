# AgentFlow

[![CI](https://github.com/jyokallepalli/AgentFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/jyokallepalli/AgentFlow/actions/workflows/ci.yml)

A small workflow engine for Java 21, backed by PostgreSQL. You describe a job as tasks that depend on each other; any number of worker processes run them, and the job carries on when a worker crashes.

**Measured:** 127 worker processes killed while running 2,000 tasks. All 2,000 succeeded, each side effect was applied once, and interrupted tasks were picked up again in 10.2 s or less at p95 (10 s lease).

## Features
- Task graphs: a task starts only after all the tasks it depends on have succeeded. Cycles are rejected.
- Many workers on one database, using `SELECT ... FOR UPDATE SKIP LOCKED`
- Retries with exponential backoff and jitter, then a `DEAD` state
- Leases renewed by heartbeat, so another worker takes over from a lost one
- Fencing tokens, so a worker that lost its lease cannot save a result
- An idempotency key per task, the same on every attempt

## Use it
```java
AgentFlow flow = new AgentFlow(dataSource);   // any PostgreSQL DataSource; use a pool
flow.migrate();                               // creates the tables

Workflow report = Workflow.named("report")
        .task("download", context -> "ok")
        .task("calculate", context -> "ok", "download")
        .task("email", context -> {
            // send the mail, passing context.idempotencyKey() to the mail service
            return "sent";
        }, "calculate")
        .retry("email", new RetryPolicy(6, Duration.ofSeconds(5)))
        .build();

UUID run = flow.start(report, "2026-12-14");
new Thread(flow.worker(report)).start();      // as many as you like, in any process
flow.status(run);                             // RUNNING, SUCCEEDED or FAILED
```

## How it works
```mermaid
flowchart TD
    app[Your application] -->|start: one transaction| db[(PostgreSQL<br/>runs, tasks, dependencies)]
    w1[Worker] <-->|claim, heartbeat, save| db
    w2[Worker] <-->|claim, heartbeat, save| db
    w3[Worker] <-->|claim, heartbeat, save| db
```

Workers never talk to each other. Everything they know is in the database.

```mermaid
stateDiagram-v2
    [*] --> BLOCKED: has parents
    [*] --> PENDING: no parents
    BLOCKED --> PENDING: last parent succeeded
    BLOCKED --> SKIPPED: an ancestor is dead
    PENDING --> RUNNING: claimed
    RUNNING --> RUNNING: lease ran out, claimed again
    RUNNING --> SUCCEEDED
    RUNNING --> PENDING: failed, will retry
    RUNNING --> DEAD: no attempts left
```

A worker claims a task in one short transaction, runs your code with **no transaction open**, and saves the result in a second one. While the code runs, a heartbeat renews the lease every third of its length.

## What is guaranteed
- **Tasks run at least once.** A worker can die after doing the work and before saving it, so no engine of this kind can promise a single execution.
- **A result is saved at most once.** Only the latest claim's fencing token is accepted.
- **A side effect happens once only if your task uses its idempotency key**, for example as a unique key in a table, or in a request to a service that supports such keys.

## Design decisions
| Decision | Why | Cost |
|---|---|---|
| PostgreSQL is both the store and the queue | A task's state and its place in the queue change in one transaction, so they cannot disagree | Throughput is limited by one database |
| `SKIP LOCKED` | Workers pass over rows that others are claiming instead of waiting for them | Tasks are not run in strict order |
| Each task counts its unfinished parents | Finding work does not mean checking every parent again | The count must change in the same transaction as the parent |
| The run row is locked while a result is saved | Two tasks finishing together cannot both miss that the run is over | Results within one run are saved one at a time |
| Leases rather than detecting dead processes | Works for crashes, freezes and lost networks alike | Recovery takes about as long as the lease (default 10 s) |
| A lost lease counts as an attempt | A task that always crashes its worker ends as `DEAD` | Frequent crashes use up retries |

## Tests
Needs JDK 21, Maven and Docker.

    mvn test

The tests run against a real PostgreSQL started by Testcontainers. `ChaosTest` starts worker processes, kills them at random while they work, and checks that every task succeeded, every effect exists once and no task started before its parents had finished. A separate test covers a worker that lost its lease and finishes late.

## Results
Measured on one Windows 11 laptop, with the database in Docker. Run it yourself; the numbers depend on the machine.

**Killing workers** (2,000 tasks of 200 ms each, 4 workers, 10 s lease, one kill every 2 s):

| Measure | Result |
|---|---|
| Worker processes killed | 127 |
| Tasks interrupted by a kill | 98 |
| Task executions | 2,089 |
| Effects applied | 2,000 |
| Tasks not succeeded | 0 |
| Recovery time: median / p95 / max | 9.9 s / 10.2 s / 10.3 s |

This run used a new database connection for each operation; the workers were given a connection pool afterwards.

    mvn test -Dtest=ChaosTest -Dchaos.runs=500 -Dchaos.lease-ms=10000 -Dchaos.kill-every-ms=2000

**Throughput** (10,000 tasks that do no work of their own, 8 workers, no kills): **about 380 tasks/s**. Each task also made two small writes for the test's own records.

    mvn test -Dtest=ChaosTest -Dchaos.runs=2500 -Dchaos.task-ms=0 -Dchaos.kill-every-ms=0 -Dchaos.workers=8

The report is written to `target/chaos-report.txt`.

## Limits
- A task's output is saved but not passed to the tasks that depend on it.
- A task that loses its lease is not stopped. It runs to the end and its result is rejected.
- Schema changes are not migrated: `migrate()` only creates what is missing.
- Changing a workflow does not change runs already started. A removed or renamed task becomes `DEAD`.
- No cancelling, scheduling, priorities or user interface.
- The kill test does not cover lost database connections, and a frozen worker is simulated rather than frozen.

## Compared with Temporal
[Temporal](https://temporal.io) is a mature platform: workflows are ordinary code with branches, loops and timers, rebuilt after a crash by replaying their history, and it runs as its own service. AgentFlow has a fixed task graph and is only a library over PostgreSQL. It was built to understand claiming, leases, retries and recovery, not to replace such a tool.
