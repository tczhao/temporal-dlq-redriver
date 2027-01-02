# temporal-dlq-redriver plan

temporal-dlq-redriver redrives Temporal history tasks parked in the history-task DLQ of a self-hosted cluster. This is the top level; each component has a drill-down page. Licensed under MIT ([LICENSE](https://github.com/tczhao/temporal-dlq-redriver/blob/main/LICENSE)).

## Goal

When Temporal parks a history task in the DLQ, put it back automatically if it is fresh, and hand it to a person if it is old or odd. Workflows should stop hanging forever on work that will never be delivered.

Done when:

- A task parked on purpose in a test cluster is redelivered, its activity runs exactly once, and the workflow completes, on Postgres and on Cassandra.
- On a cluster running the lane, every DLQ row is merged, refreshed, or escalated to a person, and new parks alert.
- The lane never purges, never logs or exports namespace, workflow or run IDs, and holds when a guard trips.

## Shape

One instance per self-hosted Temporal cluster: a pod, a container or a plain process. Its only dependency is a gRPC connection to the cluster's frontend: no Kubernetes API, no RBAC, no persisted state, no secret store. One 30 s tick reads, decides with a pure function, and takes at most one action. State lives in memory and is re-derived from Temporal after a restart. Temporal Cloud is unsupported: it exposes no AdminService. Flow, invariants and failure modes: [docs/flow.md](flow.md).

```
 ┌──────────── temporal-dlq-redriver (one per cluster) ─────────────┐
 │  read ──rows, guards──► decide (pure) ──plan──► act      │
 │    │                                             │        │
 │    └────────────── admin client ◄────────────────┘        │
 │  telemetry: /metrics :9090 ─────────────────────────────┼──► Prometheus ──► 5 example alerts
 └───────────────────────────┬──────────────────────────────┘
                             │ gRPC, AdminService only
                             ▼
                    Temporal frontend
 escalations (old, repeat, merge-failed, odd) ──► a person: `temporal-dlq-redriver drain`, tdbg
```

## Components

| # | Component | Job | Boundary |
|---|---|---|---|
| 1 | admin client | `Reader` (ListQueues, GetDLQTasks, GetNamespace, DeepHealthCheck, DescribeCluster) and `Writer` (MergeDLQTasks, DescribeDLQJob, CancelDLQJob, RefreshWorkflowTasks): nine methods. Design: [docs/flow.md](flow.md#admin-client) | Only package that imports Temporal server protos. No purge or AddTasks symbol; an interceptor rejects any other method |
| 2 | lane: read | One ListQueues per tick, one front row and its namespace when a queue's min changes, guards every tick while a front is fresh or exempt, the chosen queue's first 500 rows just before acting. Design: [docs/inspect.md](inspect.md) | Reads only |
| 3 | lane: decide | Pure function: every queue's rows and memory in; at most one merge, refresh or candidate out, with escalations and holds per queue. Design: [docs/policy.md](policy.md) | No I/O, no clock |
| 4 | lane: act | Merge jobs of at most 500 rows (BatchSize 25) after a pre-check that waits out any running job, waited for in the tick and cancelled at a 5 min deadline or on a bad G1 reading; one refresh per run; the `drain` tool. Design: [docs/execute.md](execute.md) | Dry-run by default; dry-run gets no `Writer` |
| 5 | telemetry | Ten `temporal_dlq_` metrics, JSON logs with a field allowlist. Design: [docs/operate.md](operate.md#telemetry) | Closed label sets, no IDs |
| 6 | deploy | Image, binaries, Helm chart, five example Prometheus alert rules. Design: [docs/operate.md](operate.md#deploy) | One replica, no Kubernetes API access |
| 7 | runbooks | Drain a backlog, each escalation, a long hold, lane down, purge via tdbg. Design: [docs/operate.md](operate.md#runbooks) | Purge is a person running tdbg, never this binary |
| 8 | e2e | Temporal v1.30 to v1.33 on Docker Compose, one container per service; Postgres, and Cassandra with Postgres visibility; 14 scenarios, no failpoints. Design: [docs/operate.md](operate.md#e2e) | Proves act before any real cluster sees a write |

Decision diagrams: [docs/diagrams.md](diagrams.md). Review history: [docs/review.md](review.md).

## Repo layout

```
cmd/temporal-dlq-redriver/     run | plan | drain
internal/admin/       Reader, Writer, interceptor, error redaction
internal/lane/        read, decide, act: one package around a pure Decide
internal/telemetry/   metrics, logger
deploy/chart/         Helm chart
deploy/alerts/        example Prometheus rules
scripts/              third-party notices
test/e2e/             harness, Docker Compose
examples/demo/        one parked task, redriven, in one command
```

## Product modes

Every adopter starts with a backlog, so drain and the age exemptions are product features, not migration aids.

| Mode | What it does |
|---|---|
| dry-run (default) | Reads, decides, logs and exports the plan. No `Writer` |
| drain | A person runs `temporal-dlq-redriver drain --category N --through ID` in the foreground: plan first, `--write` to merge |
| auto | The lane merges fresh and age-exempt rows, refreshes runs that park again, and escalates the rest |

## Decided

- **25 Nov 2026.** A standalone repo for the code, image, chart and e2e harness.
- **26 Nov 2026.** One long-running process per cluster, not a CronJob.
- **27 Nov 2026.** Go, importing only the proto packages of `go.temporal.io/server`, pinned at v1.30.8 (owner approved the direct dependency).
- **27 Nov 2026.** Merge jobs of at most 500 rows with server BatchSize 25, so a batch's sequential AddTasks fit the 15 s activity timeout even where G1 trips ([docs/execute.md](execute.md#e1-a-job-is-at-most-500-rows-batchsize-25)).
- **27 Nov 2026.** One 30 s tick. The owner rejected a fast tick to keep the loop simple.
- **27 Nov 2026.** "No refresh on a scaled-to-zero pool" means the matching service, not a worker pool. A park counts as a repeat only within 24 h after our action.
- **30 Nov 2026.** G3 is "matching has members" in DescribeCluster's ring, replacing a Kubernetes readiness read.
- **30 Nov 2026.** Adopt the simplified in-memory design: Temporal already holds drain progress (min ID), the running job (MergeDLQTasks returns it) and row age (the task's visibility_time). Superseded: the Lease, the state and heartbeat ConfigMaps, HMAC fingerprints, write-ahead intents and the 5 s tick, along with the person request queue and the Kubernetes guard reads.
- **30 Nov 2026.** Keep the age exemptions in the auto lane: visibility rows and timer `DELETE_HISTORY_EVENT` rows merge at any age.
- **30 Nov 2026.** The project is open source and generic; any self-hosted cluster is one deployment of it. Licence Apache-2.0 at first (v0.1.0 shipped under it); the image and binaries also carry third-party notices, including the MIT licences of `go.temporal.io/server` and `go.temporal.io/api`.
- **30 Nov 2026.** Every component is built test-first: unit tests on every PR, the e2e matrix nightly and before every release. Releases publish a multi-arch image, `temporal-dlq-redriver` binaries for linux and darwin, and the chart as an OCI artifact, and state the tested server range ([docs/operate.md](operate.md#release)).
- **30 Nov 2026.** Pre-implementation review applied: job ownership by a pre-check instead of the max, GetNamespace for deleted namespaces, per-queue repeat memory, per-queue read holds, a fifth alert ([docs/review.md](review.md#pre-implementation-review-30-nov-2026)).
- **30 Nov 2026.** Name `temporal-dlq-redriver`, repo `github.com/tczhao/temporal-dlq-redriver`, image `ghcr.io/tczhao/temporal-dlq-redriver`. Metric names keep the shorter `temporal_dlq_` prefix.
- **1 Dec 2026.** Licence changed to MIT, copyright "the temporal-dlq-redriver authors". v0.1.0 was released under Apache-2.0; later releases are MIT.
- **17 Dec 2026.** Server v1.31 and v1.32 join v1.30 in the tested range, each with its own e2e legs. The proto packages stay pinned at v1.30.8: the newer ones only add fields ([docs/operate.md](operate.md#server-131-and-132)).
- **2 Jan 2027.** Server v1.33 joins the tested range, with its own e2e legs ([docs/operate.md](operate.md#server-133)).
- **2 Jan 2027.** Dependabot opens one pull request a week per ecosystem, merged without a person if e2e and CI pass, and a weekly check reports Temporal releases missing from the e2e matrix ([docs/operate.md](operate.md#release)).

## Open

- Trademark check on "Temporal" in the name before the repo goes public.
- Whether to ask the Temporal maintainers to take it upstream.
- The lowest supported server minor: the first with the DLQ job APIs. Unverified.
- Passive (standby) namespaces: whether their parked tasks merge the same way. Unverified.
- The server's park counter is `dlq_writes` or `dlq_writes_total` depending on the metrics reporter. Unverified; the example alert documents both.

## Out of scope

- Fixing the cause (a slow database, a crashing matching service).
- Purge as code.
- Hangs that never reach the DLQ.
- Temporal Cloud.
- Merging replication, cross-cluster or outbound queues: they are reported and escalated only.

## Build later, only if data shows it's needed

- Bypass refresh for fresh runs behind an old front.
- A Lease for a single writer.
- Persisted repeat memory.
- Range refresh.
- An egress NetworkPolicy.
- A per-shape circuit breaker.
- HMAC fingerprints.
