# Design reviews

Independent reviews of the design, newest last. Each round read the docs against Temporal v1.30.4 source and reported findings; the owner decided what changed.

## Earlier rounds, 26 to 27 Nov 2026

Two reviewers covered availability, reliability and integrity, and performance, scalability and cost. Most of their fixes targeted machinery that the 30 Nov simplification later removed. These findings still shape the design:

| ID | Finding | Where it lives now |
|---|---|---|
| P2 | Server BatchSize 100 times out above about 150 ms per AddTasks and retries whole batches, while DeepHealthCheck still reads SERVING | BatchSize 25 ([execute.md](execute.md) E1) |
| P1 | A merge's real database load is the re-added tasks loading mutable state in parallel; merged retention-cleanup timers each run a full delete | One job at a time, the quiet window, cleanup paced at 100 rows per 5 min |
| P3 | Every merge job is itself a system workflow that needs matching | G3 applies to every merge ([policy.md](policy.md)) |
| A2 | DescribeDLQJob needs the worker service; with it down, a job stalls and runs late | G4 worker guard; cancel at the deadline without Describe |
| A5 | Point-in-time guards can pass between flaps of an outage | Guards must stay clean for the whole 10 min quiet window |
| A6 | Repeat counters that never decay escalate unrelated parks months apart | A park counts as a repeat only within 24 h of our action |
| A7 | A refreshed run's leftover rows age into `old` and block | A run we refreshed that hasn't parked since merges at any age |
| A9 | Access errors on writes spend per-run budgets | Lane-wide `access` hold |
| A11 | Merged past-due timers get visibility_time = now (`task_key_generator.go:76-94`) | Repeats are caught by the repeat rule, not by age |

## Simplification and open source, 30 Nov 2026

An independent simplification review asked which of the 27 Nov machinery the lane needs at hundreds of parks a day. Most of it isn't needed: Temporal already holds the facts that matter. Drain progress is the queue's min ID. The running job comes back from MergeDLQTasks, because the SDK returns the running run on "already started" (SDK `internal/internal_workflow_client.go:1792`). Row age is the task's own visibility_time, because the DLQ writer enqueues the task unchanged (`service/history/queues/dlq_writer.go:89-95`) and visibility_time is the task's creation or due time (`service/history/shard/task_key_generator.go:64-96`). The owner adopted the simplified design, and the component docs were rewritten to it on 30 Nov 2026.

### Before and after

| Measure | 27 Nov design | 30 Nov design |
|---|---|---|
| Lifecycle states | 17 | 4 (queue and run lifecycles each have 4) |
| Hold reasons | 16 | 7 |
| Escalation reasons | 9 | 4 |
| Alerts | 7 | 4 |
| Outcome kinds | 14 | 3 |
| Persisted fields | about 50 | 0 |
| Kubernetes objects | 11 plus a Secret | about 4 |
| e2e scenarios / failpoints | 20 / 6 | about 12 / 0 |

### What was cut, and why

| Cut | Why it isn't needed |
|---|---|
| State and heartbeat ConfigMaps, the ledger, persist cadence, conflict merging, reset and unreadable-state paths | Temporal holds drain progress, the running job and row age; everything else is re-derived after a restart |
| The Lease | One replica. The server's one-job-per-queue rule bounds a second instance to a second queue, and refresh is idempotent |
| HMAC fingerprints and their secret | Nothing is persisted, so raw IDs never leave memory |
| Write-ahead intents and the crash-recovery table | MergeDLQTasks returns a surviving job; a lost refresh outcome costs at most one cycle |
| Checkpoints, park windows, EarliestDue, the watermark, baseline, origin, the token builder | Row age comes from visibility_time; backlog is simply old rows; reads use the server's own page tokens |
| A 5 s tick while work is open | The owner rejected it; the merge wait is a blocking wait inside one action |
| A person request queue through exec, and range refresh | `drain` runs in the foreground; tdbg `workflow refresh-tasks` covers the occasional run |
| Bypass refresh | An accepted risk: rows behind an old front wait for a person |
| Kubernetes Deployment reads, the Role, GetSystemInfo | DescribeCluster gives ring membership, `cluster_name` and `server_version` |
| Read back-off and a separate admin-slow mark | One rule: no admin read that failed or took over 1 s in the last 10 min |
| Nine escalation reasons | `old`, `repeat`, `merge-failed`, `odd` |
| Failpoint kill tests | The windows they targeted are gone; one kill-during-a-job test remains |

### The owner's decisions

1. Adopt the simplified in-memory design.
2. Keep the age exemptions in the auto lane: visibility rows and timer `DELETE_HISTORY_EVENT` rows merge at any age.
3. The project is open source and generic, licensed Apache-2.0.

Still open: the project name, pending a trademark check, and whether to ask the Temporal maintainers to take it upstream.

### Accepted risks

| Risk | Likelihood at hundreds of parks a day |
|---|---|
| After a restart, a run that keeps re-parking gets one extra merge cycle | Low: needs a restart within 24 h of a merge whose run re-parks |
| Two instances during a node partition can run jobs on two queues at once | Rare: needs a partition while two queues have work |
| Fresh rows behind an old front wait for a person: no bypass refresh | Common until a cluster's backlog is drained; afterwards only after outages over about 6 h |
| A restart while the worker is down leaves the last job to finish late, once the worker returns | Rare: needs both at once |

### Applied differently from the simplification spec

| Spec | Applied | Why |
|---|---|---|
| Read guards only once a queue is quiet 10 min | Read them through the quiet window too | Read only at its end, the 10 min stability rule has no readings to judge; the cost is about 40 calls per fresh park, one primary-key read in each DescribeCluster |
| Repeat map: run to {merged or refreshed, at} | Adds the queue's last ID at the action, and a `refresh failed` kind | Without the last ID, a run's rows that were already behind our job's max look like re-parks. With one attempt per run, a failed refresh has to stop the walk |
| A job left over from before a restart is foreign | Foreign unless it carries the same max, which is adopted | Nothing distinguishes a same-max job; adopting it is harmless |
| (silent) | A job whose first Describe never answers: no cancel, `failed`, notBefore +5 min | Ownership unknown, so never cancel |
| `rows`, `oldest_age_seconds` without labels | `task_category` on both | Alert 1 joins the lane's rows with the server's `dlq_writes` per category |
| (silent) | `--token-file` with `--insecure` is refused | A bearer token never travels in plaintext |
| Scope: source and target are both `cluster_name` | Matched by exact queue name | ListQueues returns names only; names can't be split safely |

## Pre-implementation review, 30 Nov 2026

Verdict: the shape holds; 16 fixes close gaps in repeat memory, job ownership, reads, alerts and the e2e harness, and all are applied to the docs.

IDs R1 to R16 are review findings, not the repeat rules R1 to R6 in [policy.md](policy.md#repeats).

| ID | Severity | Finding | Change made |
|---|---|---|---|
| R1 | High | A merge `ok` rewrote a refreshed run's entry, so the run could loop merge, refresh, merge | A merge `ok` adds `{merged}` only for runs with no live entry; a live entry's `At` and `Last` never move |
| R2 | High | Message IDs are a separate sequence per queue (`common/persistence/sql/queue_v2.go:62-77`, `common/persistence/cassandra/queue_v2_store.go:111-131`), so one `Last` misjudged re-parks in other categories | Entry is `{Kind, At, Last[category], OldestDue}`, `Last` snapshotted for every in-scope queue; the re-parked row's category picks refresh or `repeat`; a refreshed run's rows are exempt in every category |
| R3 | High | A deleted namespace fails AddTasks NotFound (`service/history/shard/context_impl.go:860-864`), non-retryable in the job (`service/worker/dlq/workflow.go:415-425`), and refresh NotFound (`service/frontend/admin_handler.go:1555-1558`) looked like "run gone" | GetNamespace (`admin_handler.go:2003`) is the ninth method, in `Reader`; called per distinct namespace in a range just read (the front read included), cached for the tick; not found is `odd`; refresh NotFound means "gone" only when the namespace exists; the `merge-failed` runbook checks for such rows |
| R4 | High | tdbg merge defaults its max to the queue's last ID (`tools/tdbg/dlq_v2_service.go:241-262`), so an equal max did not mean ours, and the lane could cancel a person's job | A DescribeDLQJob pre-check on the queue's latest job (`admin_handler.go:2143-2150, 2336-2347`; `request_response.proto:466-469`): RUNNING is foreign, otherwise the run we start is ours. "Adopt" is gone. DescribeDLQJob returns no run ID (`request_response.proto:491-505`), so the pre-check cannot compare run IDs; a job started in the gap between the two calls is an accepted risk. A pre-check error is `failed` |
| R5 | Medium | Oldest front first let an exempt backlog starve fresh transfer rows | Candidate order: a run to refresh, then non-exempt fronts, then exempt fronts, oldest first; a held or idle queue passes the turn within the tick |
| R6 | Medium | Any cleanup row in the read range capped the job at 100 rows and set `Cleanup` | The job stops before the 101st cleanup row, at most 500 rows read; `Cleanup` only if `[Min, Max]` holds one; 5 min after every outcome of such a job |
| R7 | Medium | Guard readings could go stale during a long job wait, and the slow-read rule counted the job query | Guards every tick while a front is fresh or exempt and every 30 s in a wait; a bad G1 reading cancels our job; no reading for 2 ticks is unknown; only `Reader` calls count toward 1 s |
| R8 | High | One unreadable queue (`common/persistence/history_task_queue_manager.go:128-133`, `service/history/api/getdlqtasks/api.go:40-46`) held every lane action | New hold `read` on that queue only; three failures in a row at one min escalate it `odd` |
| R9 | Medium | A hold other than `quiet` could last for days with no alert | Alert 5, `max by (reason) (temporal_dlq_holds{reason!="quiet"}) == 1` for 1 h, with a runbook; `info{mode}` reports the configured mode |
| R10 | Medium | A merged row gets a new visibility_time, so a run already late could still be refreshed | Entries keep `OldestDue`; R2 refreshes only while it is under the cutoff, otherwise `old`. A restart can give a run one extra merge and one extra refresh |
| R11 | Low | The deadline ignored a late first Describe and an ambiguous cancel | Deadline 5 min after the later of StartTime and our first successful Describe; `Canceled=false` with Describe failing is `ok` if min passed `Max`, else `failed` |
| R12 | Medium | The `Decide` contract was one queue and one plan | `Decide` takes every in-scope queue and returns at most one action plus escalations and holds per queue; a cached front alone yields `candidate`, never a merge |
| R13 | Medium | Drain could merge odd rows and rows that parked during it, and adopted same-max jobs | `Max = min(through, Last, the 500th row read)`; stops at odd rows and reports them; waits out foreign jobs without a failure; plan read at most 10 pages of 100; `--through` clamped to the last ID at start |
| R14 | Medium | The e2e harness assumed a Cassandra visibility store, timing-based parks and a 10 min window | Postgres visibility on the Cassandra leg; one container per service with `--service`; schema tools and namespace registration; `disableInitialHostLookup` (`common/config/config.go:375-376`); planted rows and `docker pause`; dry-run lane for scenario 1; scenarios 13 and 14 |
| R15 | Low | Releases shipped only an image | Binaries for linux and darwin, amd64 and arm64, with checksums; the chart as an OCI artifact; the tested server range per release; Go 1.25.8 or later (`go.mod:3`); `go.temporal.io/api` in the notices |
| R16 | Low | Nits | `result` values listed once; alert 1 limited to in-scope categories; `--repeat-window`, `--slow-read` and `--poll` flags, other counts listed as constants; jobs capped by rows read, since Cassandra deletes before advancing min (`common/persistence/cassandra/queue_v2_store.go:285-296`); tdbg's batch flag is `--pagesize` (`tools/tdbg/flags.go:25`) |

The 18 missing `Decide` table-test rows went into [policy.md](policy.md#tests-in-tdd-order), in TDD order. One expected output differs from the review's: a single cleanup row at `Min + 400` gives `Max = Min + 499` with `Cleanup` set, as R6 reads; `Max = Min + 399` with no `Cleanup` holds when the walk stops at `Min + 400`.

Counts after: 9 admin methods, 8 hold reasons, 4 escalation reasons, 5 alerts, 4 `result` values, 8 metrics, 14 e2e scenarios.

Still unverified:

- v1.30.8 itself: every citation is from v1.30.4 source.
- The exported name of the server's park counter, `dlq_writes` or `dlq_writes_total`.
- The time to park on a real cluster.
- Whether passive namespaces' parked tasks merge the same way.
- How long ring membership lags after a crash.
- Whether the Cassandra driver still bypasses toxiproxy with `disableInitialHostLookup` set.
- Whether the worker's AddTasks calls pass a custom authorizer.
