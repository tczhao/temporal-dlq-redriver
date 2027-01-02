# flow

End-to-end flow for [plan.md](plan.md): one tick, the state kept in memory, lifecycles, invariants, failure modes, restart and the admin client. Components: [inspect.md](inspect.md) (read), [policy.md](policy.md) (decide), [execute.md](execute.md) (act), [operate.md](operate.md).

Server facts are from Temporal v1.30.4 source, paths relative to `go.temporal.io/server@v1.30.4`. SDK paths are `go.temporal.io/sdk@v1.38.0`, the version that server pins. The lane pins v1.30.8; re-checking the cited paths there is part of the e2e run.

## TL;DR

Every 30 s one tick reads the DLQ, runs a pure `Decide`, and takes at most one action: a merge job it waits for inside the tick, or one refresh. Everything the lane remembers lives in memory and is re-derived from Temporal after a restart: drain progress is the queue's min ID, a running job is found by describing the queue's latest job, and row age is the task's own visibility_time. Fresh rows merge from the front, a run that parks again gets one refresh, and old or odd rows go to a person.

## Shape

| Package | Owns | Never |
|---|---|---|
| `internal/admin` | gRPC to the frontend; `Reader` and `Writer`; the method allowlist interceptor; error redaction | PurgeDLQTasks, PurgeDLQMessages, AddTasks, or any method outside the allowlist |
| `internal/lane` | read (every periodic call), `Decide` (pure), act (merge, wait, cancel, refresh), the in-memory state, the version gate | IDs in logs or metrics |
| `internal/telemetry` | metrics and the field-allowlist logger | labels outside closed sets |
| `cmd/temporal-dlq-redriver` | `run` (the loop), `plan` (one read-only pass, printed), `drain` (a person's foreground merge, [execute.md](execute.md#drain)) | |

`plan` has no history, so holds that need one (quiet window, startup) show as holds.

## One tick

```
 lane                                       frontend and history                       when
  │ ListQueues, page 100 ─────────────────────► 1 + Q primary-key lookups (SQL)          every tick
  │ per in-scope queue whose min changed or whose last read failed:
  │   GetDLQTasks from min, 1 row ────────────► 1 row                                    on change
  │   GetNamespace by ID ─────────────────────► 1 primary-key read                       on change
  │ Decide on the cached fronts: escalate odd or old non-exempt fronts
  │ if any front is fresh or exempt:
  │   DeepHealthCheck ────────────────────────► fan-out to history hosts, no DB
  │   DescribeCluster ────────────────────────► membership from memory, 1 primary-key read
  │ for each candidate in order, until one yields an action:
  │   GetDLQTasks, first 500 rows ────────────► up to 5 pages of 100, server tokens
  │   GetNamespace per new namespace ─────────► 1 primary-key read each, cached for the tick
  │   Decide ──► merge | refresh | hold or nothing: next candidate
  │   merge:   DescribeDLQJob, latest run ────► pre-check: a running job is foreign
  │            MergeDLQTasks, BatchSize 25 ───► starts our job
  │            DescribeDLQJob every 5 s ──────► until done, or the deadline
  │            guards every 30 s ─────────────► a bad G1 reading cancels
  │            CancelDLQJob at the deadline ──► terminate, no worker needed
  │   refresh: RefreshWorkflowTasks ──────────► synchronous
  │ publish metrics
```

| # | Step | Temporal calls | Runs when |
|---|---|---|---|
| 1 | Probe | 1 ListQueues | every tick |
| 2 | Front read | 1 GetDLQTasks of 1 row and 1 GetNamespace per queue | that queue's min changed, or its last read failed |
| 3 | Guards | 1 DeepHealthCheck, 1 DescribeCluster | any front is fresh or exempt ([inspect.md](inspect.md#cost-rules)) |
| 4 | Range read | up to 5 GetDLQTasks and 1 GetNamespace per distinct namespace, per candidate tried | a candidate that is not held |
| 5 | Decide | 0 | |
| 6 | Act | 1 pre-check DescribeDLQJob, 1 MergeDLQTasks, 1 DescribeDLQJob per 5 s, guards per 30 s, 1 CancelDLQJob at the deadline; or 1 RefreshWorkflowTasks | the plan has an action and the mode is auto |
| 7 | Publish | 0 | every tick |

The wait in step 6 is a blocking wait inside one action, not a second tick rate. Ticks never overlap: the next starts 30 s after the previous one started, or at once if that one ran longer. At most one action per tick, so one at a time per instance. When several queues could act, a queue whose front is a run to refresh goes first, then non-exempt fronts oldest first, then age-exempt fronts oldest first; a queue that yields a hold or no action passes the turn to the next in the same tick ([policy.md](policy.md#which-queue-acts)).

## State, in memory only

| Scope | Field | After a restart |
|---|---|---|
| queue | last ID, and when it last moved (quiet window) | from the first ListQueues; "moved" starts when the lane starts, at the first DescribeCluster that answers ([F6](#f6-a-lane-started-during-a-frontend-outage-waits)) |
| queue | min ID | ListQueues |
| queue | cached front: visibility_time, task type, run, odd | one GetDLQTasks and one GetNamespace |
| queue | merge failures, and the failed job's max | 0 |
| queue | read failures in a row at the current min | 0 |
| queue | notBefore, and the end of the cleanup pause | none |
| guard | time of the last reading, of the last bad or unknown one, and of the first in the current run of ticks that read them | unread; `startup` holds lane actions for one quiet window from the lane's start ([F6](#f6-a-lane-started-during-a-frontend-outage-waits)) |
| lane | time of the last `Reader` call that took over 1 s, or failed other than GetDLQTasks or GetNamespace | none |
| run | repeat map: run to {merged, refreshed or refresh failed, at, each in-scope queue's last ID then, oldest visibility_time}, dropped after 24 h | lost: an accepted risk |
| lane | running job: token, max ID, deadline | the next pre-check on that queue sees the job running |

Temporal holds the facts that matter. Drain progress is the queue's min ID. A running job is found by DescribeDLQJob on the queue's latest job ([execute.md](execute.md#ownership)). Row age is the task's own visibility_time ([inspect.md](inspect.md#row-age)).

Raw namespace, workflow and run IDs exist only in this memory, as repeat-map keys and in the rows of the current tick. Nothing is persisted, and no ID reaches a log line, a metric or an error.

## Lifecycle of a queue

```
 idle ──rows appear──► waiting ──quiet, guards stable──► merging ──ok, queue empty──► idle
                        ▲  ▲ │                              │
                        │  │ │                              │ ok with rows left, or 1st failure
                        │  └─┼──────────────────────────────┘
                        │    │ front old, odd or repeat; 2nd failure in a row; 3rd read failure
                        │    ▼
                        └── blocked, until the front rows leave the DLQ (drain, purge)
```

| From | To | Trigger |
|---|---|---|
| idle | waiting | ListQueues shows rows |
| waiting | merging | front fresh or exempt, quiet 10 min, guards stable, past notBefore and the cleanup pause, Decide plans a merge |
| merging | idle or waiting | job ok; the next ListQueues shows the new min |
| merging | waiting | job failed or cancelled, first in a row |
| waiting or merging | blocked | the walk stops at the front (`old`, `odd`, `repeat`), a second failure in a row (`merge-failed`), or a third read failure in a row at one min (`odd`) |
| blocked | waiting or idle | the front rows leave the DLQ. `merge-failed` also clears once min passes the failed job's max; an unreadable queue once a read succeeds |

Blocked is the only escalated state. It clears itself when the rows leave; there is no acknowledgement.

## Lifecycle of a run

```
 parked ──merge covers its rows──► merged ──parks again in transfer or timer──► refreshed ──parks again──► escalated: repeat
   │                                  │                                          │
   │ front: old or odd                │ parks again in visibility: repeat;       │ refresh failed
   ▼                                  ▼ in transfer or timer, already late: old   ▼
 escalated: old or odd             escalated: repeat or old                   escalated: repeat
```

| State | Meaning | Next |
|---|---|---|
| parked | Rows in the DLQ, not acted on | merged; escalated `old` or `odd` when it reaches the front |
| merged | Our merge covered its rows while it had no live entry, or got through them before it failed or was cancelled; in the repeat map for 24 h. A later merge of its rows leaves the entry as it is | done; refreshed (parks again in transfer or timer); escalated `repeat` (parks again in visibility) or `old` (parks again with its oldest visibility_time past the cutoff) |
| refreshed | One RefreshWorkflowTasks returned ok, or NotFound while its namespace exists (the run is gone). Its rows that predate the refresh merge at any age, in every category | done; escalated `repeat` (parks again within 24 h) |
| escalated | A person decides | leaves when its rows leave the DLQ |

"Parks again" means a row in a queue with a message ID above that queue's last ID at the time of our action, within 24 h of it. Message IDs grow per queue ([execute.md](execute.md#size)), so the entry keeps each in-scope queue's last ID, and a row above it parked after the action.

## Invariants

| # | Invariant | Enforced in |
|---|---|---|
| I1 | Never purge | `internal/admin` has no PurgeDLQTasks, PurgeDLQMessages or AddTasks symbol (source-scan test); the interceptor rejects any method outside the allowlist constant |
| I2 | No namespace, workflow or run IDs leave the process | errors leave admin as method and code; the logger keeps an allowlist of fields; metric labels come from closed sets; tests grep every sink |
| I3 | Dry-run writes nothing | dry-run, `plan` and `drain` without `--write` get no `Writer` |
| I4 | At most one action at a time per instance | the tick is sequential. Server side, one DLQ job per queue: workflow ID `manage-dlq-tasks-<queue>` (`service/frontend/admin_handler.go:2336-2347`) |
| I5 | Never merge past an odd, old non-exempt or repeat row, and never merge an out-of-scope queue | the `Decide` walk; the scope check ([inspect.md](inspect.md#scope)) |
| I6 | No action on a bad or unknown guard; no lane action unless guards and `Reader` calls were clean for 10 min | `Decide` |
| I7 | A merge job covers at most 500 rows read and 100 cleanup rows, and is cancelled at its 5 min deadline or on a bad G1 reading; a job that is not ours is never cancelled | `Decide` caps the max; act owns the pre-check and the wait ([execute.md](execute.md#ownership)) |
| I8 | No writes against an untested server version | the version gate forces dry-run |

## Failure modes

| Down or broken | What happens | Recovery |
|---|---|---|
| Lane process | No detection, no action. Rows stay durable in the DLQ, and the server's `dlq_writes` still feeds alert 1 | Restart re-derives everything; the first action comes after a full quiet window. Alert 4 about a minute after the target goes down or away, or about 16 min after the last good probe while the process runs but cannot probe: 900 s, then `for: 1m` |
| Frontend | Every call fails; no good probe. A lane started during the outage serves `/metrics` and asks DescribeCluster once a tick until it answers ([F6](#f6-a-lane-started-during-a-frontend-outage-waits)) | Alert 4 about 16 min after the last good probe. A lane started during the outage has none, so its probe timestamp is 0 and alert 4 fires about a minute after its first scrape. It reports no `temporal_dlq_rows`, so alert 1 still fires from the server's counter. Its quiet window starts when DescribeCluster answers |
| History unhealthy, database slow | G1 trips at 500 ms average persistence latency; any `Reader` call that takes over 1 s, or fails other than GetDLQTasks or GetNamespace, holds lane actions for 10 min; a failed GetDLQTasks or GetNamespace holds its queue `read` ([inspect.md](inspect.md#the-read-step)); a bad G1 reading during our job cancels it; parks continue | Resumes once readings are clean for 10 min and the queue is quiet |
| Matching down | G3 holds every merge and refresh: the merge job is itself a system workflow (`admin_handler.go:2113-2117`) | Resumes as above |
| Worker service down | G4 holds new merges. A running job stalls, and DescribeDLQJob fails because it runs a workflow query (`admin_handler.go:2143-2194`) | At the deadline CancelDLQJob terminates the job with no worker (`admin_handler.go:2196-2215`). Two failures in a row escalate `merge-failed` |
| Job terminated mid-batch | Rows re-enqueued but not yet deleted stay in the DLQ; the next merge re-adds them | History tasks are at-least-once; duplicates are dropped or rejected ([execute.md](execute.md#what-the-server-gives-us)) |
| A person's tdbg merge or purge on the same queue | Our pre-check sees it RUNNING, even a tdbg merge whose default max equals ours | Foreign: wait it out with notBefore +5 min, never cancel |
| A namespace deleted with rows still parked | AddTasks fails NotFound, which fails any job that covers those rows ([inspect.md](inspect.md#what-the-server-gives-us)) | GetNamespace marks the rows `odd` before any merge; a person purges them |
| A queue that can't be read | GetDLQTasks fails, for example on an undecodable row, or GetNamespace fails for a row it returned | Hold `read` on that queue only; three failures in a row at one min escalate it `odd` |
| A write denied: PermissionDenied, Unauthenticated, Unimplemented | Hold `access` for one quiet window from the latest denial, then try the next write; counted in `temporal_dlq_admin_errors_total` | Fix the credentials or authorizer; no restart needed |
| Server version outside the tested range | Hold `version`: dry-run | Upgrade the lane, or `--allow-untested-version` |
| Two instances | Each can run a job on a different queue; the server allows one job per queue, and refresh is idempotent | An accepted risk, below |
| Metrics backend | No alerts; the lane is unaffected | |

## Restart

Everything is re-derived. The lane starts when DescribeCluster first answers, which for a lane that waited for the frontend comes after the process starts ([F6](#f6-a-lane-started-during-a-frontend-outage-waits)). It holds lane actions `startup` for a full quiet window after that, and every queue's quiet window starts then too. Guards start unread, so a guard hold after a start means a bad or missing reading ([policy.md](policy.md#p10-a-start-holds-startup-not-the-guards)). A job still running is seen by the next pre-check on that queue and waited out as foreign; it is never cancelled ([execute.md](execute.md#ownership)). SIGTERM: no new action; a running job keeps running server-side.

## Accepted risks

| Risk | Likelihood at hundreds of parks a day | Cost |
|---|---|---|
| After a restart, a run that keeps re-parking can get one extra merge and one extra refresh | Low: needs a restart within 24 h of a merge whose run re-parks; restarts are rollouts | Up to two more park cycles for that run, about 76 min each at the default 70 attempts |
| Two instances during a node partition can run jobs on two queues at once | Rare: needs a partition while two queues have work | Two jobs' load at once; never two on one queue |
| Fresh rows behind an old front wait for a person: no bypass refresh | Common during adoption, until the backlog is drained; afterwards only after an outage over about 6 h | Those runs hang until a person drains; alerts 1 and 2 fire |
| A restart while the worker is down leaves the last job to finish late, once the worker returns | Rare: needs both at once | Those rows re-deliver late |
| A job someone starts between our pre-check and our MergeDLQTasks is taken for ours | Rare: the gap is one round trip | That job may be cancelled at our deadline; its rows stay in the DLQ |

## Admin client

The only package that imports `go.temporal.io/server`, and only its proto packages, pinned at v1.30.8. One gRPC connection to the frontend ([operate.md](operate.md#connection)).

| Interface | Methods | Used by |
|---|---|---|
| `Reader` | ListQueues, GetDLQTasks, GetNamespace, DeepHealthCheck, DescribeCluster | read; `plan`; `drain` |
| `Writer` | MergeDLQTasks, DescribeDLQJob, CancelDLQJob, RefreshWorkflowTasks | act in auto; `drain --write` |

- **No purge, no AddTasks.** No PurgeDLQTasks, PurgeDLQMessages or AddTasks symbol, enforced by a source-scan test. The merge job's AddTasks calls are made by the server's own worker (`service/worker/fx.go:51-63`, `service/worker/dlq/workflow.go:394-410`), never by the lane.
- **Allowlist interceptor.** A gRPC client interceptor rejects any method outside a constant list of the nine full method names (`api/adminservice/v1/service_grpc.pb.go:40-62`). A test checks the constant equals what `Reader` and `Writer` wrap.
- **Error redaction.** Every error leaves the package as `{Method, Code}`; the server's message is dropped because it can carry workflow and run IDs (`common/persistence/sql/execution.go:222`).
- **Version gate.** DescribeCluster returns `server_version`, a build constant (`service/frontend/admin_handler.go:1075`). The admin client only passes it on; the gate is in `internal/lane`. The tested range, v1.30.x to v1.33.x, is `testedMinors` (`internal/lane/tick.go:18`), matched by `supported` in the same file; an unknown version forces dry-run unless `--allow-untested-version`: every write holds `version` (`internal/lane/decide.go:212`). The gate judges the latest `server_version` from every DescribeCluster: the one `options` in `cmd/temporal-dlq-redriver/main.go` makes at start, and each guard read (`readGuards` in `internal/lane/tick.go`), so a server upgraded under a running lane holds its next write without a restart. The DLQ job workflow and task blobs are server internals, so a version change fails closed. So are the job's workflow-ID format (`admin_handler.go:2336-2347`) and the `DLQJobToken` proto the pre-check builds (`proto/internal/temporal/server/api/adminservice/v1/request_response.proto:466-469`, marked internal-only); the version gate and the CI matrix cover both.
- **Deadlines.** Reads 5 s, writes 10 s.

## Decisions

### F1. State in memory, re-derived from Temporal

| Option | Cost |
|---|---|
| **In memory, re-derived after a restart (chosen 30 Nov 2026)** | A restart forgets the repeat map, so a re-parking run can get one extra merge and one extra refresh |
| Persisted state document with a write-ahead record per action | About 50 persisted fields, Kubernetes API access and RBAC, conflict merging, reset and unreadable-state paths, and a secret for keyed hashes |

**Would change if** restarts or re-park rates make the extra cycles show up in escalations; then persist the repeat map only (build later).

### F2. One instance per cluster, no single-writer lock

| Option | Cost |
|---|---|
| **One replica, Recreate rollout (chosen)** | A second instance during a node partition can run a second job, on a different queue |
| A Lease held by the instance that acts | Kubernetes API access, renewals, and an idle-standby path, to stop a rare and bounded overlap |

The server allows one job per queue, and refresh is idempotent. **Would change if** two-instance overlaps show up in practice.

### F3. One 30 s tick, the job waited for inside it

| Option | Cost |
|---|---|
| **One 30 s tick; a merge blocks the tick until done or its deadline (chosen)** | The tick stalls about 5 min on a stuck job, just under 10 if its first successful Describe comes late; lane merges top out near 500 rows per tick |
| A fast tick while a job runs | Owner rejected it: two cadences to reason about |
| A step function polling the job across ticks | Job state carried between ticks, plus restart paths for it |

Backlogs drain through `drain`, which runs jobs back to back. **Would change if** fresh parks routinely exceed 500 rows a tick.

### F4. Unknown server versions fail closed to dry-run

| Option | Cost |
|---|---|
| **Writes only inside a CI-tested range; `--allow-untested-version` to override (chosen)** | An upgrade outside the range stops writes until a lane release widens it |
| Warn only | A changed job workflow or task blob could merge the wrong range |

**Would change if** upgrades come often enough that the pause hurts.

### F5. Modes

| Option | Cost |
|---|---|
| **`--mode` set to `dry-run` or `auto`, default dry-run; `drain` is its own subcommand (chosen)** | Merge and refresh switch on together in auto |
| Per-action write flags | More combinations to test |

**Would change if** adopters want auto-merge long before auto-refresh.

### F6. A lane started during a frontend outage waits

`run` needs DescribeCluster before its first tick: the cluster name decides which queues are in scope ([inspect.md](inspect.md#scope)).

| Option | Cost |
|---|---|
| **Serve `/metrics`, then ask DescribeCluster once a tick until it answers (chosen 17 Dec 2026)** | A wrong address or bad credentials no longer crash-loop the pod. It stays running, and only alert 4, `temporal_dlq_admin_errors_total{method="DescribeCluster"}` and the `admin error` log line, which names the method and the code, say why. Flags and TLS files are still checked before the wait, so those mistakes still exit at once |
| Exit, and let Kubernetes restart the pod | Crash-loop backoff reaches 5 min, so the quiet window can start up to 5 min after the frontend answers, and nothing serves `/metrics` in between |
| Start the lane before DescribeCluster answers | Every tick before the answer needs a path with no scope |

`plan` and `drain` still fail at once: a person runs them and reads the error. **Would change if** a lane left waiting on a bad address or credentials goes unnoticed where a crash loop would have been seen; then exit after a number of failed ticks.

## Tests, in TDD order

Admin client:

1. Non-test code never references PurgeDLQTasks, PurgeDLQMessages or AddTasks (source scan) and imports no `go.temporal.io/server` package but the proto packages (import scan).
2. The interceptor rejects a method outside the allowlist before it leaves the process; the allowlist equals the nine wrapped methods.
3. A server error whose message carries a workflow ID comes out as `{Method, Code}` with no message.
4. Version gate, in `internal/lane`: a `server_version` outside the range makes every write hold `version`; `--allow-untested-version` lifts it.

Loop, with fakes for admin and the clock:

5. A tick with nothing changed makes exactly one ListQueues and nothing else.
6. At most one action per tick; ticks never overlap; the next starts 30 s after the previous start, or at once after an overrun.
7. Dry-run makes no `Writer` call for any plan.
8. Restart: no lane action in the first 10 min; a job left running is seen RUNNING by the pre-check and waited out, not cancelled.
9. A first candidate whose range yields a hold: the second candidate's range is read and acted on in the same tick.

## Rough numbers

| Item | Per cluster |
|---|---|
| Idle, or only old fronts waiting for a person | 1 ListQueues per tick: 120 an hour, each 1 + Q primary-key lookups on SQL (Q is the number of DLQ queues, typically 3 to 5) |
| One fresh park, start to finish | 1 front read and 1 GetNamespace; 2 guard calls per tick through the quiet window (about 40); up to 5 range pages and a GetNamespace per distinct namespace; 1 pre-check DescribeDLQJob, 1 MergeDLQTasks, a DescribeDLQJob per 5 s and 2 guard calls per 30 s while the job runs |
| One 500-row merge job | about 750 to 950 sequential transactions on SQL, plus at least 4,500 mutable-state SELECTs ([execute.md](execute.md#rough-numbers)) |
| Lane merge ceiling | about 500 rows a tick, about 1,000 a minute |
| Memory | the repeat map holds at most the runs acted on in 24 h: hundreds of entries at hundreds of parks a day |
