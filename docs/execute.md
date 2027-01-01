# execute

Drill-down of the act half of `internal/lane` and the `drain` subcommand (component 4 in [plan.md](plan.md)): merge, refresh, drain, outcomes and restart. Takes the plan from [policy.md](policy.md). Server facts are from Temporal v1.30.4 source, paths relative to `go.temporal.io/server@v1.30.4` unless marked SDK (`go.temporal.io/sdk@v1.38.0`, the version that server pins).

## TL;DR

A merge is a server DLQ job of at most 500 rows read at BatchSize 25. Before starting one, the lane describes the queue's latest job: a running job is foreign, waited out and never cancelled. Ours is waited for inside the tick by polling DescribeDLQJob every 5 s, and cancelled 5 min after the later of its start and our first successful Describe, or on a bad G1 reading. A refresh is one synchronous RefreshWorkflowTasks per run, attempted once. `drain` lets a person run the same merges in the foreground, re-runnable because the queue's min is its progress.

## What the server gives us

| Fact (v1.30.4) | Consequence |
|---|---|
| MergeDLQTasks starts the system workflow `manage-dlq-tasks-<queue name>` on the default worker task queue (`service/frontend/admin_handler.go:2113-2117`) and returns a token holding that workflow's ID and run ID (`admin_handler.go:2107-2141, 2336-2347`) | The token carries no customer IDs; still never logged. Every merge needs matching (G3) and the worker service (G4) |
| PurgeDLQTasks uses the same workflow ID (`admin_handler.go:2069-2105`) | A merge and a purge never run at once on one queue |
| The SDK client swallows "already started" and returns the running run (SDK `internal/internal_workflow_client.go:1792`, `internal/client.go:659-669`) | A MergeDLQTasks on a busy queue returns the running job's token, even a person's purge, so ownership is settled before the call ([Ownership](#ownership)) |
| tdbg's merge without `--last-message-id` uses the queue's last message ID as its max (`tools/tdbg/dlq_v2_service.go:241-262`) | A person's job often carries the max the lane would plan: max does not tell whose job it is |
| DescribeDLQJob decodes a `DLQJobToken{WorkflowId, RunId}` and describes that workflow; an empty run ID means its latest run (`admin_handler.go:2143-2150`; token proto `proto/internal/temporal/server/api/adminservice/v1/request_response.proto:466-469`, marked internal-only). The response carries no run ID (`request_response.proto:491-505`) | The lane can describe a queue's latest job before starting one, with a token it builds from the queue name |
| The job reads from the queue's min, keeps rows with ID up to MaxMessageID, re-enqueues them, then range-deletes up to that batch's max. It stops on an empty page, no next page, or when the batch max equals MaxMessageID (`service/worker/dlq/workflow.go:279-346`) | Front-only. MaxMessageID must be an existing row, or the job reads on to the end of the queue |
| BatchSize defaults to 100, max 1000 (`workflow.go:147-150, 349-374`) | We set 25 explicitly (E1) |
| The read and re-enqueue activities: 15 s start-to-close, up to 10 attempts, back-off ×1.2 (`workflow.go:163-165, 187-191`). The delete step: 5 min start-to-close (`workflow.go:160-162, 318-328`) | A slow batch times out and is retried whole |
| Re-enqueue groups by shard and calls AddTasks per shard in sequence (`workflow.go:379-413`); history makes one AddHistoryTasks call per (namespace, workflow) group in sequence, max 1000 tasks a call (`service/history/api/addtasks/api.go:30-35, 114-126`) | A 25-row batch is up to 25 sequential database transactions |
| Re-enqueue happens before delete (`workflow.go:314-335`) | A crash, retry or terminate in between re-adds rows later. Merge is at-least-once |
| Duplicates are validated on execution: invalid tasks dropped (`service/history/queues/executable.go:402-427`), a second activity start rejected (`service/history/api/recordactivitytaskstarted/api.go:167-177`) | Re-delivery is safe; "activity runs exactly once" holds per attempt |
| InvalidArgument and NotFound are non-retryable in the job; everything else is retried (`workflow.go:415-425`). AddTasks looks the namespace up first, so a deleted namespace is NotFound (`service/history/shard/context_impl.go:860-864`) | A bad row, or a row of a deleted namespace, fails its job rather than being skipped. Read marks the latter `odd` first ([inspect.md](inspect.md#what-the-server-gives-us)) |
| DescribeDLQJob is DescribeWorkflowExecution plus a workflow query. It returns the operation type, state (RUNNING, COMPLETED, or FAILED for everything else), MaxMessageId, LastProcessedMessageId, MessagesProcessed and StartTime (`admin_handler.go:2143-2194`) | The query needs the worker service. A cancelled job reads as FAILED |
| CancelDLQJob describes the workflow and terminates it; `Canceled=false` if it was not running (`admin_handler.go:2196-2215`) | No graceful stop, and no worker needed |
| Range delete below the queue's min deletes nothing (`common/persistence/queue_v2_util.go:138-142`) | A job whose rows are already gone is harmless |
| RefreshWorkflowTasks takes a namespace ID and execution, is synchronous, loads mutable state, regenerates tasks and writes once (`admin_handler.go:1543-1575`, `service/history/api/refreshworkflow/api.go:14-43`, `service/history/workflow/context.go:934-957`) | Needs raw IDs, which the decoded rows hold in memory; the outcome is known when the call returns |

## Modes

| Mode | Lane actions | `Writer` |
|---|---|---|
| `dry-run` (default) | logged, not run | none |
| `auto` | run | yes |
| `drain` without `--write` | prints the plan | none |
| `drain --write` | a person's merges | yes |

## Merge

### Size

- `Max` comes from policy: the last row before the walk's stop, at most the 500th row read, and before the 101st `DELETE_HISTORY_EVENT` row.
- IDs are allocated max + 1, a separate sequence per queue, on SQL (`common/persistence/sql/queue_v2.go:62-77`) and on Cassandra (`common/persistence/cassandra/queue_v2_store.go:111-131`); MySQL shares the SQL code. Rows leave only by range delete from the front, through the same helper on both (`queue_v2_util.go:138-152`; `cassandra/queue_v2_store.go:244-300`).
- On Cassandra the delete runs before min advances (`cassandra/queue_v2_store.go:285-296`), so a failure between the two leaves min below rows already gone. The lane therefore caps a job by rows read, never by arithmetic on min: `Max` is a row the range read returned, and the job stops on it.
- `BatchSize = 25`, so a job is at most 20 server batches (E1).

### Start

First the ownership pre-check (below). Then `MergeDLQTasks{DlqKey{TaskCategory, SourceCluster: cluster_name, TargetCluster: cluster_name}, InclusiveMaxTaskMetadata{MessageId: Max}, BatchSize: 25}`, 10 s deadline.

### Ownership

Before every MergeDLQTasks, `DescribeDLQJob` with a token the lane builds: `adminservice.DLQJobToken{WorkflowId: "manage-dlq-tasks-" + <queue name>, RunId: ""}`, the queue name being the one built for scope ([inspect.md](inspect.md#scope)). That describes the queue's latest job.

| Pre-check says | Then |
|---|---|
| RUNNING, whatever its operation and max | Foreign: a person's job, a concurrent drain's, or one left from before a restart. `NotBefore = +5 min`; never cancelled; no failure counted |
| NotFound, COMPLETED or FAILED | Start our job. The run MergeDLQTasks returns is ours: the run the pre-check saw had ended, so the call starts a new one |
| Any other error | Ownership unknown: no merge, `NotBefore = +5 min`, no result and no failure counted. Only failures of our own job count toward `merge-failed`. e2e saw FailedPrecondition right after a matching restart; in a rolling restart the matching ring never empties, so G3 can't shield it, and counting it would escalate a healthy queue. A pre-check that keeps failing holds the queue `job`, which alert 5 reports after 1 h |

The pre-check needs the worker service for its query, which G4 already requires. A job someone starts in the one round trip between the pre-check and our call is taken for ours (accepted risk, [flow.md](flow.md#accepted-risks)). The workflow-ID format and the token proto are server internals, covered by the version gate and the CI matrix ([flow.md](flow.md#admin-client)).

### Wait

Poll `DescribeDLQJob(token)` every 5 s (`--poll`) and read the guards every 30 s. The deadline is 5 min (`--job-deadline`) after the later of the job's StartTime and our first successful Describe. This is a blocking wait inside one action, not a second tick rate. Skew between the lane's clock and the server's shifts the deadline by the skew, which is small next to 5 min.

Each successful Describe also reports progress: the job's rows and the rows the server has merged so far (`messages_processed`, updated after each batch of 25). Telemetry shows them as the `job_rows` and `job_merged_rows` gauges and a `job progress` log line; both clear when the job ends, whatever its outcome.

| State | Outcome |
|---|---|
| No successful Describe within 5 min of our call | No cancel: `failed`, `NotBefore = +5 min` |
| COMPLETED, `LastProcessedMessageId == Max` | `ok` |
| COMPLETED, short of `Max` | `ok`: rows vanished under the job, for example a purge |
| FAILED | `failed` |
| A bad G1 reading while RUNNING | `CancelDLQJob`, as at the deadline. `Canceled=true`: `cancelled`, but no failure counted: history's health stopped the job, not the queue, and the bad reading already restarts the 10 min stability window |
| RUNNING, or Describe failing, at the deadline | `CancelDLQJob(token, "temporal-dlq-redriver deadline")`, no Describe first. `Canceled=true`: `cancelled`. `Canceled=false`: it already ended; describe once more and take its state. If Describe still fails: `ok` when the next ListQueues shows min above `Max`, `failed` otherwise |

Termination can leave the current batch re-enqueued but not deleted; the next merge re-adds those rows, and the server drops the duplicates (`executable.go:402-427`, `recordactivitytaskstarted/api.go:167-177`).

### Outcomes

The `result` label values are listed once, in [operate.md](operate.md#what-the-lane-emits).

| Outcome | Effect |
|---|---|
| `ok` | Each run with rows in `[Min, Max]` and no live repeat entry gets `{merged, now, Last of every in-scope queue, OldestDue}`, `OldestDue` being its oldest visibility_time in the range. A live entry is never overwritten, and its `At` and `Last` never move. Failures reset to 0 |
| `failed`, `cancelled` | `Failures + 1`, `FailedMax = Max`, except a cancel on a bad G1 reading, which counts nothing. Two in a row: policy escalates `merge-failed` until min passes `FailedMax`, which resets failures. The job may have merged part of its range, and may still be running, so as each ListQueues shows min past more of its rows, their runs are remembered as after `ok`, with the `Last` the job was planned on |
| Any, with `Cleanup` | `PaceUntil = +5 min` (`--cleanup-pause`): the queue holds `pace`, not `job` |

**How success is verified.** The job reports COMPLETED up to our max, and the next ListQueues shows min past it. Whether each workflow then made progress is not observed; a run that fails again re-parks, and the repeat rules take it from there.

### Pacing

The server has no rate limit on merge. Ours:

- One action at a time per instance, at most one per tick.
- Guards are checked before every job and every 30 s during it; a bad G1 reading cancels it. A `Reader` call that takes over 1 s, or fails other than GetDLQTasks or GetNamespace, holds lane actions for 10 min; a failed GetDLQTasks or GetNamespace holds its queue `read` ([inspect.md](inspect.md#the-read-step)).
- At most 500 rows a job and at most 100 cleanup rows, a cleanup job followed by 5 min of `pace`. Lane merges move at most about 500 rows a tick; cleanup rows about 1,100 an hour.

## Refresh

| Step | Detail |
|---|---|
| Input | The run from the range read's decoded rows: namespace ID, workflow ID, run ID, in memory only |
| Call | `RefreshWorkflowTasks{NamespaceId, Execution{WorkflowId, RunId}}`, archetype empty (defaults to workflow, `admin_handler.go:2349-2360`), 10 s deadline. One attempt per run |
| OK | `{refreshed, now, Last of every in-scope queue, OldestDue carried over}` replaces the run's entry |
| NotFound | This tick's GetNamespace found the namespace, so the run is gone: recorded as refreshed, result `gone`, so its rows merge with the queue; the server drops them as invalid (`executable.go:402-427`). A missing namespace never gets here: its rows are `odd` |
| PermissionDenied, Unauthenticated, Unimplemented | Something refuses the lane, not the run. Hold `access` for one quiet window from the latest denial, then try again; counted in `temporal_dlq_admin_errors_total`; no per-run effect. The same holds for these codes from any write |
| Any other error | The one attempt is spent: `{refresh-failed, now, Last, OldestDue}`; the walk stops at the run, `repeat` |

Refresh does nothing to the DLQ: the run's rows stay and merge later at any age ([policy.md](policy.md#refresh-and-merge)).

## Drain

```
temporal-dlq-redriver drain --category <id> --through <message-id>            print the plan
temporal-dlq-redriver drain --category <id> --through <message-id> --write    merge
```

- **Foreground**, wherever the operator can reach the frontend with admin access, using the same connection flags as the lane ([operate.md](operate.md#connection)).
- **Plan first.** Without `--write` it reads at most 10 pages of 100 from min and prints, for those rows, rows per task type (odd rows counted), the front's age, the jobs it would run and how many are paced cleanup jobs. It holds no `Writer`.
- **Clamp.** `--through` above the queue's last ID is clamped to it at start, so rows that park during the drain are not merged.
- **Jobs.** Before each job drain reads the range like the lane: `Max = min(through, Last, the 500th row read)`, stopping before the 101st cleanup row and before any odd row. 500-row jobs at BatchSize 25, back to back, each with the ownership pre-check, waited for and cancelled at the deadline like the lane's. G1, G3 and G4 are checked before each job; a bad one stops the drain with its reason.
- **Odd rows.** An odd row ends the drain, reported with its message ID and task type.
- **Foreign jobs.** A running job is waited out, re-checked every 5 min, without counting a failure.
- **Cleanup pacing.** A job holding cleanup rows stops before the 101st and is followed by 5 min of `pace`, which drain sleeps out without a `waiting` line.
- **The person decided.** Drain ignores the cutoff, the quiet window and guard stability.
- **Re-runnable.** Min is its progress: interrupt it at any point and run it again. A job left running by the interrupted run is foreign to the new one and waited out.
- **In-scope queues only.** Other queues are tdbg work.
- **With the lane in auto.** The server's one-job-per-queue rule and the pre-check make each wait out the other's job.
- **Refreshes** during a backlog drain are occasional and use tdbg `workflow refresh-tasks` (`tools/tdbg/tdbg_commands.go:164`).
- **Repeat memory.** Drain's merges live in its own process, not the lane's repeat map, so a drained run that parks again gets one lane merge before its refresh.
- **Done** when min passes `--through`, at an odd row, after two failed or cancelled jobs in a row, on a bad guard, or on a failed read. Exit 0 only when `--through` is reached; otherwise non-zero, with the reason on the last line.
- **Waiting.** When a foreign job holds the queue, or the ownership pre-check fails, drain prints a `waiting` line and sleeps until the next check, 5 min later. Interrupt it if the waits don't end.
- **Re-runs.** The cleanup pause lives in the process, so an interrupted drain that is re-run does not keep it; the next job can start at once.

No request queue, no exec into a pod, no range refresh.

## Restart

| Crash point | After restart |
|---|---|
| Before MergeDLQTasks | Nothing to undo. `Decide` plans again after the quiet window |
| Job running | The next pre-check on that queue sees it RUNNING: foreign, waited out, never cancelled |
| Job finished while down | Min moved; the next ListQueues shows it |
| Job running, worker down | G4 holds; the job finishes late, once the worker returns (accepted risk) |
| Refresh in flight | Outcome unknown and the repeat map is gone: if the run parks again it starts at merge (accepted risk) |
| SIGTERM | No new action. A running job keeps running server-side. The signal cancels every call in flight (`cmd/temporal-dlq-redriver/main.go:52`). A refresh in flight is cut off with Canceled rather than given its 10 s deadline, and is logged as an `action` line with `result` `failed` (`internal/lane/act.go:174-175`) though the server may have applied it; as in the row above, its outcome is unknown and the repeat map is gone |

## Dry-run output

One JSON line per planned action, escalation and hold, logged once each time it changes. Message IDs are allowed in logs; namespace, workflow and run IDs never ([inspect.md](inspect.md#i4-message-ids-may-appear-in-logs)).

```
{"msg":"plan","mode":"dry-run","action":"merge","task_category":"transfer","min_id":1201,"max_id":1700,"rows":500}
{"msg":"plan","mode":"dry-run","action":"refresh","task_category":"timer"}
{"msg":"escalation","task_category":"transfer","reason":"old","rows":12,"front_id":980,"age":"7h12m0s"}
{"msg":"hold","task_category":"transfer","reason":"quiet"}
```

`temporal-dlq-redriver plan` runs one read-only tick and prints JSON lines: `connected` with the server's version, and a warning if that version is untested; one summary line per queue (name, category, in scope, rows, oldest age where a front was read), or `the DLQ is empty`; then the same escalation, hold and action lines. A fresh process holds lane actions `startup` for the quiet window, so the summary and the holds are what a one-shot run shows.

## Decisions

### E1. A job is at most 500 rows, BatchSize 25

| Option | Cost |
|---|---|
| **500 rows per job, `BatchSize = 25`: up to 20 server batches (chosen)** | 20 reads and 20 deletes per job, and about 60 job activities |
| `BatchSize = 100`: up to 5 batches | Up to 100 sequential AddTasks inside one 15 s activity: it times out above about 150 ms a call, and the whole batch re-runs up to 10 times, while G1 trips only at a 500 ms mean |
| `BatchSize = 500`: one batch per job | Up to 500 sequential transactions in one 15 s activity. At 30 ms each that is 15 s: a timeout, retried up to 10 times on a database that is already slow |
| No row cap | Unbounded job, unbounded cancel blast radius |

Up to 25 sequential AddTasks fit the 15 s activity timeout even at 500 ms each (12.5 s), the point where G1 trips. **Would change if** e2e shows re-enqueue activities far under 15 s at a larger batch with a slowed database.

### E2. Wait inside the tick; cancel at the deadline or on bad G1; two failures escalate

| Option | Cost |
|---|---|
| **Poll every 5 s inside the tick; cancel 5 min after the later of the server's StartTime and our first successful Describe, or on a bad G1 reading (chosen)** | The tick blocks about 5 min, just under 10 if the first successful Describe comes late, so one stuck job holds the instance that long |
| 1 min | Cancels healthy jobs during activity retries (10 attempts of up to 15 s) |
| No deadline | A stuck job runs whenever the worker returns, maybe hours later |

**Would change if** e2e job durations under load approach a minute.

### E3. Ownership by a pre-check; never cancel a foreign job

| Option | Cost |
|---|---|
| **Describe the queue's latest job before MergeDLQTasks: RUNNING is foreign and waits out `NotBefore = +5 min`; otherwise the run we start is ours (chosen)** | A server-internal token and workflow-ID format, behind the version gate; a job started in the round trip between the two calls is taken for ours |
| MERGE with our max is ours | tdbg defaults its max to the queue's last ID, so a person's merge often carries ours and would be cancelled |
| Also require a StartTime after our call | Skew between the lane's clock and the server's can make every one of our jobs look foreign |
| Cancel whatever runs on the queue at the deadline | Could kill a person's purge or slow merge |

A failed pre-check is a hold, not a merge failure (decided 1 Dec 2026 after e2e): the alternative, counting it, escalated healthy queues during rolling matching restarts.

**Would change if** DescribeDLQJob starts returning the run ID, or the job's workflow ID format changes.

### E4. One refresh attempt per run

| Option | Cost |
|---|---|
| **One attempt; any error but NotFound or an access code escalates `repeat` (chosen)** | A timeout that did apply still goes to a person |
| Retry ambiguous errors up to 3 times | Per-run attempt counts, and more load on a slow database |

**Would change if** ambiguous refresh errors are common.

### E5. Drain is a foreground command

| Option | Cost |
|---|---|
| **`drain` in the foreground; min is its progress (chosen)** | Drain's merges are outside the lane's repeat memory; the operator's session has to stay up, or they re-run it |
| Requests queued for the lane to run, through exec into its pod | Kubernetes exec access, a persisted request queue, progress tailing |
| tdbg only | No guards between jobs, no cleanup pacing, and purge one flag away |

**Would change if** drains need to outlive an operator's session routinely.

### E6. Pacing by serial jobs and guards; a fixed pace only for cleanup timers

| Option | Cost |
|---|---|
| **One job at a time, guards before and during each; cleanup timers only: at most 100 a job, 5 min apart (chosen)** | Cleanup rows drain at about 1,100 an hour |
| A fixed cap for every row, say 10k rows an hour | Slower backlog drains; a second knob next to G1 |

**Would change if** e2e shows database latency rising across back-to-back jobs without G1 tripping.

## Tests, in TDD order

Through the public act step and `drain`, with a fake `Writer`, a fake `Reader` and a fake clock:

1. Dry-run: a merge plan makes no `Writer` call and logs one line.
2. Merge: the call carries BatchSize 25, the plan's max, and `cluster_name` as source and target.
3. Pre-check: the DescribeDLQJob token is `manage-dlq-tasks-<queue name>` with an empty run ID, sent before MergeDLQTasks.
4. Pre-check NotFound, COMPLETED or FAILED: MergeDLQTasks; polled every 5 s; COMPLETED up to max is `ok`; runs with no live entry enter the repeat map with `Last` of every in-scope queue and `OldestDue`; a live entry is left unchanged; failures reset.
5. Pre-check RUNNING, a MERGE with our max included: no MergeDLQTasks, no cancel; `NotBefore` 5 min ahead; no failure counted.
5a. Pre-check fails (for example FailedPrecondition after a matching restart): no MergeDLQTasks; `NotBefore` 5 min ahead; no result and no failure counted, so two in a row never escalate `merge-failed`.
6. Still RUNNING at the deadline: exactly one CancelDLQJob with no Describe before it, also while Describe fails; `cancelled`; failure counted. A first successful Describe later than StartTime moves the deadline to 5 min after it.
7. A bad G1 reading during the wait: one CancelDLQJob; `cancelled`; no failure counted.
8. Describe never answers: no cancel; `failed`; `NotBefore` 5 min ahead.
8a. A job that ends `failed` or `cancelled`: the runs of the rows min has passed enter the repeat map, each row once, also when the job finishes after the lane gave up on it; the runs of the rows left don't.
9. `Canceled=false` with Describe failing: `ok` when the next ListQueues shows min past `Max`, `failed` otherwise.
10. FAILED twice in a row leads to `merge-failed` in `Decide`; min past `FailedMax` resets failures.
11. A job with `Cleanup` ends `ok`, `failed` or `cancelled`: `PaceUntil` 5 min ahead each time, held `pace`, not `job`.
12. Refresh: OK records `refreshed`; NotFound records `refreshed` with result `gone`; Unavailable records `refresh-failed`; PermissionDenied, Unauthenticated or Unimplemented sets the `access` hold for one quiet window, counts an admin error and records nothing; a write still denied after the window holds again.
13. Drain without `--write`: no `Writer`; reads at most 10 pages of 100; prints the plan. With `--write`: `--through` above last is clamped; jobs with `Max = min(through, Last, the 500th row read)`; a job stops before the 101st cleanup row and is followed by 5 min; an odd row ends the drain and is reported; a foreign job is waited out with no failure counted; a bad guard between jobs stops it; it ends once min passes `through`.
14. Drain re-run after an interrupt starts at the new min; the job left running is waited out as foreign.
15. No raw ID in any log line or error, refresh failures included.

Then e2e ([operate.md](operate.md#e2e)).

## Rough numbers

| Per 500-row merge job | Count | Note |
|---|---|---|
| GetDLQTasks reads by the job | 20 | pages of 25 by primary key |
| AddHistoryTasks transactions | up to 500 | one per distinct workflow per batch; fewer when runs have many rows |
| Range-delete transactions | 20 | on SQL each also takes the queue's max-ID row lock |
| Job workflow overhead | about 200 to 400 transactions | start, about 60 activities, workflow tasks, completion. Estimate |
| Total, the job itself | about 750 to 950 transactions on SQL | sequential, about one database connection at a time |
| Re-added tasks | at least 4,500 mutable-state SELECTs on SQL | in parallel with the job, not paced by it: re-added tasks are notified at once (`service/history/shard/context_impl.go:532-535`), and each loads mutable state, 9 SELECTs on a cache miss (`common/persistence/sql/execution.go:212-321`) |
| Our Temporal calls | 1 pre-check DescribeDLQJob, 1 MergeDLQTasks, 1 DescribeDLQJob per 5 s, 2 guard calls per 30 s, 1 CancelDLQJob at most | 2 to 6 Describes for a healthy job, up to 60 for a stuck one |

| Per refresh | Count |
|---|---|
| Temporal calls | 1 |
| Database work | one mutable-state load and one update with the regenerated task rows. Statement count unverified |

| Throughput | Estimate, to measure in e2e |
|---|---|
| Lane merges | at most about 500 rows a tick, about 1,000 a minute |
| `drain`, back to back | about 1,000 to 3,000 rows a minute at 10 to 30 s a job |
| Cleanup rows | about 1,100 an hour; 10k cleanup rows take about 9 h |
