# policy

Drill-down of `Decide` in `internal/lane` (component 3 in [plan.md](plan.md)): the walk, guards, age exemptions, repeats, escalations and holds. Inputs come from [inspect.md](inspect.md); the plan goes to [execute.md](execute.md). Server facts are from Temporal v1.30.4 source, paths relative to `go.temporal.io/server@v1.30.4`.

## TL;DR

`Decide` is a pure function over every in-scope queue: it walks a queue's rows from min in ID order and stops before the first row that is odd (a namespace that no longer exists included), from a run that parked again after our refresh, or old and not exempt; it merges what comes before, refreshes a run that parked again in transfer or timer after our merge, and escalates when it stops at the front. Visibility rows, timer cleanup rows and runs we refreshed merge at any age, in auto too. It returns at most one action, plus escalations and holds per queue. Lane actions need history SERVING, matching (and for merges the worker service) present in the ring, the queue quiet 10 min, the lane up 10 min, and no bad guard reading or slow `Reader` call in those 10 min.

## Input and output

```
Input
  Now
  Queues  per queue: Category, InScope, Min, Last, Count, LastMovedAt, Failures, FailedMax, NotBefore, PaceUntil, ReadFailures
          Rows [] {ID, Type, Run, VisibilityTime, Odd}     the cached front, or the range read this tick
  Repeat  run -> {Kind: merged | refreshed | refresh-failed, At, Last[category], OldestDue}
  Guards  History, Matching, Worker: ok | bad | unknown, with ReadAt; LastBad per guard; LastSlowRead
  Lane    Started, Watched, VersionOK, LastDenied, Mode (lane | drain), Through (drain)
  Config  Cutoff 6h, Quiet 10m, JobRows 500, CleanupRows 100, RepeatWindow 24h, Tick 30s

Output
  Action       at most one: Merge {Category, Max, Rows, Cleanup} | Refresh {Category, Run} | Candidate {Category}
  Escalations  per queue: {Reason: old | repeat | merge-failed | odd, Rows}
  Holds        per queue, every reason that applies: version | access | job | pace | quiet | startup | read | history | matching | worker
```

`Decide` reads no clock and does no I/O; "now" is an input. It ignores dry-run: it always plans as if auto, and act decides whether to run it, so dry-run output is exactly what auto would do. An escalation is reported even while a hold applies. `LastSlowRead` is the last `Reader` call that failed or took over 1 s; a GetDLQTasks failure, or a GetNamespace failure for a row it returned, is the exception and counts in that queue's `ReadFailures` instead.

### Which queue acts

From a queue's cached front alone (no range read yet), `Decide` returns `Candidate` for that queue, never a merge. The range read happens only for the chosen candidate, and `Decide` runs again on that range. Candidates go in this order:

1. a queue whose front is a run to refresh (R2);
2. queues whose front is not age-exempt, oldest front first;
3. queues whose front is age-exempt, oldest front first.

Ties go to the lowest category ID. A held queue is passed over, and a queue whose range yields a hold or no action passes the turn to the next one in the same tick. Still at most one action per tick.

## The walk

Rows are walked in ID order from min. Rows with an ID above the queue's `Last` parked after this tick's ListQueues and are ignored. Message IDs are a separate sequence per queue (`common/persistence/sql/queue_v2.go:62-77`, `common/persistence/cassandra/queue_v2_store.go:111-131`), so a repeat entry keeps `Last` per category, snapshotted for every in-scope queue at our action. A run has "parked again" in a queue if its entry is live (`Now - At < RepeatWindow`) and the run has a row in that queue with an ID above the entry's `Last` for that category. The re-parked row's category decides what follows.

Each row is checked in this order; the first match decides:

1. **odd:** undecodable, a task type outside the known list for the category, or a namespace that GetNamespace does not find: stop.
2. **repeat after refresh:** its run is `refreshed` and parked again, or is `refresh-failed`: stop, `repeat`. This comes before the age check, so an old row of such a run reports `repeat`.
3. **parked again after our merge:** in visibility, stop, `repeat` (R4). In transfer or timer, stop, `old`, if the entry's `OldestDue` is at or past the cutoff; otherwise plan a refresh of that run, the first one met, and the merge waits for a later tick (R2).
4. **old:** `Now - VisibilityTime >= Cutoff`, and not age-exempt ([Age exemptions](#age-exemptions)): stop, `old`. A `VisibilityTime` in the future (clock skew) counts as age 0.
5. Otherwise the row is mergeable.

Then:

| Walk result | Plan |
|---|---|
| Queue out of scope | Escalate `odd` with its row count |
| `ReadFailures >= 3` at the current min | Escalate `odd` with its row count |
| `Failures >= 2` and `Min <= FailedMax` | Escalate `merge-failed` with its row count; no merge or refresh in that queue |
| Only the cached front, and it does not stop | `Candidate`, after the holds below |
| Stop at the front | Escalate `old`, `odd` or `repeat` with the queue's row count: every row behind it waits for a person |
| A refresh candidate before the stop | Refresh, after the holds below |
| Rows before the stop | Merge `[Min, Max]`, after the holds below. `Max` is the last row before the stop, at most the 500th row read, and before the 101st `DELETE_HISTORY_EVENT` row. `Cleanup` is set only if `[Min, Max]` contains a `DELETE_HISTORY_EVENT` row |

`Max` is always a row the range read returned, so the job stops on it. The cap counts rows read, not IDs above min: on Cassandra a failed delete can leave min below rows already gone ([execute.md](execute.md#size)). A stop past the front escalates nothing yet: once the rows before it are merged, it becomes the front. In `drain` the walk checks only odd rows and the caps; `Max` is also at most `Through`, which is clamped to `Last` at start, and an odd row ends the drain and is reported.

**Holds.** Every hold that applies is reported, and any one stops the actions it applies to:

| Hold | When | Applies to |
|---|---|---|
| `version` | the server version is outside the tested range, or unknown | every write |
| `access` | a write was denied in the last 10 min, in drain too | every write |
| `job` | `Now < NotBefore`: a foreign or unconfirmed job is being waited out | merges and refreshes in that queue |
| `pace` | `Now < PaceUntil`: a cleanup job ended less than 5 min (`--cleanup-pause`) ago | merges and refreshes in that queue |
| `quiet` | `Now - LastMovedAt < Quiet`, or `Now - Watched < Quiet`: the guards have been read every tick for less than that ([P11](#p11-the-quiet-window-counts-only-watched-time)) | lane actions in that queue |
| `startup` | `Now - Started < Quiet`: the lane has not yet watched the guards for a full quiet window | lane actions in that queue |
| `read` | the queue's last read failed (GetDLQTasks, or GetNamespace for a row it returned), or `Count > 0` with no rows read | that queue |
| `history` | G1 bad or unknown now; for lane actions also any bad or unknown G1 reading, or a `LastSlowRead`, in the last 10 min | every action |
| `matching` | G3 bad or unknown now; for lane actions also within the last 10 min | every merge and refresh |
| `worker` | G4 bad or unknown now; for lane actions also within the last 10 min | every merge |

A guard with no reading for 2 ticks (`Now - ReadAt >= 2 × Tick`) is unknown. `drain` (a person) skips the cutoff, the quiet window, `startup` and the 10 min stability, but not G1, G3, G4, `job`, `pace`, `read`, odd rows or the cleanup cap: the person decided what, not whether the cluster can take it.

## Age exemptions

Owner decision, 30 Nov 2026: these merge at any age in auto too.

| Category | Types | Why it is safe at any age |
|---|---|---|
| visibility (4) | all four: start, upsert, close, delete | Start and upsert rebuild the record from current mutable state and no-op if the run is not running; close no-ops if it is running (`service/history/visibility_queue_task_executor.go:144-149, 197-203, 250-255`) |
| timer (2) | `TASK_TYPE_DELETE_HISTORY_EVENT` (retention cleanup) | Ignored if the run is running, version-checked (`service/history/timer_queue_task_executor_base.go:130-140`) |
| any | rows of a run we refreshed, in every category, at or below the entry's `Last` there | Refresh regenerated the run's pending tasks from mutable state; the old rows are validated against it on execution ([Refresh and merge](#refresh-and-merge)) |

A timer queue that mixes cleanup rows with an old user timer stops at that user timer.

**Cleanup pacing.** When `[Min, Max]` holds `DELETE_HISTORY_EVENT` rows, the job stops before the 101st of them, `Cleanup` is set, and the queue holds `pace` for 5 min after the job (`PaceUntil`, `--cleanup-pause`), whatever its outcome. Merged cleanup timers are past due, so the server re-stamps them to now and they all fire at once (`service/history/shard/task_key_generator.go:76-94`); each is a full retention delete.

Owner decision, 17 Dec 2026: `pace` is a hold of its own, not `job`. In auto a cleanup backlog drains at this pace for hours, and the gauge reads 0 on each merge tick and 1 between: the shape of a wait for a foreign job. As `job`, alert 5 would page about an hour into every cleanup backlog while the lane acts as designed. Alert 5 leaves `pace` out; the options and the cost are in [operate.md](operate.md#o5-alert-5-leaves-out-the-lanes-own-cleanup-pacing). Drain sleeps it out like `job`.

### Freshness

Fresh means `age < 6 h`. Age counts from the task's creation or due time, so for an outage of length D:

| Fact | Value | Source |
|---|---|---|
| A task parks after | about 76 min of non-stop failure at the default 70 attempts; set per cluster | `common/dynamicconfig/constants.go:2515-2519` at v1.30.8, `service/history/queues/executable.go:566-585` |
| Parks stop after recovery within | about 3 min (one back-off step) | same |
| Quiet window before acting | 10 min | G2 |
| Age of the oldest row when the lane merges | about D + 13 min | |

So at the default attempts, outages from about 76 min to about 5 h 45 min heal on their own; longer ones go to a person. Terminal and data-loss errors park on the first failure (`executable.go:491-509`), so their rows start near age 0.

**Why old rows go to a person.** Default schedule overlap is Skip (`service/worker/scheduler/workflow.go:1200-1207`), so a stuck scheduled run blocks newer runs rather than racing them. The race is real for other overlap policies and for runs started outside schedules. Unsticking a stuck scheduler workflow also replays missed actions within its catchup window, 365 days by default (`scheduler/workflow.go:189`). Those are product calls.

## Repeats

| # | Rule | Why |
|---|---|---|
| R1 | First park, fresh: merge with its queue. A merge `ok`, or the part an unfinished job got through, adds `{merged, At, Last, OldestDue}` only for runs with no live entry; a live entry is never overwritten, and its `At` and `Last` never move | The cheap, front-of-queue path. A refreshed run whose leftover rows merge must not loop merge, refresh, merge |
| R2 | A run parked again in transfer or timer within 24 h after our merge: refresh once, unless its `OldestDue` is at or past the cutoff, then stop, `old`; the merge waits | Merging the same failing task again restarts a full retry cycle; refresh rebuilds the run from mutable state. A merged row gets a new visibility_time, so `OldestDue` keeps the run's real age |
| R3 | Parked again, in any category, within 24 h after our refresh, or the refresh failed: stop, `repeat` | Both automatic tools are spent |
| R4 | A run parked again in visibility within 24 h after our merge: stop, `repeat` | Visibility rows are age-exempt, so without this a broken visibility store loops merge, re-park, merge |
| R5 | Refresh returned NotFound and this tick's GetNamespace found the namespace: the run is gone; record it as refreshed, so its rows merge | The server drops tasks whose run is gone as invalid (`service/history/queues/executable.go:402-427`). A missing namespace also gives NotFound (`service/frontend/admin_handler.go:1555-1558`), but its rows are already `odd` |
| R6 | A park counts only while `Now - At < 24 h` (`--repeat-window`); the entry is dropped then | A run that parks again days later has a new cause and starts over |

`OldestDue` is the oldest visibility_time among the run's rows in the merged range; a refresh carries it over. The repeat map is memory only; a restart forgets it (accepted risk, [flow.md](flow.md#accepted-risks)). Systemic repeats need no extra rule for transfer and timer: re-parks keep the queue from going quiet, so the lane stops merging it and the rows age into `old`.

## Guards

| Guard | Question | Signal | Applies to |
|---|---|---|---|
| G1 | Is history healthy? | AdminService `DeepHealthCheck` returns SERVING | every action, drain too; a bad reading during our job cancels it |
| G2 | Has the cause stopped? | `Now - LastMovedAt >= 10 min`: no new park in the queue | lane actions |
| G3 | Is there anything to deliver to? | DescribeCluster: matching ring `member_count >= 1` | every merge and every refresh, drain too: the merge job is itself a system workflow (`service/frontend/admin_handler.go:2113-2117`), and a refresh while matching is down regenerates tasks that fail and re-park |
| G4 | Can the merge job run? | DescribeCluster: worker ring `member_count >= 1` | every merge, drain too: the job runs on the worker service, and DescribeDLQJob, the ownership pre-check included, needs it (`admin_handler.go:2143-2194`) |

An error, a timeout, a missing ring, or no reading for 2 ticks counts as unknown, and unknown holds like bad.

**Stability.** One reading is a moment. A lane action needs no bad or unknown reading of the guards it uses, and no `Reader` call that failed or took over 1 s, within the last 10 min. A GetDLQTasks failure, or a GetNamespace failure for a row it returned, holds only its queue (`read`). DescribeDLQJob is a `Writer` call, and its workflow query does not count toward the 1 s rule. Person drains use the current reading. Guards are read every tick while any front is fresh or exempt, and every 30 s during a job wait ([inspect.md](inspect.md#cost-rules)). Behind an escalated front nobody reads them, so when reads start again the quiet window does too: it always holds real readings ([P11](#p11-the-quiet-window-counts-only-watched-time)). After a start the guards are unread, not bad: a guard hold means a bad, missing or recent bad reading. The 10 min the lane has not yet watched are the `startup` hold ([P10](#p10-a-start-holds-startup-not-the-guards)).

### What DescribeCluster answers

- Membership comes from the frontend's memory: one ring per role with `member_count` (`service/frontend/admin_handler.go:1017-1060`), plus one primary-key read of cluster metadata (`admin_handler.go:1062-1071`). If a required role's ring can't be resolved, the call fails (`admin_handler.go:1038-1044`): unknown.
- Ring membership is close to, not the same as, pod readiness. A host is a member from when its service joins membership until it leaves or the others stop seeing it, which can lag a crash.
- The same call supplies `cluster_name`, used for the DLQ key and scope, and `server_version`, a build constant used for the version gate (`admin_handler.go:1075, 1078`).

### What DeepHealthCheck answers

It helps for the slow-database cause and does not see the matching cause.

- The frontend fans out to every history host in membership and aggregates (`service/frontend/admin_handler.go:260-271`, `service/frontend/health_check.go:48-104`).
- Each history host reports NOT_SERVING when its average persistence latency over a 10 s window exceeds 500 ms, its persistence error ratio exceeds 0.9, or the same for its incoming RPCs (`service/history/handler.go:201-245`; `common/dynamicconfig/constants.go:223-227, 2676-2695`).
- The frontend returns NOT_SERVING when failed plus declining hosts exceed 50 % (`health_check.go:97-101`, `constants.go:762-766`), and DECLINED_SERVING when declining hosts exceed max(5 %, 2 hosts) (`health_check.go:88-95`). Anything but SERVING is bad.
- With one history host, one unhealthy host makes the cluster NOT_SERVING.
- It measures history's own persistence and RPCs, so matching being down does not show. That is why G3 exists.
- 500 ms average is coarse; the 1 s slow-read rule and G2 add finer, lagging signals.

### "No refresh on a scaled-to-zero pool"

| Reading | Check | Verdict |
|---|---|---|
| **Matching has no members (chosen)** | DescribeCluster matching ring | The e2e harness parks tasks exactly this way. A refresh while matching is down spends the once-only refresh on tasks that re-park |
| The run's own worker pool is scaled to zero by an autoscaler | Needs a task-queue-to-deployment map | A regenerated task waits in matching until a poller arrives, so nothing is lost |
| The database or the whole cluster is scaled to zero | | Every admin call fails, so nothing acts |

## Escalations and holds

| Escalation | Scope | Meaning | Runbook |
|---|---|---|---|
| `old` | queue front | Older than the cutoff and not exempt, or a run that parked again after our merge with its `OldestDue` past the cutoff | [operate.md](operate.md#handle-an-escalation): product call |
| `repeat` | queue front | Its run parked again after our refresh, its refresh failed, or it parked again in visibility after our merge | investigate the run |
| `merge-failed` | queue | Two failed or cancelled jobs in a row (a cancel on a bad G1 reading doesn't count), reported with the queue's row count. Clears when min passes the failed job's max | check the worker service, and look for rows of a deleted namespace |
| `odd` | queue front, or the whole queue | Undecodable row, unknown task type, a namespace that no longer exists, a queue unreadable 3 times in a row at one min, or a queue out of scope (replication, cross-cluster, outbound, unknown category) | read with tdbg |

Holds: `version`, `access`, `job`, `pace`, `quiet`, `startup`, `read`, `history`, `matching`, `worker` (table in [The walk](#the-walk)).

Escalations and holds are recomputed every tick and never stored. An escalation clears itself when its rows leave the DLQ.

## Per category

| Category | ID | Hangs a workflow? | Fresh rows | Age-exempt types | Refresh |
|---|---|---|---|---|---|
| transfer | 1 | yes: workflow task, activity, child start, signal, cancel | auto-merge | none | yes |
| timer | 2 | yes for user timers, timeouts, activity retry, workflow backoff; no for cleanup | auto-merge | `DELETE_HISTORY_EVENT` | yes. `ACTIVITY_RETRY_TIMER` calls matching directly (`service/history/timer_queue_active_task_executor.go:518-601`) |
| visibility | 4 | no: wrong status only | auto-merge | all | no (R4) |
| outbound | 7 | Nexus operations and callbacks | escalate `odd` | | |
| anything else | 3, 5, 6, new | | escalate `odd` | | |

Known task types per category (`api/enums/v1/task.pb.go:91-128`):

- transfer: `TRANSFER_WORKFLOW_TASK`, `TRANSFER_ACTIVITY_TASK`, `TRANSFER_CLOSE_EXECUTION`, `TRANSFER_CANCEL_EXECUTION`, `TRANSFER_START_CHILD_EXECUTION`, `TRANSFER_SIGNAL_EXECUTION`, `TRANSFER_RESET_WORKFLOW`, `TRANSFER_DELETE_EXECUTION`
- timer: `WORKFLOW_TASK_TIMEOUT`, `ACTIVITY_TIMEOUT`, `USER_TIMER`, `WORKFLOW_RUN_TIMEOUT`, `WORKFLOW_EXECUTION_TIMEOUT`, `DELETE_HISTORY_EVENT`, `ACTIVITY_RETRY_TIMER`, `WORKFLOW_BACKOFF_TIMER`
- visibility: `VISIBILITY_START_EXECUTION`, `VISIBILITY_UPSERT_EXECUTION`, `VISIBILITY_CLOSE_EXECUTION`, `VISIBILITY_DELETE_EXECUTION`
- Everything else (`STATE_MACHINE_*`, `CHASM*`, replication, archival) is odd: not covered by e2e.

## Refresh and merge

- **Merge is the default.** One job moves up to 500 rows of many runs and needs no IDs.
- **Refresh only for R2:** a run that parked again in transfer or timer after our merge. Never for a first park.
- **What refresh does** (`service/history/api/refreshworkflow/api.go:14-43`, `service/history/workflow/context.go:934-957`): loads mutable state and regenerates every pending task: start, close, workflow task, activities, timers, children, cancel and signal requests, search attributes (`service/history/workflow/task_refresher.go:99-200`). With Nexus on (default true, `common/dynamicconfig/constants.go:900-902`) it also stamps `TaskGenerationShardClockTimestamp`, so the run's older task IDs are dropped as stale (`task_refresher.go:71-74`, `service/history/ndc_task_util.go:229-249`).
- **A refreshed run's rows stay in the DLQ.** Merged later they get new task IDs (`task_key_generator.go:60-68`), so the staleness stamp does not catch them. Each executor still validates against current mutable state: invalid tasks are dropped (`executable.go:402-427`) and a second activity start is rejected (`service/history/api/recordactivitytaskstarted/api.go:167-177`). So leftover rows of a refreshed run that has not parked since merge at any age, in every category. Not verified for every task type; e2e covers transfer and timer.

## Decisions

### P1. Cutoff 6 h, with age exemptions in auto

| Option | Cost |
|---|---|
| **6 h for transfer and timer; visibility, timer cleanup and refreshed runs merge at any age, in auto too (chosen; exemptions kept 30 Nov 2026)** | Three age paths; a timer queue mixing cleanup with an old user timer stops at the user timer |
| Exemptions only in `drain` | Every adopter's visibility and cleanup backlog needs a person, though the server re-checks those rows against current state |
| Per-workflow cutoff | Transfer and timer blobs carry no workflow type or schedule |
| 1 h | Most outages that park anything last over an hour at the default attempts |

The 6 h matches alert 2, which fires on rows escalated `old`. **Would change if** `old` escalations dominate after adoption, a workflow family must never run late, or e2e shows a refreshed run's leftover rows are not benign for some task type.

### P2. G1 is DeepHealthCheck

| Option | Cost |
|---|---|
| **DeepHealthCheck (chosen)** | Coarse: 500 ms average latency or 90 % errors; blind to matching |
| Scrape history's `task_errors` rate (`common/metrics/metric_defs.go:818-821`) | Pod discovery and network access to every history host, and parsing a large exposition every tick |
| Query a central metrics store | A dependency outside the cluster |

**Would change if** the e2e latency or connection-refusal scenario parks tasks while DeepHealthCheck stays SERVING.

### P3. G2 quiet window 10 min

| Option | Cost |
|---|---|
| **10 min (chosen)** | Every lane merge waits 10 min after the last park |
| None | Merges into an active outage; rows re-park a full retry cycle later and spend the refresh |
| 30 min | Eats more of the 6 h budget |

Parks stop within one back-off step (3 min) of recovery. **Would change if** e2e shows re-parks after merges that passed G2.

### P4. G3 and G4 from DescribeCluster ring membership

| Option | Cost |
|---|---|
| **`member_count` per ring from DescribeCluster (chosen 30 Nov 2026)** | Close to, not the same as, readiness; one primary-key read per call |
| Kubernetes Deployment readiness | Kubernetes API access and RBAC, and the lane tied to one deployment shape |
| `ListClusterMembers` | Rejects an empty host ID, so it can't list by role (`admin_handler.go:1147-1150`) |

**Would change if** e2e shows a ring keeping a dead matching or worker host long enough to start a merge into it.

### P5. Repeat ladder in memory: merge, refresh once, person

| Option | Cost |
|---|---|
| **Merge, then one refresh, then a person; 24 h window; visibility skips refresh; memory only (chosen)** | A restart forgets it; a poison run costs up to two park cycles before a person hears of it |
| Escalate on the first repeat | Drops the refresh, the fix that worked in past incidents |
| Persist the repeat map | State outside the process for a rare case (build later) |

**Would change if** refreshes rarely succeed after a repeat, or restarts make the extra cycle common.

### P6. No bypass refresh

| Option | Cost |
|---|---|
| **Rows behind an old front wait for a person (chosen 30 Nov 2026)** | Fresh runs behind an old front hang until a person drains; alerts 1 and 2 tell them |
| Refresh fresh runs behind a blocked front, one per tick | Reads behind the front, per-run budgets, and memory for them |

**Would change if** data shows fresh runs often wait behind old fronts after adoption.

### P7. Out-of-scope queues escalate `odd`

| Option | Cost |
|---|---|
| **Report and escalate (chosen)** | A person handles replication, cross-cluster and Nexus parks by hand |
| Treat outbound like transfer | Callbacks to external endpoints re-run late, with no e2e coverage to back it |

**Would change if** those parks are common enough to justify e2e scenarios.

### P8. Escalations are derived, not stored

Recomputed each tick from what was read. No "snooze": an escalation alerts until its rows leave the DLQ. **Would change if** people need to park an escalation they've accepted.

### P9. An access denial holds writes for one quiet window

| Option | Cost |
|---|---|
| **Hold `access` for one quiet window from the latest denial, then try the next write (chosen 17 Dec 2026)** | While credentials stay bad, one denied write per quiet window. `temporal_dlq_holds{reason="access"}` reads 0 for the tick that tries it, as a `job` hold does every 5 min; alert 5 relies on its 10 min `max_over_time` to bridge that tick, or its 1 h `for` restarts each time a scrape sees the 0 |
| Hold until restart | A transient denial stops every write until a person restarts the lane |
| Try again on the next tick | A denied write every 30 s while credentials stay bad |

It reuses `--quiet`, the window that guards and slow reads already hold for, so there is no new flag. **Would change if** an authorizer locks out or pages on repeated denied admin calls; then try less often, or hold until restart again.

### P10. A start holds `startup`, not the guards

| Option | Cost |
|---|---|
| **A `startup` hold on lane actions for one quiet window after start; guards start unread (chosen)** | One more hold reason, and one more value in `temporal_dlq_holds{reason}` |
| Count the start time as every guard's last bad reading | `plan` and a fresh lane report `history`, `matching` and `worker` on a healthy cluster, so a person checks three services that are fine |
| No startup wait; rely on each queue's quiet window, which also starts at its first ListQueues | The wait holds today, but only through the queue clock: nothing says the guards were never watched, and a change to when the quiet window starts would drop it |

**Would change if** guard readings outlive a restart.

### P11. The quiet window counts only watched time

While every queue with rows is escalated, the lane reads no guards. When a person then clears an old front, the rows behind it have often been quiet for hours, and the first good reading says nothing about the 10 min before it.

| Option | Cost |
|---|---|
| **Hold `quiet` until the guards have been read every tick for one quiet window (chosen)** | After a person clears a front, the fresh rows behind it wait up to one more quiet window. None if another queue kept the guards read |
| Read the guards every tick while any row is parked | A stuck backlog costs 2 more calls a tick, one of them a fan-out to every history host, for as long as it waits for a person |
| A hold reason of its own | One more value in `temporal_dlq_holds{reason}`, and one more line on every fresh park, for a wait that ends by itself like `quiet` |

**Would change if** people often clear fronts just before the rows behind them reach the cutoff.

## Tests, in TDD order

Table tests through the public `Decide`, and through the repeat-map update after an outcome, with literal inputs and no fakes:

1. No rows: nothing.
2. Only the cached front, fresh, quiet, guards clean for 10 min: `Candidate`, never a merge. The same queue with its range read: merge `[Min, Last]`.
3. Rows with an ID above `Last`: ignored.
4. `Count > 0` but no rows read: hold `read`. `ReadFailures = 3` at the current min: escalate `odd` with the queue's row count.
5. A `VisibilityTime` in the future (clock skew): age 0, so the row is fresh.
6. More than 500 rows: `Max` is the 500th row read (`Min + 499` with contiguous IDs; still the 500th row when IDs above min are missing).
7. An old transfer row mid-range: merge stops one below it. At the front: escalate `old` with the queue's row count.
8. Visibility rows of any age merge; an old `DELETE_HISTORY_EVENT` merges; an old `USER_TIMER` after it stops the merge.
9. 150 `DELETE_HISTORY_EVENT` rows from min: `Max` is the row before the 101st, `Cleanup` set.
10. One cleanup row at `Min + 400` among 600 fresh rows: `Max = Min + 499`, `Cleanup` set. An old `USER_TIMER` at `Min + 400` and a cleanup row at `Min + 401`: `Max = Min + 399`, no `Cleanup`.
11. An undecodable row, an unknown type, or a row whose namespace is not found: stop; at the front, escalate `odd`. An out-of-scope queue: escalate `odd`.
12. A transfer run merged, with a transfer row above the recorded `Last`: refresh that run; no merge.
13. A transfer run merged, re-parking in the timer queue above `Last[timer]`: refresh.
14. A merged run's row at or below the recorded `Last` for its category is not a repeat.
15. A merged run parked again in visibility: stop; at the front, escalate `repeat`.
16. A transfer row re-parked by a merged run whose `OldestDue` is past the cutoff: stop, `old`; at the front, escalate `old`.
17. A refreshed run with no newer row: its old rows merge at any age, in every category. With a newer row in any category: stop, `repeat`. A refresh-failed run: stop, `repeat`.
18. A row both old and of a refresh-failed run: `repeat`.
19. A repeat entry with `Now - At` over 24 h is ignored; at exactly 24 h it is expired too.
20. Repeat-map update after a merge `ok`: a run with no live entry gets `{merged, Now, Last of every in-scope queue, OldestDue}`; a run already `refreshed` keeps its entry unchanged.
21. `Failures = 2` with `Min <= FailedMax`: escalate `merge-failed` with the queue's row count. With min past it: merge.
22. A refresh candidate in a `merge-failed` queue: no refresh, `merge-failed` reported. Before `NotBefore`: no refresh, hold `job`.
23. Each hold with its reason: version, access, `NotBefore` (`job`), `PaceUntil` (`pace`), not quiet, started within the quiet window (`startup`), a failed range read (`read`), G1 bad or unknown (`history`), G3 at 0 for a merge and for a refresh (`matching`), G4 at 0 for a merge only (`worker`).
24. Several holds at once on one queue: every reason is reported.
25. Stability: a bad guard reading or a `Reader` call over 1 s within 10 min holds a lane action; a drain uses the current reading and skips cutoff, quiet and `startup`.
26. `LastSlowRead` this tick, from a range page that took 1.2 s: hold `history`, no action this tick.
27. A guard read last tick but not this tick: not unknown. No reading for 2 ticks: unknown, held. Guards unread behind an old front that a person then clears: hold `quiet` for a full window from the first new reading.
28. A visibility front 30 d old (exempt) and a transfer front 2 h old: the transfer queue is the candidate.
29. The first queue in order held `quiet`, the second ready: the second acts.
30. Drain with an odd row mid-range: `Max` is the row before it, and the odd row is reported. Drain with `Through` above `Last`: `Max` is at most `Last`.
31. An escalation is reported while a hold applies.
32. Purity: the same input gives the same plan; shuffled input rows give the same plan.

## Rough numbers

- `Decide` is O(rows), at most 500 per queue: microseconds.
- At most one action per tick: 120 an hour per cluster, before guards.
