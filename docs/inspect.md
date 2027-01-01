# inspect

Drill-down of the read half of `internal/lane` (component 2 in [plan.md](plan.md)): reading the DLQ, row age, cost rules and scope. Server facts are from Temporal v1.30.4 source, paths relative to `go.temporal.io/server@v1.30.4`.

## TL;DR

Every tick the lane makes one ListQueues call; it reads one front row and its namespace when a queue's min changes, reads guards every tick while any front is fresh or exempt, and reads up to 500 rows of the chosen queue just before acting. A row's age is the read time minus the visibility_time in its own task blob, which only ever errs older, so the lane needs no history of its own. A row whose namespace no longer exists is `odd`, and a queue that can't be read holds alone. Only queues whose source and target are both this cluster, in categories transfer, timer and visibility, are ever read; every other queue is counted and escalated `odd`.

## What the server gives us

| Fact (v1.30.4) | Consequence |
|---|---|
| On SQL, `ListQueues` is one metadata query plus one primary-key max(message_id) lookup per queue. It returns name, last and count; min is `last - count + 1` (`common/persistence/sql/queue_v2.go:402-464`, `service/frontend/admin_handler.go:2240-2265`) | A probe costs 1 + Q tiny queries, Q being the number of DLQ queues |
| On Cassandra the metadata query is a filtered scan of the `queues` table (`ALLOW FILTERING`), plus one partition read per queue (`common/persistence/cassandra/queue_v2_store.go:40, 436-515`) | Still small: that table holds one row per queue |
| `ListQueues` returns a next-page token whenever the page held any queue, even a short page (`sql/queue_v2.go:426-430`) | Follow a token only when the page was full |
| On SQL the max lookup is `FOR UPDATE`, the same row lock a park takes (`sql/queue_v2.go:53-78, 443`) | A probe and a park briefly take turns |
| `GetDLQTasks` with no token reads from the queue's min; a server token resumes at the last read ID + 1 (`common/persistence/queue_v2_util.go:19-60`) | The front read and the range read use only server tokens; the lane never builds one |
| Range delete never removes the last row (`queue_v2_util.go:138-152`, shared by SQL and Cassandra) | IDs stay monotonic after a full drain |
| A row holds message_id, shard_id and the task blob (`queues.proto:39-48`). The blob is the task's own serialized proto, visibility_time included (`common/persistence/serialization/task_serializer.go:441, 992, 1059` for an activity, a cleanup timer and a visibility start) | Row age comes from the row itself |
| Admin DLQ reads are served by history, on its main persistence pool (`admin_handler.go:2055, 2249`) | Every read competes with task processing: read as little as possible |
| Server error messages can carry workflow and run IDs (`sql/execution.go:222`) | Log gRPC codes, never messages |
| A task parks after `history.TaskDLQUnexpectedErrorAttempts` failures (default 70, about 76 min with back-off up to 3 min); terminal and data-loss errors park on the first failure (`common/dynamicconfig/constants.go:2515-2519` at v1.30.8; `service/history/queues/executable.go:491-509, 566-585`) | Time to park is per cluster and per error. "Fresh" does not imply "failed for an hour" |
| AddTasks looks the namespace up first (`service/history/shard/context_impl.go:860-864`); a missing one is NamespaceNotFound, gRPC NotFound (`go.temporal.io/api@v1.62.2/serviceerror/namespace_not_found.go:42`), which the DLQ job treats as non-retryable (`service/worker/dlq/workflow.go:415-425`). RefreshWorkflowTasks also returns NotFound for a missing namespace (`admin_handler.go:1555-1558`) | A row of a deleted namespace fails every job that covers it, and a refresh's NotFound then says nothing about the run |
| AdminService GetNamespace by ID reads namespace metadata from persistence, not the cache, and returns NotFound for a missing namespace (`admin_handler.go:2003-2015`; `common/persistence/sql/metadata.go:102`, `common/persistence/cassandra/metadata_store.go:306-313`) | One cheap call per namespace tells the lane which rows are `odd` before any merge |
| An undecodable row fails its whole GetDLQTasks page, returned as Unavailable (`common/persistence/history_task_queue_manager.go:128-133`, `service/history/api/getdlqtasks/api.go:40-46`) | A read failure is about one queue: it holds that queue only |

## The read step

1. **Probe.** One `ListQueues` for the history-task DLQ, page size 100. Follow the token only on a full page. Per queue: last, count, min. When last changes, record the time: the quiet window starts there.
2. **Scope.** Classify each queue by exact name ([Scope](#scope)). Out-of-scope queues stop here: counted, escalated `odd`, never read.
3. **Front.** For each in-scope queue whose min changed, or whose last read failed, `GetDLQTasks` with no token and page size 1. Decode the row and look its namespace up with `GetNamespace` by ID (the front is a range of one row). Cache its visibility_time, task type, run and whether it is odd.
4. **Skip.** `Decide` on the cached fronts. An odd front, or an old one that is not exempt, escalates with no further reads; the other queues are candidates, in the order in [policy.md](policy.md#which-queue-acts).
5. **Guards.** Every tick while any front is fresh or exempt, or its last read failed and it is not yet escalated: `DeepHealthCheck` and `DescribeCluster` ([policy.md](policy.md#guards)). Also every 30 s during a job wait.
6. **Range.** For the first candidate that is not held: `GetDLQTasks` from min with the server's page tokens, pages of 100, up to 5 pages, keeping the first 500 rows and dropping any above the queue's last ID. Then `GetNamespace` once per distinct namespace not yet looked up this tick, and `Decide` on those rows. A hold or no action moves on to the next candidate in the same tick.

**Read failures.** A GetDLQTasks failure, a GetNamespace failure for a row it returned, or no rows while ListQueues counts some, holds only that queue (`read`); the other queues go on. The next tick re-runs the read that failed, the front read or the range read, before Decide. The count resets only when that same read succeeds or min moves, so a corrupt row in the middle of a range, behind a readable front, still counts up. Three in a row at the same min escalate that queue `odd`. Any other `Reader` call that fails or takes over 1 s, and a GetDLQTasks or GetNamespace call that takes over 1 s, holds lane actions for 10 min ([policy.md](policy.md#guards)).

`DescribeCluster` is also read at start, before the first classification: it supplies `cluster_name` and `server_version`. If it fails, `run` serves `/metrics` and asks again once a tick until it answers, while `plan` and `drain` exit ([flow.md](flow.md#f6-a-lane-started-during-a-frontend-outage-waits)).

## Row age

`age = max(0, TakenAt - visibility_time)`, from the decoded task blob. A visibility_time in the future, from clock skew, counts as age 0.

- **The DLQ keeps the task as it was.** The DLQ writer enqueues the task object unchanged (`service/history/queues/dlq_writer.go:89-95`).
- **visibility_time is the task's creation or due time.** It is set when the task key is assigned: now for immediate tasks (transfer, visibility), the due time for timers, or now if that due time has passed (`service/history/shard/task_key_generator.go:64-96`).
- **It only errs older.** A task can't run before it's due, so it can't park before its visibility_time: age is at least the time since park. A task that parks after 70 attempts already shows about 76 min of age; one that parks on a terminal error shows almost none.
- **Merged rows restart the clock.** A merge re-adds the task through history, which assigns a new key: transfer and visibility tasks get visibility_time = now, and past-due timers are re-stamped to now (`task_key_generator.go:70, 76-94`). A row that parks again after our merge therefore looks young. The repeat rule, not the age rule, covers it, with the run's oldest visibility_time kept in its repeat entry ([policy.md](policy.md#repeats)).
- **Backlog is simply old rows.** No baseline, no origin label: a row older than the cutoff is old, whenever it arrived.

## Cost rules

- Every tick: one `ListQueues`, page size 100. Don't follow a token on a short page.
- When a queue's min changes, read one front row (`GetDLQTasks` from min) and its namespace, and cache its age.
- Skip a queue whose cached front is odd, or past the cutoff and not age-exempt, without reading anything.
- Read guards every tick while any cached front is fresh or exempt, and every 30 s during a job wait. Reading through the quiet window is what lets the 10 min stability rule see a guard that flapped; a guard with no reading for 2 ticks counts as unknown, and guards left unread behind an escalated front restart the window ([policy.md](policy.md#p11-the-quiet-window-counts-only-watched-time)).
- Just before acting, read the chosen candidate's first 500 rows from min with the server's own page tokens, pages of 100. A candidate that yields a hold or no action passes the turn, so a tick can read more than one range.
- `GetNamespace` once per distinct namespace in a range just read, cached for the tick.
- An idle cluster with a stuck backlog costs one `ListQueues` (1 + Q primary-key lookups on SQL) per tick.

| Call | Database work | When |
|---|---|---|
| ListQueues | 1 + Q primary-key lookups on SQL; a filtered scan of the small `queues` table plus Q partition reads on Cassandra | every tick |
| GetDLQTasks, 1 row | one primary-key range read | a queue's min changed, or its last read failed |
| GetNamespace | one primary-key read of namespace metadata on SQL, two on Cassandra | with each front read, and once per distinct namespace in a range read |
| DeepHealthCheck | none: fan-out to every history host, each answering from its own metrics (`admin_handler.go:260-271`, `service/frontend/health_check.go:48-104`) | every tick while a front is fresh or exempt; every 30 s during a job wait |
| DescribeCluster | membership from memory plus one primary-key read of cluster metadata (`admin_handler.go:1017-1071`; `sql/sqlplugin/postgresql/cluster_metadata.go:22`) | with the guards, and at start until it answers |
| GetDLQTasks, up to 5 pages of 100 | primary-key range reads | per candidate tried, before an action |

## Scope

- **In scope:** queues whose source and target are both the `cluster_name` from DescribeCluster, in categories transfer (1), timer (2) and visibility (4) (`service/history/tasks/category.go:21-27`).
- **How.** `ListQueues` returns names only. The server names a queue `<category>_<source>_<target>_<hash>`, the hash being the first 8 characters of base64(sha256(sha256(source) + sha256(target))) (`common/persistence/history_task_queue_manager.go:228-248`). The lane builds that name for each in-scope category and compares exactly; a fixture test pins the format. It never splits names on `_`: cluster names may contain it, which is why the hash exists (`history_task_queue_manager.go:19-21`).
- **Everything else** (replication, cross-cluster, outbound (7), unknown categories, a name that matches nothing) is reported in `temporal_dlq_rows` and escalated `odd`. It is never read and never merged.
- **The DLQ key** for MergeDLQTasks is `{category, source: cluster_name, target: cluster_name}`, the same key.
- **Passive namespaces** in a multi-cluster setup: whether their parked tasks merge the same way is unverified ([plan.md](plan.md#open)).

## Security

- **Read-only by construction.** The read step holds a `Reader` only.
- **Blobs are untrusted input.** A decode failure or an unknown task type is `odd`, never a crash.
- **Raw IDs stay in process memory.** Decoded rows live for one tick; the repeat map keeps run keys for 24 h. Never in logs, metrics or errors. GetNamespace's answer is kept as found or not found; the response, which names the namespace, is dropped.
- **Logs** carry counts, categories, task types, message IDs and ages, plus gRPC codes for errors. Message IDs identify a DLQ row, not a workflow.
- **No reveal command.** A person who needs raw tasks uses tdbg with their own access.

## Decisions

### I1. Row age from the task's own visibility_time

| Option | Cost |
|---|---|
| **visibility_time from the blob (chosen 30 Nov 2026)** | Errs older by however long the task retried before parking: about 76 min at the default attempts, so a retried task escalates about 4 h 45 min after it parked |
| Park windows from the lane's own probe history, plus the earliest visibility_time seen per run | Persisted probe history and a per-run record, with restart and reset paths, to gain about an hour of precision |

**Would change if** a cluster tunes the attempts so high that time to park approaches the cutoff; then raise `--cutoff` for that cluster.

### I2. Read the front only when min changes, and skip old fronts

| Option | Cost |
|---|---|
| **One front row per min change; old, non-exempt fronts are skipped with no reads (chosen)** | Rows behind an old front are not looked at until a person moves the front |
| Read new rows as they arrive, behind any front | Reads scale with parks on a queue nothing can merge |

**Would change if** a bypass refresh is built; it needs the rows behind the front.

### I3. Scope by exact queue name

| Option | Cost |
|---|---|
| **Exact match against the name the server builds for (category, cluster, cluster) (chosen)** | Re-implements an 8-line server function, pinned by a fixture test |
| Parse names on `_` | Wrong for cluster names that contain `_` |
| Merge every queue the server lists | Replication and cross-cluster queues need another key and another review |

**Would change if** the server's ListQueues starts returning the key fields.

### I4. Message IDs may appear in logs

Namespace, workflow and run IDs never do. **Would change if** message IDs become joinable to workflows outside admin access.

## Tests, in TDD order

Through the public read step with a fake `Reader` and a fake clock:

1. Nothing changed: exactly one ListQueues; no GetDLQTasks; no guard reads.
2. A short ListQueues page that carries a token: the token is not followed.
3. Min changed: exactly one GetDLQTasks of one row, with no token, and one GetNamespace; its visibility_time, type, run and namespace answer are cached.
4. An old, non-exempt cached front: no further reads, no guard reads; escalated `old`.
5. Age: a transfer row whose visibility_time is 7 h old is old; a visibility row of the same age is exempt; a visibility_time in the future is age 0.
6. Guards: not read while no front is fresh or exempt; read every tick while one is, and through a failed front read.
7. Range read: starts with no token, follows only server tokens, pages of 100, at most 5 pages; the first 500 rows kept, rows above the queue's last ID dropped; one GetNamespace per distinct namespace per tick.
8. Scope: queues named for this cluster in categories 1, 2 and 4 are in scope; a replication queue, an outbound queue, a cross-cluster name and an unparseable name are counted and escalated `odd`, never read.
9. Queue-name fixture: built names equal names generated by the server's code, for cluster names with and without `_`.
10. An undecodable blob, an unknown task type, or a namespace GetNamespace reports NotFound: `odd`, no crash.
11. A GetDLQTasks failure, or a GetNamespace failure for a row it returned, holds that queue `read` and no other; the next candidate is read in the same tick; three failures in a row at the same min escalate the queue `odd`, including a range read that keeps failing behind a front that reads fine. A GetNamespace that takes over 1 s still holds lane actions.
12. Known workflow IDs and namespace names appear in no log line or metric, error paths included.

## Rough numbers

- Idle cluster: 120 ListQueues an hour, each 1 + Q primary-key lookups on SQL.
- Per fresh park: 1 front read and 1 GetNamespace, about 40 guard calls through a 10 min quiet window (half of them DescribeCluster, one primary-key read each), up to 5 range pages and a GetNamespace per distinct namespace in them.
- Memory: one cached front row per queue; at most 500 decoded rows during an action.

## Open, to settle in e2e

- Whether these reads changed between 1.30.4 and 1.30.8.
- The Postgres cost of the `FOR UPDATE` max lookup at one probe per 30 s.
