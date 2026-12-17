# Decision diagrams

How each decision shapes the flow. Where flipping a decision matters, the diagram shows the chosen behaviour and the alternative in an `alt` / `else` block. Decision IDs (D1 to D11) map to the Decisions sections of the component docs. Rendered on GitHub.

## Where it runs

```mermaid
flowchart LR
  subgraph CL["Self-hosted Temporal cluster"]
    L["temporal-dlq-redriver, one instance"]
    FE["Frontend: AdminService"]
    H["History"]
    M["Matching"]
    W["Worker service: runs the DLQ job workflow"]
    DB[("Postgres, MySQL or Cassandra: history-task DLQ")]
  end
  P["Prometheus"]
  AL["5 example alerts"]
  PE["A person: temporal-dlq-redriver drain, tdbg"]
  L -- "gRPC, TLS by default, 9 methods" --> FE
  FE --> H
  FE --> W
  H --> DB
  H --> M
  W --> H
  L -- "/metrics :9090" --> P
  H -- "dlq_writes" --> P
  P --> AL
  AL --> PE
  PE -- "drain, refresh-tasks, purge" --> FE
```

The lane's only dependency is the frontend. No Kubernetes API, no persisted state, no secret store; the chart is optional.

## The tick, with decision points

```mermaid
flowchart TD
  T["Tick, every 30 s (D1)"] --> LQ["ListQueues, page 100"]
  LQ --> SC{"Source and target both this cluster, category 1, 2 or 4? (D2)"}
  SC -- no --> OD["Escalate odd, never read"]
  SC -- yes --> MC{"Min changed, or the last read failed?"}
  MC -- yes --> FR["Read 1 front row and its namespace, cache its visibility_time (D3)"]
  MC -- no --> SK
  FR -- "read fails" --> HR["Hold read on this queue; 3 in a row at one min: escalate odd"]
  FR --> SK{"Front odd, or old and not exempt? (D4)"}
  SK -- yes --> EO["Escalate at the front, no more reads"]
  SK -- no --> G["DeepHealthCheck and DescribeCluster every tick while a front is fresh or exempt (D5)"]
  G --> CA{"Next candidate: a run to refresh, then non-exempt fronts, then exempt fronts, oldest first"}
  CA --> HO{"Held, or merge-failed?"}
  HO -- yes --> CA
  HO -- no --> RR["Read its first 500 rows with server page tokens, and their namespaces"]
  RR -- "read fails: hold read" --> CA
  RR --> DW["Decide walk (D6)"]
  DW -- "hold or nothing" --> CA
  DW -- merge --> PC["Pre-check DescribeDLQJob: a running job is foreign (D8)"]
  PC --> MJ["MergeDLQTasks, BatchSize 25, at most 500 rows (D7)"]
  MJ --> WT["Wait in the tick: Describe every 5 s, guards every 30 s, cancel at the deadline or on bad G1 (D8)"]
  DW -- refresh --> RF["RefreshWorkflowTasks, once per run (D9)"]
  DW -- escalate --> ES["Gauges and alerts (D11)"]
  WT --> OC["Outcome: ok records new runs in the repeat map, failed or cancelled counts"]
  RF --> OC
```

At most one action per tick: the candidate loop ends at the first merge or refresh, or when no candidate is left.

| ID | Decision | Doc |
|---|---|---|
| D1 | One 30 s tick; state in memory, re-derived after a restart | flow.md F1, F3 |
| D2 | Scope by exact queue name; everything else is `odd` | inspect.md I3, policy.md P7 |
| D3 | Row age from the row's own visibility_time | inspect.md I1 |
| D4 | Read the front only when min changes; skip old and odd fronts | inspect.md I2 |
| D5 | Guards from the frontend, read every tick while a front is fresh or exempt, stable for 10 min | policy.md P2 to P4 |
| D6 | The walk: stop before odd, repeat or old non-exempt rows; exemptions in auto too | policy.md P1, P5 |
| D7 | 500 rows per job, BatchSize 25 | execute.md E1 |
| D8 | Ownership by a pre-check; wait inside the tick; cancel at the deadline or on bad G1; never cancel a foreign job | execute.md E2, E3 |
| D9 | One refresh per run; no bypass refresh | execute.md E4, policy.md P6 |
| D10 | One instance per cluster, no single-writer lock | flow.md F2 |
| D11 | Five alerts; the new-park alert from the server's counter | operate.md O1 |

## The decide walk

```mermaid
flowchart TD
  S["Next row, in ID order from min, up to the queue's last ID"] --> O{"Undecodable, unknown task type, or namespace not found?"}
  O -- yes --> SO["Stop: odd"]
  O -- no --> RF{"Its run parked again after our refresh, or its refresh failed?"}
  RF -- yes --> SR["Stop: repeat"]
  RF -- no --> RM{"Its run parked again after our merge? By this row's category"}
  RM -- "yes, visibility" --> SR
  RM -- "yes, transfer or timer" --> OL{"The run's oldest visibility_time past 6 h?"}
  OL -- yes --> SA["Stop: old"]
  OL -- no --> RQ["Plan: refresh this run, the merge waits"]
  RM -- no --> AG{"Older than 6 h?"}
  AG -- no --> OK["Mergeable"]
  AG -- yes --> EX{"Visibility, DELETE_HISTORY_EVENT, or a run we refreshed?"}
  EX -- yes --> OK
  EX -- no --> SA
  OK --> CP{"500th row read, or the next row the 101st cleanup row?"}
  CP -- no --> S
  CP -- yes --> MG
  SO --> FT{"Stopped at the front?"}
  SR --> FT
  SA --> FT
  FT -- yes --> ESC["Escalate the reason with the queue's row count"]
  FT -- no --> MG["Merge min to the row before the stop; with cleanup rows in it, hold pace 5 min after"]
```

"Parked again" means a row of that run, in some queue, with an ID above that queue's last ID at our action, within 24 h of it.

## D1. State in memory

```mermaid
sequenceDiagram
  participant L as Lane, restarted
  participant F as Frontend
  Note over L: Memory empty. Start time counts as the last bad guard reading
  alt Chosen: re-derive from Temporal
    L->>F: ListQueues
    F-->>L: min per queue: drain progress
    L->>F: GetDLQTasks, 1 front row
    F-->>L: visibility_time: row age
    Note over L: Waits a full quiet window
    L->>F: DescribeDLQJob, the queue's latest job
    F-->>L: RUNNING, if a job survived
    Note over L: Running: foreign, wait it out, never cancel
  else Alternative: persisted state document
    L->>L: Read the document, resolve conflicts, check its schema
    Note over L: Reset, unreadable and conflict paths, Kubernetes API access, keyed hashes for IDs
  end
```

Effect: a restart forgets the repeat map, so a run that keeps re-parking can get one extra merge and one extra refresh. Everything else comes back from Temporal.

## D3. Row age

```mermaid
sequenceDiagram
  participant H as History
  participant Q as DLQ
  participant L as Lane
  H->>H: Task created at t0, visibility_time = t0
  H->>H: About 76 min of retries at the default 70 attempts
  H->>Q: Park, task unchanged
  alt Chosen: age from the row
    L->>Q: Read the front row
    Note over L: age = now - t0. Never younger than time since park
  else Alternative: park windows from probe history
    Note over L: Every probe recorded and persisted, to learn the park time within one tick
  end
```

Effect: the 6 h cutoff counts from when the task was due, so a retried task escalates about 4 h 45 min after it parked. A merged task gets a new visibility_time, so re-parks are caught by the repeat rule, not by age; the repeat entry keeps the run's oldest visibility_time for the cutoff.

## D5. Guards from the frontend, stable for the window

```mermaid
sequenceDiagram
  participant L as Lane
  participant F as Frontend
  Note over L,F: Parks stop, the quiet window starts
  loop Every tick while a front is fresh or exempt
    L->>F: DeepHealthCheck
    F-->>L: SERVING, NOT_SERVING, SERVING
    L->>F: DescribeCluster
    F-->>L: matching and worker ring member_count
  end
  alt Chosen: clean for the whole 10 min
    Note over L: The NOT_SERVING reading resets the window: hold history
  else Alternative: point-in-time reading
    L->>F: MergeDLQTasks between flaps
    Note over L: Rows re-park a retry cycle later and spend the refresh
  end
```

Effect: the lane waits for steady health, not a good moment. Ring membership stands in for pod readiness, without Kubernetes API access. A guard with no reading for 2 ticks is unknown.

## D7. Merge job batch size

```mermaid
sequenceDiagram
  participant W as DLQ job workflow
  participant H as History AddTasks
  participant DB as Database, 300 ms a call
  alt Chosen: BatchSize 25
    W->>H: Re-enqueue 25 rows
    H->>DB: Up to 25 sequential writes, about 7.5 s
    DB-->>W: Done inside the 15 s activity timeout
  else Alternative: BatchSize 100
    W->>H: Re-enqueue 100 rows
    H->>DB: Up to 100 sequential writes, about 30 s
    Note over W: 15 s timeout: the whole batch retries, up to 10 times
    Note over DB: G1 still SERVING: its 500 ms mean is not reached
  end
```

Effect: a slow but not failing database does not turn one merge into ten. Jobs stay at 500 rows.

## D8. Owning a job, waiting on it, and the worker going down

```mermaid
sequenceDiagram
  participant L as Lane
  participant F as Frontend
  participant Wk as Worker service
  L->>F: DescribeDLQJob, the queue's latest job
  alt Foreign: a job is RUNNING, whatever its max
    Note over L: notBefore +5 min, never cancelled
  else NotFound or ended: start ours
    L->>F: MergeDLQTasks
    F-->>L: Token for our new run
    L->>F: DescribeDLQJob
    F-->>L: MERGE, our max, StartTime: the deadline is set
    Note over Wk: Goes down: the job stalls
    loop Every 5 s, blocking the tick, guards every 30 s
      L->>F: DescribeDLQJob
      F-->>L: Error: the query needs the worker
    end
    L->>F: CancelDLQJob at the deadline or on a bad G1 reading, no Describe first
    F-->>L: Terminated: cancelled, failure counted at the deadline, not on a bad G1
    Note over L: A second in a row escalates merge-failed
  end
```

Effect: a stuck job holds the instance for about 5 min. G4 holds new merges while the worker ring is empty. A person's tdbg merge with the same max is still foreign.

## D9. Repeat ladder

```mermaid
sequenceDiagram
  participant L as Lane
  participant H as History
  H-->>L: Run parks, first time
  L->>H: Merge with its queue
  alt Parks again within 24 h in transfer or timer, oldest visibility_time under 6 h
    H-->>L: Parks again
    L->>H: RefreshWorkflowTasks, once
    alt Parks again within 24 h of the refresh, or the refresh failed
      Note over L: Escalate repeat
    else No new park
      Note over L: Done, its old rows merge at any age
    end
  else Parks again within 24 h in transfer or timer, oldest visibility_time past 6 h
    Note over L: Escalate old
  else Parks again within 24 h in visibility
    Note over L: Escalate repeat, visibility skips refresh
  else Parks again after 24 h
    Note over L: New cause: starts over at merge
  end
```

Effect: a poison run reaches a person after at most two park cycles. The ladder is memory only, so a restart can add one merge and one refresh.

## D10. One instance per cluster

```mermaid
sequenceDiagram
  participant A as Instance A
  participant B as Instance B, during a partition
  participant F as Frontend
  alt Chosen: one replica, no lock
    A->>F: DescribeDLQJob on transfer: none running
    A->>F: MergeDLQTasks on transfer
    B->>F: DescribeDLQJob on transfer
    F-->>B: RUNNING: A's job, one job per queue
    Note over B: Foreign: B waits it out, never cancels
    B->>F: MergeDLQTasks on visibility
    Note over A,B: Worst case: two jobs on two queues at once
  else Alternative: a Lease
    B->>B: Lease held by A: idle
    Note over A,B: Kubernetes API access, renewals and RBAC, to prevent a rare, bounded overlap
  end
```

## Person drain

```mermaid
sequenceDiagram
  actor P as Person
  participant D as temporal-dlq-redriver drain
  participant F as Frontend
  alt Chosen: foreground command
    P->>D: drain --category 1 --through ID
    D->>F: Read up to 10 pages of 100 from min
    D-->>P: The plan: rows per type, odd rows, jobs, cleanup jobs
    P->>D: The same with --write
    Note over D: --through above the last ID is clamped to it
    loop Until min passes ID, or an odd row
      D->>F: DeepHealthCheck, DescribeCluster
      D->>F: Read the job's first 500 rows
      D->>F: DescribeDLQJob pre-check: a running job is waited out
      D->>F: MergeDLQTasks, at most 500 rows, BatchSize 25
      D->>F: DescribeDLQJob every 5 s, cancel at the deadline
    end
    Note over P,D: Interrupt and re-run at any point: min is the progress
  else Alternative: requests queued for the lane
    P->>D: Exec into the lane pod, append a request to persisted state
    Note over D: Request queue, exec access, progress tailing
  end
```

## D11. Signals to alerts

```mermaid
flowchart LR
  DW["Server dlq_writes, in-scope categories, 20 min old"] --> A1["1 New parks not cleared"]
  RW["Lane rows per category"] -- "unless empty" --> A1
  EO["Escalated rows, reason old, configured mode auto"] --> A2["2 Old rows"]
  ER["Escalated rows: repeat, merge-failed, odd"] --> A3["3 Needs a person, 30 min"]
  LP["Last good probe, target up"] --> A4["4 Lane down, 15 min"]
  HL["Holds other than quiet and pace"] --> A5["5 Held, 1 h"]
```

Effect: alert 1 keeps firing when the lane is down, because it starts from the server's own counter. Alert 5 catches a lane that runs but has stopped acting.
