# operate

Drill-down of components 5 to 8 in [plan.md](plan.md): connection and configuration, deploy, telemetry, example alerts, runbooks and the e2e harness. Server facts are from Temporal v1.30.4 source, paths relative to `go.temporal.io/server@v1.30.4`.

## TL;DR

The lane dials one frontend, TLS-verified unless `--insecure`, with an optional bearer token, and needs a system admin claim; every threshold is a flag, and the few fixed counts are listed as constants. It ships as an image, binaries and a Helm chart with one replica and no Kubernetes API access, exports ten `temporal_dlq_` metrics and five example alert rules, and has runbooks for a backlog drain, each escalation, a long hold, lane down and purge. An e2e harness on Temporal v1.30 to v1.33 runs 14 scenarios on Postgres, and scenarios 1, 2 and the planted-row ones on Cassandra, with no failpoints.

## Connection

| Flag | Meaning |
|---|---|
| `--address` | `host:port` of a frontend that serves AdminService |
| `--tls-ca` | CA bundle used to verify the server; the system roots when unset |
| `--tls-cert`, `--tls-key` | Client certificate for mTLS |
| `--tls-server-name` | The name to verify, when it differs from the address |
| `--token-file` | A bearer token for authorizers, sent as `authorization: Bearer <token>` |
| `--insecure` | Plaintext. The only way to turn TLS off |

- **Secure by default.** TLS verification is on unless `--insecure`; there is no flag that keeps TLS but skips verification. `--token-file` together with `--insecure` is refused, so a bearer token never travels in plaintext.
- **Rotation.** The client key pair is read at start, so a pair that does not load stops the lane there. It is read again on every TLS handshake, so a rotated certificate is presented from the next connection (`internal/admin/admin.go:88-99`). The frontend closes each connection after `frontend.keepAliveMaxConnectionAge`, 5 min by default (v1.30.8 `service/frontend/fx.go:235`, `common/dynamicconfig/constants.go:838-840`). A pair that stops loading after start, such as a file renamed in the Secret, fails every new connection: calls fail Unavailable and alert 4 fires, until the files load again. Write the cert and key together, as a Secret volume does. The token file is read on every call (`admin.go:117-123`). The CA bundle is read once at start: a new CA needs a restart.
- **Permission.** Every AdminService method has cluster scope and admin access (`common/api/metadata.go:210-211`). With the default authorizer that means a system admin claim (`common/authorization/default_authorizer.go:47-61`). All nine of the lane's methods are AdminService.
- **What limits the lane.** An admin claim allows every AdminService method, purge included. The limit is in code: the `Reader` and `Writer` split, no purge or AddTasks symbol, the allowlist interceptor, and no `Writer` in dry-run ([flow.md](flow.md#admin-client)).
- **Temporal Cloud** is unsupported: it exposes no AdminService.

## Configuration

| Flag | Default | Meaning |
|---|---|---|
| `--mode` | `dry-run` | `dry-run` or `auto` |
| `--tick` | `30s` | One cadence for everything |
| `--cutoff` | `6h` | Age past which a non-exempt row goes to a person |
| `--quiet` | `10m` | No new park in the queue for this long; also the guard stability window, the startup hold after each start and the access hold after a denied write |
| `--job-rows` | `500` | Rows per merge job |
| `--batch-size` | `25` | Server BatchSize per job |
| `--job-deadline` | `5m` | From the later of the job's server StartTime and our first successful Describe to CancelDLQJob |
| `--cleanup-rows` | `100` | Most `DELETE_HISTORY_EVENT` rows per job |
| `--cleanup-pause` | `5m` | Hold `pace` this long after a job holding such rows, whatever its outcome |
| `--repeat-window` | `24h` | How long after our action a park counts as a repeat |
| `--slow-read` | `1s` | A `Reader` call slower than this holds lane actions for the quiet window |
| `--poll` | `5s` | DescribeDLQJob interval while a job runs |
| `--allow-untested-version` | off | Allow writes on a server version outside the tested range |
| `--metrics-addr` | `:9090` | Where `/metrics` is served |
| `--category` | none | `drain` only: 1, 2 or 4 |
| `--through` | none | `drain` only: the last message ID to merge; clamped to the queue's last ID |
| `--write` | off | `drain` only: merge; without it `drain` prints the plan |

An argument that is not a flag is refused, and an on/off flag takes its value after `=`: `--write=false`, not `--write false`.

**Constants, not flags:** two failed or cancelled jobs in a row for `merge-failed`; three read failures in a row at one min for `odd`; a guard with no reading for 2 ticks is unknown; guards every 30 s during a job wait; `NotBefore` of 5 min after a foreign job; drain's plan reads at most 10 pages of 100.

**Time to park is per cluster.** It depends on `history.TaskDLQUnexpectedErrorAttempts` (default 70, about 76 min with back-off up to 3 min; `common/dynamicconfig/constants.go:2515-2519` at v1.30.8). A cluster with another value parks sooner or later, so its rows reach the cutoff after a different time in the DLQ. Terminal errors park on the first failure whatever the setting.

## Persistence backends

| Backend | What the lane relies on | Source |
|---|---|---|
| Postgres, MySQL | IDs allocated as max + 1; front-only range delete; count is `last - min + 1` | `common/persistence/sql/queue_v2.go:62-77, 260-272, 463`; MySQL shares the SQL code |
| Cassandra | The same: max + 1, the same delete helper, the same count. The delete runs before min advances, so jobs are capped by rows read, not by arithmetic on min | `common/persistence/cassandra/queue_v2_store.go:111-131, 244-300, 285-296, 436-465` |

The e2e matrix runs Postgres and Cassandra. `history.TaskDLQEnabled` defaults to true; its upstream description wrongly says the DLQ is only implemented for Cassandra (`common/dynamicconfig/constants.go:2509-2514` at v1.30.8).

## Deploy

The repo ships an image, `ghcr.io/tczhao/temporal-dlq-redriver`, built from `Dockerfile`, and a Helm chart in `deploy/chart`, published as `oci://ghcr.io/tczhao/charts/temporal-dlq-redriver`. Outside Kubernetes the same binary runs as a container or a plain process; it needs nothing but the frontend.

| Object | Notes |
|---|---|
| Deployment | `replicas: 1`, `strategy: Recreate`, `automountServiceAccountToken: false`, `terminationGracePeriodSeconds: 30`; the `run` command |
| Service | Port `metrics` 9090, `/metrics` |
| ServiceMonitor | Optional, `serviceMonitor.enabled`. Its `jobLabel` makes the job `temporal-dlq-redriver` whatever the release name, the job alert 4 matches |
| NetworkPolicy | Optional, `networkPolicy.enabled`, ingress only: scrapes on 9090 from the namespace `networkPolicy.scrapeNamespace` names. Egress stays open |

| Value | Default | Becomes |
|---|---|---|
| `image.repository`, `image.tag`, `image.digest` | `ghcr.io/tczhao/temporal-dlq-redriver`, the chart's `appVersion`, none | The image. Set the digest from the release notes to deploy by digest |
| `mode` | `dry-run` | `--mode` |
| `address`, `insecure`, `tls.serverName` | none | `--address`, `--insecure`, `--tls-server-name` |
| `secretName` | none | An existing Secret, mounted read-only at `/etc/temporal-dlq-redriver` |
| `imagePullSecrets` | none | Names of existing docker-registry Secrets, for pulling the image from a private registry |
| `tls.ca`, `tls.cert`, `tls.key`, `tokenFile` | none | File names in that Secret, passed as `--tls-ca`, `--tls-cert`, `--tls-key`, `--token-file` |
| `extraArgs` | none | Any other flag, after the ones above |
| `nodeSelector`, `tolerations`, `affinity` | none | The pod's fields of the same name |
| `metricsPort` | 9090 | `--metrics-addr` and the Service port |
| `serviceMonitor.labels` | none | Extra labels on the ServiceMonitor, for a Prometheus that selects by label; kube-prometheus-stack wants `release: <its release name>` by default |

No Role or RoleBinding. The chart creates no Secret. Pod security: `runAsNonRoot` (the image's user is distroless `nonroot`, 65532), `readOnlyRootFilesystem`, `allowPrivilegeEscalation: false`, all capabilities dropped, seccomp `RuntimeDefault`. Requests 20m CPU and 64Mi memory, limit 128Mi; measure and adjust.

**Run exactly one instance per cluster.** There is no Lease. A second instance, from a node partition or a manual scale-up, can at worst run a second job on a different queue: the server allows one job per queue, and refresh is idempotent.

### Release

`.github/workflows/release.yml` runs the unit tests and the e2e matrix and builds the binaries, the image and the chart (with `helm lint` and `helm template`), then publishes once all of them pass. It publishes only on a tag push, or on a manual run on a tag with `publish: true`; a manual run without it runs e2e, builds everything and pushes nothing.

| Piece | Choice |
|---|---|
| Trigger | A tag `vX.Y.Z` pushed on the default branch. The publish job refuses a tag whose commit is not on `main` (`release.yml:110-115`) |
| e2e | The [e2e](#e2e) matrix, called from `e2e.yml` through `workflow_call`; the publish job needs it (`release.yml:33-34`, `:100`), so a failed or cancelled leg publishes nothing. It runs beside the builds; its wall time is in [Setup](#setup). A called workflow sees its caller's `github` context, so its concurrency group is `e2e-release-<ref>`, apart from a nightly or dispatched run's `e2e-e2e-<ref>` (`e2e.yml:16-18`): neither cancels the other. A later release run on the same ref, such as a `publish=true` dispatch while the tag run's e2e is in progress, cancels the earlier run's e2e, so only the later run can publish |
| Image | `ghcr.io/tczhao/temporal-dlq-redriver:vX.Y.Z`, multi-arch (amd64, arm64): a static Go binary (`CGO_ENABLED=0`, `-trimpath`, `main.version` from the tag) on `gcr.io/distroless/static-debian13:nonroot`. Both base images are pinned by digest. The release notes give the image digest; deploy by digest |
| Binaries | `temporal-dlq-redriver-<os>-<arch>` for linux and darwin, amd64 and arm64, with `checksums.txt` (sha256), on the GitHub release: `drain` runs on an operator's machine |
| Chart | `deploy/chart`, packaged with version `X.Y.Z` and `appVersion` `vX.Y.Z`, so its default image tag is the image of the same release; pushed to `oci://ghcr.io/tczhao/charts` |
| Release notes | In order: the body of the tag's message, the tested server range, the image digest, and GitHub's list of the pull requests merged since the last release ([O6](#o6-release-notes-come-from-the-tag-and-the-pull-request-titles)) |
| Server range | The release notes state the tested range, read from `testedMinors` in `internal/lane/tick.go`, the range the version gate allows: v1.30.x, v1.31.x, v1.32.x and v1.33.x. To add a minor, add it there and to the `minor` matrix in `e2e.yml`, and let e2e pass |
| Build | Go from `go.mod`, 1.26.12, in CI and in the image's build stage; CI fails if the two differ. The server module needs `go 1.25.8` or later (`go.mod:3`) |
| Updates | Dependabot opens up to four pull requests a week: Go modules, actions, the `Dockerfile`'s images and the compose files' images (`.github/dependabot.yml`). `dependabot-merge.yml` runs e2e on each and merges it if e2e and CI pass. By hand: a Go release, the promtool image in `ci.yml` and the Temporal images. A Go release changes `go.mod`, `Dockerfile` and `examples/demo/compose.yaml` in one pull request; until it is merged, Dependabot's two image pull requests fail CI, which wants the three to match. `temporal-releases.yml` fails weekly while a Temporal release is missing from the e2e matrix |
| Licences | `LICENSE` (MIT) and `THIRD_PARTY_NOTICES`, at `/` in the image and on the release. `scripts/notices.sh` writes the notices: for every module `go list -deps` finds in the binary, its path, version, licence and NOTICE files from the module cache, MIT for `go.temporal.io/server` (the proto packages compiled in) and `go.temporal.io/api`. It fails if a module has no licence file |
| Permissions | `contents: read`; only the publish job gets `contents: write` and `packages: write`, through `GITHUB_TOKEN` |

To cut a release:

1. Dry-run the release on the commit: `gh workflow run release.yml --ref main`, and wait for green. It runs the e2e matrix, builds everything and pushes nothing. The tag run gates on e2e too; the dry run finds a failure before a tag exists.
2. Tag the commit and push the tag: `git tag -s vX.Y.Z <sha> -F <file>`, `git push origin vX.Y.Z`. The file's first line is a summary; after a blank line, say what a person must do to upgrade, such as copying changed alert rules: the release notes open with it. Git drops lines that start with `#`, so use bold text, not headings. The publish job refuses a tag whose commit is not on `main`.
3. If an e2e leg or the publish job fails, re-run the failed jobs, or run `gh workflow run release.yml --ref vX.Y.Z -f publish=true`, which runs e2e again first. If an e2e leg still fails on a re-run, the tagged commit is broken: fix it on `main` and cut a new tag. The failed tag published nothing.

## Telemetry

### What the server already emits

| Metric | Labels | Tells us | Source |
|---|---|---|---|
| `dlq_writes` counter | `task_category`, `namespace_state` | every park, in real time | `service/history/queues/dlq_writer.go:105-109`, `common/metrics/metric_defs.go:1052-1055` |
| `dlq_message_count` gauge | `task_category` | depth, but only every 3 h | `common/persistence/dlq_metrics_emitter.go:18, 114` |
| `task_terminal_failures` counter | | tasks heading to the DLQ | `metric_defs.go:822-825` |
| `task_dlq_failures` counter | | tasks that failed to reach the DLQ and keep retrying in memory | `metric_defs.go:826-829` |
| `task_errors` counter | | unexpected task errors | `metric_defs.go:818-821` |

Prometheus sees this counter as `dlq_writes` on the server's default metrics framework. With `framework: opentelemetry` it is `dlq_writes_total`, unless `withoutCounterSuffix: true` is set (`common/metrics/opentelemetry_provider.go:71-72`, the same in 1.30 to 1.33). The example alert uses `dlq_writes`, so it never fires on a server that adds the suffix until you change the name. Nothing reports row age or our actions.

### What the lane emits

Prometheus `/metrics` on port 9090 (`--metrics-addr`, default `:9090`).

| Metric | Type | Labels |
|---|---|---|
| `temporal_dlq_rows` | gauge | `task_category` |
| `temporal_dlq_oldest_age_seconds` | gauge | `task_category` |
| `temporal_dlq_escalated_rows` | gauge | `reason`: old, repeat, merge-failed, odd |
| `temporal_dlq_holds` | gauge, 1 or 0 | `reason`: version, access, job, pace, quiet, startup, read, history, matching, worker |
| `temporal_dlq_job_rows` | gauge | `task_category`: transfer, timer, visibility |
| `temporal_dlq_job_merged_rows` | gauge | `task_category`: transfer, timer, visibility |
| `temporal_dlq_actions_total` | counter | `action`: merge, refresh; `result`: ok, failed, cancelled, gone |
| `temporal_dlq_admin_errors_total` | counter | `method`: the nine allowlisted; `code`: gRPC codes |
| `temporal_dlq_last_probe_timestamp_seconds` | gauge | |
| `temporal_dlq_info` | gauge, 1 | `mode`, `version`, `server_version` |

`result` has the four values in the table: only a merge ends `cancelled`, and only a refresh ends `gone` (NotFound: the run no longer exists). `holds` is 1 for a reason while any queue has that hold. `info{mode}` is the configured mode, even while the version gate forces dry-run. `task_category` takes the server's own names (transfer, timer, visibility) plus `other` for every out-of-scope queue, so alert 1 can join the lane's rows with the server's `dlq_writes` for the in-scope categories. `rows` is absent until the first good probe, so a lane that has not read the DLQ yet never reports a queue empty and alert 1 still fires. `oldest_age_seconds` is the cached front's age. `escalated_rows` counts the rows of queues blocked at the front, by the front's reason. `job_rows` is the size of our running merge job and `job_merged_rows` the rows the server reports merged so far, updated after each batch; both are 0 when no job runs, and their difference is what is left. Every label comes from a closed set; `info` carries the two version strings, one value each. No namespace, workflow, run or message ID is ever a label.

NotFound is an answer, not an error, for DescribeDLQJob (no job yet), GetNamespace (a deleted namespace) and RefreshWorkflowTasks (the run is gone): `admin_errors_total` and the `admin error` log line skip it for those three.

### Logs

JSON to stdout. The logger keeps an allowlist of fields (time, level, msg, queue, in_scope, task_category, task_type, min_id, max_id, front_id, message_id, rows, age, method, code, action, result, reason, mode, through, jobs, cleanup_jobs, next_check, merged, version, server_version) and drops anything else. Server errors are logged as method and code only. Volume: one line per change, a few KB a day. A lane's first lines say what it connected to (`connected`: mode, version, server_version) and what it found: one `queue` line per queue, and `the DLQ is empty` when no row is parked. `connected` is logged again when the server's version changes. On a version outside the tested range, unless `--allow-untested-version` is set, a warning follows it at once; the `version` hold itself shows only once rows are parked. While our merge job runs, a `job progress` line (task_category, merged, rows) is logged each time the merged count changes, about 20 for a 500-row job; it is how `drain`, which serves no `/metrics`, shows progress.

## Example alerts

Five rules ship in `deploy/alerts/` as an example Prometheus rule file. They assume one Prometheus per cluster; where one Prometheus scrapes several, add the cluster label to every `by` and `on`.

| # | Alert | Expression | For | Why |
|---|---|---|---|---|
| 1 | New parks not cleared | `(sum by (task_category) (increase(dlq_writes{task_category=~"transfer\|timer\|visibility"}[6h] offset 20m)) > 0 or sum by (task_category) (last_over_time(dlq_writes{task_category=~"transfer\|timer\|visibility"}[6h] offset 20m) unless dlq_writes offset 6h20m) > 0) unless on (task_category) max by (task_category) (temporal_dlq_rows) == 0` | | Parks between 6 h 20 min and 20 min ago, and the queue is not reported empty. Built from the server's counter, so it fires even when the lane is down. A history host creates its series when it first parks a task, at 1, and `increase()` sees no change in that: the half after `or` finds series that are new in the window. On a server that uses the OpenTelemetry metrics framework, use `dlq_writes_total` in all three places ([names](#what-the-server-already-emits)). In-scope categories only: the server labels the others `outbound`, `replication` and so on, while the lane reports them as `other`, so they could never join. Their parks reach a person through alert 3 (`odd`), or alert 4 while the lane is down |
| 2 | Old rows | `max(temporal_dlq_escalated_rows{reason="old"}) > 0 and on () max(temporal_dlq_info{mode="auto"}) > 0` | 10m | The lane handed rows over at the cutoff. Gated on the configured mode being auto, because in dry-run every row ages into `old`; a version-forced dry-run still fires it |
| 3 | Needs a person | `max by (reason) (temporal_dlq_escalated_rows{reason!="old"}) > 0` | 30m | `repeat`, `merge-failed` or `odd` rows |
| 4 | Lane down | `time() - max(temporal_dlq_last_probe_timestamp_seconds) > 900 or max(up{job="temporal-dlq-redriver"}) == 0 or absent(up{job="temporal-dlq-redriver"})` | 1m | No good probe for 15 min, or the target is down or gone. A job wait is about 5 min, and just under 10 when the first successful Describe comes late, so 15 min leaves a clear margin |
| 5 | Held | `max by (reason) (max_over_time(temporal_dlq_holds{reason!~"quiet\|pace"}[10m])) == 1` | 1h | A hold other than `quiet` or `pace` on any queue for an hour: the lane is not acting on rows it otherwise would. `version` never clears by itself. `access` lifts a quiet window after the latest denied write and returns if the next write is denied too, reading 0 for the one tick that tries it. A `job` hold reads 0 for one tick every 5 min, because the lane publishes the plan it made before re-checking the job and moving `NotBefore` (`internal/lane/tick.go:112-130`, `internal/lane/act.go:49-51`); the 10 min max bridges that tick, and the one `access` reads 0. `pace`, the lane's own cleanup pause (`internal/lane/act.go:52-54`), has the same shape for as long as a cleanup backlog drains, about 1,100 rows an hour, and is the lane acting, so it is left out. The 10 min max costs 10 min at both ends: a hold that lasted between 50 and 60 min fires the alert at the hour, after the hold has cleared, and the alert resolves up to 10 min after a hold clears |

Age counts from a task's creation or due time, so alert 2 fires no later than 6 h after a park, and earlier for tasks that retried before parking.

## Runbooks

### Drain a backlog

Every adopter starts with one. In auto, visibility rows and timer cleanup rows drain on their own at any age; the rest needs a person.

1. See what is there, counts only: `temporal-dlq-redriver plan`. Per queue: rows, front age, escalations. For rows per task type: `temporal-dlq-redriver drain --category <id> --through <message-id>`. Without `--write` it merges nothing. It counts at most the first 1,000 rows up to that ID; an ID above the queue's last one means the last one.
2. If you need IDs, read with your own access and keep the file local; never paste workflow IDs into tickets or chat: `tdbg dlq --dlq-version v2 read --dlq-type <id> --max-message-count 100 --output-filename <local file>`.
3. Decide per queue:

   | Queue | Default | Why |
   |---|---|---|
   | visibility (4) | merge all | safe at any age ([policy.md](policy.md#age-exemptions)) |
   | timer (2), only `DELETE_HISTORY_EVENT` | merge all, at the cleanup pace | safe at any age |
   | timer (2), other types | product call | late timers fire at once |
   | transfer (1) | product call | re-delivers work late. Default schedule overlap is Skip (`service/worker/scheduler/workflow.go:1200-1207`), so a stuck scheduled run blocked newer runs rather than racing them |

4. Plan the drain: `temporal-dlq-redriver drain --category <id> --through <message-id>`. Read the plan, then run it again with `--write`. 500-row jobs, at most 100 cleanup rows a job with 5 min after each such job, G1, G3 and G4 between jobs. It stops at an odd row and reports it. Re-run at any point; min is its progress.
5. A run that parks again after the drain: in auto, the lane merges it once more, then refreshes it. To refresh one by hand: `tdbg --namespace <ns> workflow refresh-tasks --workflow-id <id> --run-id <id>` (`tools/tdbg/tdbg_commands.go:164`).
6. Purge what you decided to drop (below). Merge and purge are both front-only, so work in ID order.
7. Done when `temporal_dlq_escalated_rows{reason="old"}` is 0. Then switch to auto. A lane already in auto merges the fresh rows behind a front you cleared after up to one more quiet window ([policy.md](policy.md#p11-the-quiet-window-counts-only-watched-time)).

Drain moves about 1,000 to 3,000 rows a minute (estimate); cleanup rows about 1,100 an hour, so 10k cleanup rows take about 9 h.

### Handle an escalation

1. From the alert: category and reason. Then `temporal-dlq-redriver plan` for the escalation line: rows, front ID, age.
2. By reason:

   | Reason | Meaning | Do |
   |---|---|---|
   | `old` | Not merged within the cutoff: guards held, the outage ran past about 5 h 45 min, or it was backlog | Product call: drain, refresh selected runs with tdbg, or purge. `temporal_dlq_holds` shows why the lane held |
   | `repeat` | The run parked again after the lane's refresh, its refresh failed, or a visibility run parked again after a merge | Read its rows with tdbg; describe the run; fix the cause; then drain or purge its rows |
   | `merge-failed` | Two jobs in a row failed or were cancelled | Check the worker service: it runs the job workflow. Check for rows of a deleted namespace: AddTasks rejects them NotFound and the job fails (`service/history/shard/context_impl.go:860-864`, `service/worker/dlq/workflow.go:415-425`); purge those. `tdbg dlq --dlq-version v2 list` gives the queue name; describe workflow `manage-dlq-tasks-<queue name>` in the system namespace for the last job. Then drain. It also clears once min passes the failed job's max |
   | `odd` | An undecodable row, an unknown task type, a namespace that no longer exists, a queue unreadable three times in a row, or a queue out of scope (replication, cross-cluster, outbound) | Read with tdbg; merge with tdbg or purge (rows of a deleted namespace can only be purged); tell the maintainers if a new task type is due. For an unreadable queue, `temporal_dlq_admin_errors_total` rises for the failing `method`, GetDLQTasks or GetNamespace, on every failed call, since the lane retries the read each tick. The `admin error` log line comes only when a method's error code changes, so a call that keeps failing logs once, when it starts. A deleted namespace answers NotFound, which is never counted, so `temporal_dlq_admin_errors_total{method="GetNamespace"}` rising means the lookup is failing, not that the namespace is gone: don't purge those rows as a deleted namespace's |

3. The escalation clears itself when its rows leave the DLQ.

### A long hold

Alert 5 names the reason. The running lane logs a `hold` line with `task_category` and `reason` each time a hold starts (`internal/telemetry/telemetry.go:255-256`), and its `/metrics` shows whether the hold is still on (`temporal_dlq_holds{reason}`). `temporal-dlq-redriver plan` shows `version` and `read` as the lane sees them; for every other reason, `/metrics` is the check. `plan` starts a fresh lane with no `Writer` (`cmd/temporal-dlq-redriver/main.go:198-203`): its other holds are those of a lane that has just started, and it never shows `job`, `access` or `pace`, which come only from a write's answer, because its act step returns before the ownership pre-check (`internal/lane/act.go:25-27`). The alert can fire, or keep firing, up to 10 min after a hold clears; once `temporal_dlq_holds` reads 0 for the reason, the alert resolves by itself.

| Reason | Do |
|---|---|
| `version` | The server is outside the tested range: upgrade the lane, or set `--allow-untested-version` after reading the release notes |
| `access` | A write was denied in the last quiet window: fix the credentials or authorizer. The lane tries the next write a quiet window after the latest denial; no restart needed |
| `job` | A foreign job holds the queue, or the ownership pre-check keeps failing: describe workflow `manage-dlq-tasks-<queue name>` in the system namespace; let a running job finish or stop it yourself. Cleanup pacing holds `pace`, not `job` |
| `startup` | The lane started less than `--quiet` ago and keeps restarting: check pod restarts and [Lane down](#lane-down). With `--quiet` over about 50 min this fires after every start |
| `read` | GetDLQTasks fails for that queue, or GetNamespace for a row it returned; `temporal_dlq_admin_errors_total` rises for the failing `method` on every failed call, while the `admin error` log line names it once, when the error starts. Read its front with tdbg. Three failures in a row at one min escalate it `odd` |
| `history` | History unhealthy, or admin reads failing or slow: check the database and the history hosts |
| `matching`, `worker` | That ring has no members: check the service |

### Lane down

1. Process or pod status and restarts.
2. Logs: the last error code per method. Unavailable: the frontend, or a client key pair that no longer loads ([Connection](#connection), Rotation). PermissionDenied or Unauthenticated: credentials or the authorizer (hold `access`; fix them, and the lane tries again a quiet window after the latest denial). Hold `version`: compare `temporal_dlq_info{server_version}` with the tested range.
3. Nothing is lost while it is down: rows stay in the DLQ, and alert 1 still fires from the server's counter.

### Purge via tdbg

A person, with their own access, never from the lane. The lane needs no pause: its pre-check sees your PURGE job running and waits it out. If the lane's merge is running, your purge call returns that job's token without an error (`service/frontend/admin_handler.go:2069-2105`; SDK `internal/internal_workflow_client.go:1792`); step 4 catches it.

1. `tdbg dlq --dlq-version v2 list`: queues, last message ID, count.
2. `tdbg dlq --dlq-version v2 read --dlq-type <id> --max-message-count <n> --output-filename <local file>`: pick X. Purge deletes every row with ID up to X, from the front.
3. `tdbg dlq --dlq-version v2 purge --dlq-type <id> --last-message-id <X>`. Always pass `--last-message-id`: without it tdbg asks once, then purges the whole queue (`tools/tdbg/dlq_v2_service.go:300-308`).
4. `tdbg dlq --dlq-version v2 job describe --job-token <token from step 3>`: expect operation PURGE and max message ID X. If it says MERGE you got the lane's job; wait and retry.
5. `tdbg dlq --dlq-version v2 list`: the count dropped as expected.

`--dlq-type` is the category ID (`tools/tdbg/dlq_v2_service.go:386-409`): 1 transfer, 2 timer, 4 visibility, 7 outbound (`service/history/tasks/category.go:21-27`). `--dlq-version` defaults to v2 (`tools/tdbg/tdbg_commands.go:56-66`).

## e2e

### Setup

| Piece | Choice |
|---|---|
| Cluster | docker compose, one container per service, `test/e2e/compose.yaml` |
| Database | a matrix in `.github/workflows/e2e.yml`: Postgres 16 for persistence and visibility; Cassandra 4.1 for persistence with Postgres 16 for visibility, since 1.30 has no Cassandra visibility store (`common/persistence/visibility/store/` holds only `elasticsearch` and `sql`). `COMPOSE_FILE=compose.yaml:compose.cassandra.yaml` and `E2E_DB=cassandra` select the second |
| Schema | `temporal-sql-tool` (`schema.sh`) and `temporal-cassandra-tool` (`schema-cassandra.sh`) create and update the schemas before the server starts; the harness then registers the test namespace through the frontend |
| Fault injection | toxiproxy between history and its Postgres, one listener (`toxiproxy.json`), driven over its HTTP API; `docker compose stop` and `pause` on the matching and worker containers. Nothing sits in front of Cassandra: scenario 3 runs on Postgres only. Cassandra behind toxiproxy would need `disableInitialHostLookup: true`, or the driver dials the hosts it discovers (`common/config/config.go:375-376`) |
| Temporal | `temporalio/server`, a matrix of one patch per tested minor (1.30.10, 1.31.7, 1.32.4 and 1.33.0, pinned by digest in `e2e.yml`); `compose.yaml` defaults to the newest, and `TEMPORAL_SERVER` and `TEMPORAL_ADMIN_TOOLS` pick another. The harness stops if the server reports a version other than `TEMPORAL_SERVER`'s. One container per service, each started through the `TEMPORAL_SERVICES` env var set to frontend, history, matching or worker (`cmd/server/main.go:137`), so each can be stopped or paused; file-based dynamic config with `history.TaskDLQUnexpectedErrorAttempts: 3`. On Cassandra, `TEMPORAL_SERVER_CONFIG_FILE_PATH` points every service at `server-cassandra.yaml`, because the image's embedded config has no SQL visibility store next to Cassandra (`common/config/config_template_embedded.yaml`). Every service restarts on failure: on a fresh database all four race to save the cluster metadata, and the losers exit, with "Failed to apply cluster metadata" on Postgres or "SaveClusterMetadata operation encountered concurrent write" on Cassandra (`temporal/fx.go:730-755`) |
| Lane | the binary built from the checkout, one process per scenario: `--mode auto --tick 1s --quiet 5s --poll 1s`, with overrides where a scenario needs them (S3 `--quiet 20s`; S4 `--quiet 10s`; S5 `--quiet 20s`, longer than history's reconnect backoff to the restarted matching; S6 `--batch-size 1 --job-deadline 15s`, and `--poll 5s` for the job paused before its first Describe; S8 `--cutoff 1m --cleanup-pause 15s`; S12 `--quiet 2s --batch-size 1`). Scenario 1 runs it with `--mode dry-run` |
| Test worker | none from an SDK: the test calls WorkflowService itself, answers each workflow task with the commands the scenario needs, and completes activity tasks while counting them in memory, so "ran exactly once" is a count per activity ID |
| Isolation | every scenario starts and ends with the services up, toxiproxy reset and the three in-scope queues purged once no job runs on them (`fresh` in `harness_test.go`) |
| No IDs | scenario 11 runs in every scenario: each lane, `plan` and `drain` process is checked at exit, its output and its last `/metrics` scrape, against every namespace, workflow and run ID the test used |
| Driver | `go test -tags e2e ./test/e2e`. Postgres runs every scenario; Cassandra runs S1, S2 and the planted-row scenarios S7, S8, S10 and S13 |
| Cadence | unit tests on every PR; e2e on push to `tdd/e2e`, nightly, on dispatch, and in every release run, where the publish job needs it |
| Wall time | measured on GitHub runners: about 19 min on Postgres (18 of them tests) and 10 min on Cassandra (7 of them tests); scenario 10 alone waits out the 5 min `NotBefore` after a foreign job |

### Parking on purpose

| Category | How | Note |
|---|---|---|
| transfer | Stop matching; start a workflow, poll its workflow task and answer it with N schedule-activity commands | One row in about 5 s at 3 attempts. Scenarios 1, 2, 9, 12 and 14, and the seed below |
| any, planted | Capture one real parked transfer activity row, the seed, through GetDLQTasks; then insert copies straight into `queue_messages` from the queue's last ID + 1, with `psql`, or `cqlsh` on Cassandra, through `docker compose exec`. Each copy may change the run ID, the namespace ID, the task type and the due time. Timer and visibility rows are `TimerTaskInfo` and `VisibilityTaskInfo` built around the seed's namespace, workflow and shard. An unknown type for the category makes an odd row; a namespace ID that does not exist makes a deleted-namespace row; a copy of a merged run's row makes that run re-park | Deterministic: no wait for parks, and IDs stay max + 1 (`common/persistence/sql/queue_v2.go:62-77`, `common/persistence/cassandra/queue_v2_store.go:111-131`). The workflow ID stays the seed's, so the shard ID in the payload stays right for AddTasks (`service/history/api/addtasks/api.go:85-92`). A queue the server never wrote also gets its metadata row. The harness has no database driver |

Not used: real timer parks (an activity retry timer firing while matching is down, `service/history/timer_queue_active_task_executor.go:518-601`), visibility parks (toxiproxy cutting visibility), and poison parks through `history.TaskDLQErrorPattern` (`service/history/queues/executable.go:594-615`). Planted rows cover those categories.

The attempts limit is read through a dynamic config function at check time (`executable.go:578`), so a file change applies without restart; the file poll interval is unverified. Stalls are deterministic too: `docker pause` on the worker container freezes a running job. While it is paused DescribeDLQJob fails, because it queries the job workflow (`service/frontend/admin_handler.go:2143-2161`), but CancelDLQJob still works: it terminates the workflow through history (`:2196-2215`).

### Scenarios

| # | Scenario | Passes when |
|---|---|---|
| 1 | Detect in dry-run | A dry-run lane: parked transfer rows show as a planned merge; no `Writer` call |
| 2 | Merge end to end | Matching back, auto: rows clear, each activity ran exactly once, the workflows complete |
| 3 | G1 | toxiproxy adds 1 s to history's database: NOT_SERVING, no merge; latency removed: merge only after a full window of clean readings (20 s at `--quiet=20s`). toxiproxy refuses connections: no merge while refused, nor until clean for the window |
| 4 | G2 | While parks keep coming, no merge; one quiet window after the last park, merge |
| 5 | G3 | Matching scaled to 0: every merge and every refresh held (`matching`) |
| 6 | G4 and a stuck job | Worker stopped: G4 holds new merges. Worker paused after the lane's first successful Describe of its job: cancelled at the deadline with no Describe first, `cancelled`; once more: second `cancelled`, `merge-failed`. Worker paused right after the pre-check: Describe never succeeds, no cancel, `failed` |
| 7 | Repeat ladder | A planted copy of a merged transfer run's row: one refresh; another planted copy: `repeat`. A planted copy of a merged visibility run's row: `repeat` |
| 8 | Age exemptions and pacing | Planted visibility rows and `DELETE_HISTORY_EVENT` rows older than the cutoff merge; an old `USER_TIMER` behind them stops the merge; a job holds at most 100 cleanup rows, one pause apart |
| 9 | Foreign job | A person's slow tdbg merge (`--pagesize 1`) is running: the lane's pre-check sees it, the lane waits, never cancels |
| 10 | Drain | Rows older than the cutoff: `drain` prints the plan, `--write` merges in 500-row jobs; `--through` above last is clamped; a planted odd row ends it and is reported; an interrupted drain re-run waits out the job left running, then finishes |
| 11 | No IDs | Logs and `/metrics` contain none of the test's namespace names, workflow IDs or run IDs |
| 12 | Kill during a job | The lane is killed while a job runs: no row lost, no activity run twice, never two jobs on one queue, and the restarted lane waits a quiet window and waits out the surviving job |
| 13 | Deleted namespace | Planted rows with a namespace ID that does not exist: escalated `odd`, never merged, no `merge-failed` |
| 14 | A person's default-max merge | A person's tdbg merge without `--last-message-id`, so its max is the queue's last ID, the max the lane would plan: waited out, never cancelled |

### Found in e2e

- **DeepHealthCheck trips on database latency.** With 1 s added to history's Postgres it answers NOT_SERVING: the persistence latency average passes `history.healthPersistenceLatencyFailure`, 500 ms (`service/history/handler.go:221-226`, `common/dynamicconfig/constants.go:2695-2699`). The lane's ListQueues times out at its 5 s deadline too, so those ticks act on nothing.
- **DescribeDLQJob fails for a while after matching restarts.** Until the worker's pollers reach the new matching, its query is rejected FailedPrecondition, "no poller seen for task queue recently" (`service/matching/matcher.go:50, 239-243`; `matching.queryPollerUnavailableWindow`, 20 s). A pre-check that meets it ends `failed` with `NotBefore` 5 min ahead, as [execute.md](execute.md#ownership) says. A lane that saw the matching ring empty is held anyway by G3's quiet window; one started just after the restart, or one whose ring never emptied, is not.
- **History reaches a restarted matching up to 10 s late.** Its gRPC connection stays in reconnect backoff, capped at 10 s plus jitter (`common/rpc/grpc.go:27-28, 64-73`), and every call in that window fails at once with the last dial error, "connection refused", even after the frontend and the worker reach matching again. At 3 attempts a task history sends then parks within milliseconds: the harness's own purge job lost its first workflow task that way twice on Cassandra and never ran; with the default 70 attempts it would retry for about an hour instead. A query the worker cannot answer then blocks for its whole deadline, and enough of them push history's RPC latency average past `history.healthRPCLatencyFailure`, 500 ms, so DeepHealthCheck answers NOT_SERVING (`service/history/handler.go:233-245`). So after restarting matching the harness waits until a query on the parked workflow comes back from matching as FailedPrecondition, which proves history reaches it, and before each scenario until the worker polls the job's two task queues and DescribeDLQJob answers. Scenario 5 runs its lane with a quiet window longer than the backoff. The lane's own default, 10 min, is far longer.

### Server 1.31 and 1.32

What the lane relies on, compared between the v1.30.8 source and v1.31.6 and v1.32.3:

- **Unchanged:** the DLQ job's logic (`service/worker/dlq/workflow.go`), its workflow ID, the queue names (`common/persistence/history_task_queue_manager.go`), the DLQ job states, and the admin handlers for GetDLQTasks, MergeDLQTasks, DescribeDLQJob, CancelDLQJob, ListQueues, GetNamespace and DescribeCluster.
- **Grew, compatibly:** DeepHealthCheck also returns per-service detail, RefreshWorkflowTasks also takes an archetype ID and still defaults to a workflow, and timer and visibility rows carry new optional fields.
- **New task types:** 1.32 adds a time-skipping timer. The lane doesn't know it, so a parked one is escalated `odd`, not merged.

### Server 1.33

The same comparison, between v1.32.3 and v1.33.0:

- **Unchanged:** the DLQ job's logic and workflow ID, the queue names, AddTasks, the task types, the attempts before a task parks, and the admin handlers for GetDLQTasks, MergeDLQTasks, DescribeDLQJob, CancelDLQJob, ListQueues, DescribeCluster and RefreshWorkflowTasks.
- **Grew, compatibly:** GetNamespace and DeepHealthCheck return more fields, and close and visibility-delete tasks carry a new optional one.
- **G1 trips slightly earlier.** DeepHealthCheck answers NOT_SERVING once half the history hosts are unhealthy, where 1.32 needed more than half, and its separate limit for declining hosts is gone (`service/frontend/health_check.go`). The 500 ms latency and 90 % error limits on each host are the same.

## Decisions

### O1. The new-park alert is built from the server's counter

| Option | Cost |
|---|---|
| **`dlq_writes` 20 min old, unless the lane reports the queue empty (chosen)** | Depends on the server's metrics being scraped; the exported name varies by metrics framework |
| The lane's rows alone | Silent whenever the lane is down, which is when it matters |
| `dlq_writes` alone | Fires on every park, including those the lane heals |

**Would change if** some deployments don't scrape the server's metrics.

### O2. TLS on by default

| Option | Cost |
|---|---|
| **Verify TLS unless `--insecure`; no token over plaintext (chosen)** | Plaintext deployments must say so explicitly |
| Plaintext unless TLS flags are set | An adopter can send admin calls and a bearer token in the clear by omission |

Not expected to change: it is a security default.

### O3. The chart gives the lane no Kubernetes API access

| Option | Cost |
|---|---|
| **No ServiceAccount token, no Role; everything comes from the frontend (chosen)** | Ring membership stands in for pod readiness |
| Kubernetes reads for guards and a Lease | RBAC per cluster, and the lane only runs on Kubernetes |

**Would change if** a guard needs a signal the frontend can't give.

### O4. e2e without failpoints

| Option | Cost |
|---|---|
| **14 scenarios, one of them a kill test (chosen)** | Kill timing is not deterministic |
| Failpoints at each crash point | A build tag and paths that only exist for tests; the narrow windows they targeted (between a persisted record and a write) no longer exist |

**Would change if** a restart bug appears that only a deterministic kill reproduces.

### O5. Alert 5 leaves out the lane's own cleanup pacing

| Option | Cost |
|---|---|
| **Cleanup pacing holds `pace`, a reason of its own, and alert 5 leaves it out (chosen)** | One more `reason` value on `temporal_dlq_holds`; alert 5 no longer sees cleanup pacing |
| Keep `job` for cleanup pacing, and have alert 5 skip a hold while the lane has merged in the last 10 min | `temporal_dlq_holds` and `temporal_dlq_actions_total` don't name the queue, so a queue stuck behind a foreign job goes unalerted while another queue merges |
| Keep `job` and document the page | A known false positive: alert 5 pages about an hour into every cleanup backlog in auto |

In auto a cleanup backlog drains at about 1,100 rows an hour, for hours, and its hold reads 1 between merges and 0 on each merge tick (`internal/lane/act.go:52-54`): the shape that alert 5's 10 min max bridges for a foreign job, while the lane acts as designed. Owner decision, 17 Dec 2026.

**Would change if** `temporal_dlq_holds` and `temporal_dlq_actions_total` gain a `task_category` label, so a rule can tell a queue that merges from one that is stuck.

### O6. Release notes come from the tag and the pull request titles

| Option | Cost |
|---|---|
| **The tag's message, then GitHub's generated list (chosen)** | A change pushed to `main` without a pull request is not listed; there is no `CHANGELOG.md` |
| release-please | A third-party action with write access, commit prefixes on every pull request, tags that are not signed by a person, and a token of its own so that its tags start `release.yml` |
| A `CHANGELOG.md` edited in each pull request | Parallel pull requests conflict on it |

A list of titles cannot say what an upgrade needs, so a person writes that in the tag's message. The version number stays a person's choice too.

**Would change if** releases come often enough that choosing the number and tagging by hand slow them down.

## Tests, in TDD order

Telemetry, through the public publish function:

1. Every label value comes from a closed set: input carrying known IDs produces no label outside the enums.
2. The logger drops fields outside the allowlist; server errors come out as method and code.
3. A cleared escalation or hold drops its gauge to 0 rather than going stale.
4. The probe timestamp moves only on a successful ListQueues.

Alert rules: `promtool test rules` with synthetic series, in `deploy/alerts/test/`, run by CI. It covers alert 1: a history host's first park fires and resolves, also when the host is gone again, a later park fires, and neither a cleared park nor an `outbound` one does. It covers alert 5: a `job` hold with one-tick gaps fires and resolves, a steady hold fires after 1 h, and neither `quiet` nor a cleanup backlog's `pace` ever fires. Alerts 2 to 4 have no rule test, nor has alert 1 under the name `dlq_writes_total`; each should fire and resolve.

Chart: `helm template` renders one replica, Recreate, `automountServiceAccountToken: false`, and no Role, RoleBinding or Secret.

## Rough numbers

| Item | Estimate |
|---|---|
| Series per cluster | about 30 lane series plus up to tens of admin-error series. No Go runtime or process series |
| Log volume | one line per change, a few KB a day |
| Resources | about 20m CPU and 64Mi memory requested |
| e2e wall time | about 19 min on Postgres and 10 min on Cassandra (measured) |

## Open, to settle in e2e

- Anything relevant that changed between 1.30.4, the source these docs cite, and 1.30.8: the DLQ job workflow, DescribeDLQJob, CancelDLQJob, RefreshWorkflowTasks, DescribeCluster and DeepHealthCheck.
- Job duration and transactions per 500-row job, at normal and slowed database speed, on both backends.
- Whether a refreshed run's leftover rows are benign for every transfer and timer type the harness can produce.
