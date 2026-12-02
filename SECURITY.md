# Security

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: the **Report a vulnerability** button on this repository's Security tab. Please don't open a public issue for a security problem.

## What the redriver can do

It needs a system admin claim on Temporal's AdminService, so treat it like any admin client.

- It calls nine methods and nothing else: ListQueues, GetDLQTasks, GetNamespace, DeepHealthCheck and DescribeCluster to read, and MergeDLQTasks, DescribeDLQJob, CancelDLQJob and RefreshWorkflowTasks to act. A client interceptor rejects every other method before it leaves the process. There is no purge code.
- Dry-run is the default; dry-run, `plan` and `drain` without `--write` have no writer at all.
- TLS is verified by default. A bearer token is never sent without TLS.
- Namespace, workflow and run IDs never reach logs or metrics. Errors from the server are reduced to the method name and gRPC code.
- It needs no Kubernetes API access. The Helm chart runs it as non-root on a read-only filesystem with no service account token.

## Running it safely

- Give it network access to the Temporal frontend and nothing else it doesn't need.
- Prefer mTLS or a token scoped to the cluster it serves. Mount credentials from a Secret.
- Run one instance per cluster.

## Supported versions

Fixes go into the latest release.
