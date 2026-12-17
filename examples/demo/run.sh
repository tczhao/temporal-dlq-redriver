#!/usr/bin/env bash
# Parks a real workflow task in the history-task DLQ, shows that the workflow
# hangs, then lets the redriver put the task back. Needs only Docker.
set -euo pipefail
cd "$(dirname "$0")"

id=order-42
quiet() { "$@" >/dev/null 2>&1; }
temporal() { docker compose exec -T admin-tools temporal "$@" --address frontend:7233; }
say() { printf '\n\033[1m%s\033[0m\n' "$*"; }

wait_for() {
  local what=$1 tries=$2
  shift 2
  for _ in $(seq "$tries"); do
    if "$@"; then return; fi
    sleep 1
  done
  echo "gave up waiting for $what" >&2
  exit 1
}

healthy() { quiet temporal operator cluster health; }
started() { quiet temporal workflow start --namespace demo --workflow-id "$id" --type Order --task-queue demo; }
parked() { docker compose run --rm redriver plan --address frontend:7233 --insecure 2>/dev/null | grep -q '"task_category":"transfer","in_scope":true,"rows":1'; }
status() { temporal workflow describe --namespace demo --workflow-id "$id" --output json | sed -n 's/.*"status": *"WORKFLOW_EXECUTION_STATUS_\([A-Z_]*\)".*/\1/p' | head -1; }
completed() { [ "$(status)" = COMPLETED ]; }
merged() { docker compose logs --no-log-prefix redriver | grep -q '"msg":"action".*"result":"ok"'; }

trap 'quiet docker compose --profile demo down --volumes --remove-orphans' EXIT

say "1. Start a Temporal cluster: frontend, history, matching and worker, one container each"
docker compose --progress quiet --profile demo build
docker compose --progress quiet up --detach
wait_for "the frontend" 120 healthy
wait_for "the demo namespace" 60 quiet temporal operator namespace create --namespace demo

say "2. Take matching down, and start workflow $id"
docker compose --progress quiet stop matching
wait_for "the workflow to start" 60 started
echo "History retries its first task, gives up and parks it in the DLQ."
echo "(This cluster gives up after 3 attempts. The default is 70, about 76 minutes.)"
wait_for "the task to park" 120 parked

say "3. Bring matching back, with a worker ready for the task"
docker compose --progress quiet start matching
docker compose --progress quiet up --detach demo-worker
sleep 15
echo "15 seconds later the cluster is healthy and the worker is polling, but $id is $(status)."
echo "Nothing in Temporal reads a parked task back, so without help it stays that way."

say "4. Ask the redriver what it sees: plan never writes"
docker compose run --rm redriver plan --address frontend:7233 --insecure 2>/dev/null

say "5. Let it act: run --mode auto"
docker compose --progress quiet up --detach redriver
wait_for "the merge" 180 merged
wait_for "the workflow to complete" 60 completed
docker compose logs --no-log-prefix redriver

say "$id is $(status): the worker got the task the DLQ was holding."
