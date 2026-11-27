#!/bin/sh
set -eu
task_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
export GOWORK="$task_root/db-framework/workspace/go.work"
cd "$task_root"
set -- ./db-storage/... ./db-cluster/... ./db-framework/...
# The integration packages run real child processes and fsync large archives.
# Run packages serially by default to avoid storage starvation during race
# checks; independent CI workers can raise DBPLAN_TEST_PARALLELISM.
go test -race -p "${DBPLAN_TEST_PARALLELISM:-1}" "$@"
go vet "$@"
