#!/bin/sh
set -eu
task_root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
export GOWORK="$task_root/db-framework/workspace/go.work"
cd "$task_root"
set -- ./db-storage/... ./db-cluster/... ./db-framework/...
go test -race "$@"
go vet "$@"
