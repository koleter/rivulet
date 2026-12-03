#!/bin/sh
# Execute every demo scenario, including multi-process KV and manager tests.
set -eu
cd "$(dirname "$0")/.."
export GOWORK=off
go test -race ./...
go vet ./...
