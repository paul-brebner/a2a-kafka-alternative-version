#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT/bridge"
exec mvn -q exec:java -Dexec.mainClass=local.a2a.bridge.kafka.TaskEventReplayConsumer
