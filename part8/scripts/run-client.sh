#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT/bridge"
export A2A_BRIDGE_COUNTDOWN_SECONDS="${A2A_BRIDGE_COUNTDOWN_SECONDS:-20}"
exec mvn -q exec:java -Dexec.mainClass=local.a2a.bridge.client.PushCountdownClient
