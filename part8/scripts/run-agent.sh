#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT/bridge"
mvn -q package -DskipTests
exec java -jar target/quarkus-app/quarkus-run.jar
