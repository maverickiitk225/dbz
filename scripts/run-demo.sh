#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

echo "Starting PostgreSQL..."
docker compose up -d --wait

echo "Building CDC engine..."
mvn -q -DskipTests package

echo "Starting CDC engine (Ctrl+C to stop)..."
if [ $# -gt 0 ]; then
  mvn -q exec:java -Dexec.args="$*"
else
  mvn -q exec:java
fi
