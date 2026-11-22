#!/usr/bin/env bash
# Runs the client against the Kafka named in config.json. For a local broker, run scripts/kafka-local.sh first.
set -euo pipefail
cd "$(dirname "$0")"
bun install
exec bun run index.ts
