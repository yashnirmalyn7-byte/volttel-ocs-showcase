#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT_DIR"

# Prefer Homebrew OpenJDK 21 on macOS
if [ -d "/opt/homebrew/opt/openjdk@21" ]; then
  export JAVA_HOME="/opt/homebrew/opt/openjdk@21"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

# Ensure Homebrew binaries (mvn) are visible
if [ -d "/opt/homebrew/bin" ]; then
  export PATH="/opt/homebrew/bin:$PATH"
fi

# Load local .env if present (VOLTDB_HOSTS, PORT, etc.)
if [ -f ".env" ]; then
  set -a
  # shellcheck disable=SC1091
  source ".env"
  set +a
fi

JAR="$ROOT_DIR/target/volttel-ocs.jar"
if [ ! -f "$JAR" ] || [ "${REBUILD:-0}" = "1" ]; then
  echo "▶ Building VoltTel OCS uber-JAR..."
  mvn -q -DskipTests package
  echo "✔ Built $JAR"
fi

echo "▶ Launching VoltTel OCS on http://localhost:${PORT:-8090} ..."
exec java -jar "$JAR"
