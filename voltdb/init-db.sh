#!/usr/bin/env bash
set -euo pipefail

# Compiles the native VoltDB Java stored procedures against the exact VoltDB
# server JARs inside the running container (works with slim JRE images like
# Volt Active Data 15.2.0 Developer Edition), loads them via LOAD CLASSES,
# applies schema.sql, and seeds initial reference data & subscribers.

CONTAINER="${VOLTDB_CONTAINER:-volttel-voltdb}"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

# Prefer Homebrew OpenJDK 21 on macOS when compiling on the host
if [ -d "/opt/homebrew/opt/openjdk@21" ]; then
  export JAVA_HOME="/opt/homebrew/opt/openjdk@21"
  export PATH="$JAVA_HOME/bin:$PATH"
fi

echo "▶ Waiting for VoltDB container '$CONTAINER' to become reachable..."
until docker exec "$CONTAINER" bash -c "echo > /dev/tcp/127.0.0.1/21212" >/dev/null 2>&1; do
  sleep 2
done
sleep 2
echo "✔ VoltDB is reachable."

echo "▶ Extracting VoltDB procedure API JARs from container..."
mkdir -p "$BUILD_DIR/libs" "$BUILD_DIR/classes"
docker exec "$CONTAINER" bash -c 'ls /opt/voltdb/lib/volt-procedure-api-*.jar /opt/voltdb/voltdb/voltdb-*.jar /opt/voltdb/voltdb/voltdbclient-*.jar 2>/dev/null || true' \
  | while read -r jarpath; do
      [ -n "$jarpath" ] && docker cp "$CONTAINER:$jarpath" "$BUILD_DIR/libs/"
    done

CP="$(echo "$BUILD_DIR"/libs/*.jar | tr ' ' ':')"

echo "▶ Compiling Java stored procedures (--release 11)..."
javac --release 11 -encoding UTF-8 -cp "$CP" -d "$BUILD_DIR/classes" \
  "$ROOT_DIR"/voltdb/procedures/src/main/java/com/volttel/procs/*.java
jar cf "$BUILD_DIR/volttel-procs.jar" -C "$BUILD_DIR/classes" .
docker cp "$BUILD_DIR/volttel-procs.jar" "$CONTAINER:/tmp/volttel-procs.jar"
echo "✔ Built and uploaded /tmp/volttel-procs.jar"

echo "▶ Loading procedure classes & applying schema.sql..."
docker exec -i "$CONTAINER" sqlcmd --query="LOAD CLASSES /tmp/volttel-procs.jar;"
docker exec -i "$CONTAINER" sqlcmd < "$ROOT_DIR/voltdb/schema.sql"

echo "▶ Seeding tariff plans, policy rules, cell towers, and 40 subscribers..."
docker exec -i "$CONTAINER" sqlcmd < "$ROOT_DIR/voltdb/seed.sql"

echo "✔ VoltTel OCS database is ready!"
