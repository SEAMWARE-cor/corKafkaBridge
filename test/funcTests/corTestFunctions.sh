# SPDX-License-Identifier: Apache-2.0
#
# corTestFunctions.sh - the verbs this repo's tests use; corTest sources it into every section
#
# A test starts a broker that loads THIS build of the plugin (by path - nothing is installed), on a port
# of its own, with ramDB as its store: no database server is needed. A test waits on and asserts on what
# the API says, never on the broker's log - the log is kept for reading when a test fails.
#
#   KAFKA_BROKER   the broker binary (default: coraine on PATH - the coraine package, or
#                 `. <dir>/install/env` after coraine-build)
#   KAFKA_PORT     its port (default 19155 - clear of a broker on 1026 and of coraine's own test ports)
#   KAFKA_PLUGIN   the plugin under test (default: kafka.so in this repo)
#   KAFKA_TEST_DIR scratch directory: the bridge configuration, the pids and the logs
#
KAFKA_BROKER="${KAFKA_BROKER:-coraine}"
KAFKA_PORT="${KAFKA_PORT:-19155}"
KAFKA_PLUGIN="${KAFKA_PLUGIN:-${REPO_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}/kafka.so}"
KAFKA_TEST_DIR="${KAFKA_TEST_DIR:-/tmp/kafka-bridge-test}"


# -----------------------------------------------------------------------------
#
# brokerStart [broker options...] - start the broker with the plugin and $KAFKA_TEST_DIR/bridges.json
#
# Returns once the port answers; 1 (with the log's tail on stderr) if the broker died on the way.
#
brokerStart() {
  brokerStop

  "$KAFKA_BROKER" --port "$KAFKA_PORT" --pretty-print 2 --httpEndpoint "http://localhost:$KAFKA_PORT" \
                 --database ramDB --bridges "$KAFKA_PLUGIN" --bridgeConfig "$KAFKA_TEST_DIR/bridges.json" "$@" \
                 > "$KAFKA_TEST_DIR/broker.log" 2>&1 &
  echo $! > "$KAFKA_TEST_DIR/broker.pid"

  local i
  for ((i = 0; i < 100; i++)); do
    curl -s -o /dev/null "localhost:$KAFKA_PORT/ngsi-ld/v1/types" && return 0
    if ! kill -0 "$(cat "$KAFKA_TEST_DIR/broker.pid")" 2>/dev/null; then
      echo "brokerStart: the broker died - $KAFKA_TEST_DIR/broker.log:" >&2
      tail -20 "$KAFKA_TEST_DIR/broker.log" >&2
      return 1
    fi
    sleep 0.1
  done

  echo "brokerStart: no answer on port $KAFKA_PORT after 10s" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# brokerStop - stop the broker brokerStart started (by its pid, never by name)
#
brokerStop() {
  local pidFile="$KAFKA_TEST_DIR/broker.pid"
  [ -f "$pidFile" ] || return 0

  local pid i
  pid=$(cat "$pidFile")
  kill "$pid" 2>/dev/null
  for ((i = 0; i < 50; i++)); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null
  rm -f "$pidFile"
}


# -----------------------------------------------------------------------------
#
# entityAwait <entityId> <attr> <text> [seconds] - wait until GET the attribute (keyValues) contains <text>
#
entityAwait() {
  local url="localhost:$KAFKA_PORT/ngsi-ld/v1/entities/$1?options=keyValues&attrs=$2" secs="${4:-10}" i

  for ((i = 0; i < secs * 10; i++)); do
    curl -s "$url" | grep -qF -- "$3" && return 0
    sleep 0.1
  done

  echo "entityAwait: $1/$2 is $(curl -s "$url"), without '$3', after ${secs}s" >&2
  return 1
}


# -----------------------------------------------------------------------------
#
# entityGet <entityId> <attrs> [options] - the entity's attributes, JSON with sorted members
#
entityGet() {
  curl -s "localhost:$KAFKA_PORT/ngsi-ld/v1/entities/$1?attrs=$2${3:+&options=$3}" \
    | python3 -c 'import sys, json; print(json.dumps(json.load(sys.stdin), indent=2, sort_keys=True))'
}


# -----------------------------------------------------------------------------
#
# attrPatch <entityId> <attr> <body> - PATCH one attribute; prints the HTTP status
#
attrPatch() {
  curl -s -o /dev/null -w "%{http_code}\n" -X PATCH "localhost:$KAFKA_PORT/ngsi-ld/v1/entities/$1/attrs/$2" \
       -H 'Content-Type: application/json' -d "$3"
}


# -----------------------------------------------------------------------------
#
# channels - one line per Channel: endpoint, status, counters - and why, when it is dormant
#
channels() {
  curl -s "localhost:$KAFKA_PORT/ngsi-ld/v1/channels" | python3 -c 'import sys, json
for c in sorted(json.load(sys.stdin), key=lambda c: c["channelTarget"]):
  line = "%s %s samplesIn=%s samplesOut=%s" % (c["channelTarget"], c["status"], c.get("samplesIn"), c.get("samplesOut"))
  print(line if c["status"] == "available" else "%s - %s" % (line, c.get("statusReason")))'
}


# -----------------------------------------------------------------------------
#
# api <verb> <path> [body] - a request to the broker; prints the HTTP status, and the detail of an error
#
api() {
  curl -s -w '\n%{http_code}\n' -X "$1" "localhost:$KAFKA_PORT/ngsi-ld/$2" -H 'Content-Type: application/json' ${3:+-d "$3"} |
    python3 -c 'import sys, json
*body, status = sys.stdin.read().rstrip("\n").split("\n")
body = "".join(body)
print(status if status[0] == "2" else "%s %s" % (status, json.loads(body).get("detail")))'
}


# -----------------------------------------------------------------------------
#
# notificationAwait <subscription id> <member> <n> - wait until timesSent or timesFailed is n, then print the outcome
#
notificationAwait() {
  local i
  for ((i = 0; i < 100; i++)); do
    curl -s "localhost:$KAFKA_PORT/ngsi-ld/v1/subscriptions/$1" | python3 -c 'import sys, json
sys.exit(json.load(sys.stdin)["notification"].get(sys.argv[1], 0) != int(sys.argv[2]))' "$2" "$3" && break
    sleep 0.1
  done
  curl -s "localhost:$KAFKA_PORT/ngsi-ld/v1/subscriptions/$1" | python3 -c 'import sys, json
n = json.load(sys.stdin)["notification"]
print(n["status"], "timesSent=%s timesFailed=%s" % (n.get("timesSent", 0), n.get("timesFailed", 0)))'
}


# -----------------------------------------------------------------------------
#
# serverStart <topic>... / serverStop - a Kafka server, and a reader of the topics: tools/kafkaMock.c, on librdkafka's mock
#                                       cluster. It picks its port
# server                              - its host:port
#
serverStart() {
  gcc -o "$KAFKA_TEST_DIR/kafkaMock" "$REPO_ROOT/test/funcTests/tools/kafkaMock.c" -lrdkafka -lpthread || return 1

  "$KAFKA_TEST_DIR/kafkaMock" "$KAFKA_TEST_DIR/server" "$KAFKA_TEST_DIR/messages" "$@" > "$KAFKA_TEST_DIR/server.log" 2>&1 &
  echo $! > "$KAFKA_TEST_DIR/server.pid"

  local i
  for ((i = 0; i < 100; i++)); do
    [ -s "$KAFKA_TEST_DIR/server" ] && return 0
    sleep 0.1
  done

  echo "serverStart: no server after 10s" >&2
  return 1
}

server() {
  cat "$KAFKA_TEST_DIR/server"
}

serverStop() {
  [ -f "$KAFKA_TEST_DIR/server.pid" ] || return 0
  kill "$(cat "$KAFKA_TEST_DIR/server.pid")" 2>/dev/null
  rm -f "$KAFKA_TEST_DIR/server.pid"
}


# -----------------------------------------------------------------------------
#
# messagesAwait <n> - wait until the reader has had n messages since the start, then print them all, a line for each of the
#                     message's parts; the Notification's id and notifiedAt, new each time, as N and T
#
messagesAwait() {
  local i
  for ((i = 0; i < 100; i++)); do
    [ "$(grep -c '^topic: ' "$KAFKA_TEST_DIR/messages")" -ge "$1" ] && break
    sleep 0.1
  done
  sed -E 's/"notifiedAt":"[^"]*"/"notifiedAt":"T"/; s/urn:ngsi-ld:Notification:[^"]*/N/' "$KAFKA_TEST_DIR/messages"
}
