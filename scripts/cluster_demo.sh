#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT_DIR=$(cd -- "$SCRIPT_DIR/.." && pwd)
BUILD_DIR=${BUILD_DIR:-"$ROOT_DIR/build"}
NODE_COUNT=${NODE_COUNT:-3}
PORT_BASE=${PORT_BASE:-18001}
WRITE_COUNT=${WRITE_COUNT:-1000}
WAIT_TIMEOUT_SECONDS=${WAIT_TIMEOUT_SECONDS:-30}
SCAN_TIMEOUT_SECONDS=${SCAN_TIMEOUT_SECONDS:-30}
SERVER_BIN=${SERVER_BIN:-"$BUILD_DIR/raftkv_server"}
CLI_BIN=${CLI_BIN:-"$BUILD_DIR/raftkv_cli"}

if [[ "$NODE_COUNT" != "3" && "$NODE_COUNT" != "5" ]]; then
  echo "NODE_COUNT must be 3 or 5" >&2
  exit 2
fi
if (( WRITE_COUNT <= 0 || WRITE_COUNT * 2 > 10000 )); then
  echo "WRITE_COUNT must be positive and 2*WRITE_COUNT <= 10000" >&2
  exit 2
fi
if [[ ! -x "$SERVER_BIN" ]]; then
  echo "server binary is not executable: $SERVER_BIN" >&2
  exit 2
fi
if [[ ! -x "$CLI_BIN" ]]; then
  echo "cli binary is not executable: $CLI_BIN" >&2
  exit 2
fi

if [[ -n "${RUN_DIR:-}" ]]; then
  if [[ -d "$RUN_DIR" && -n "$(find "$RUN_DIR" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo "RUN_DIR must be empty: $RUN_DIR" >&2
    exit 2
  fi
  mkdir -p "$RUN_DIR"
else
  mkdir -p "$BUILD_DIR"
  RUN_DIR=$(mktemp -d "$BUILD_DIR/cluster-demo.XXXXXX")
fi

DATA_DIR="$RUN_DIR/data"
LOG_DIR="$RUN_DIR/logs"
WORK_DIR="$RUN_DIR/work"
PID_DIR="$RUN_DIR/pids"
mkdir -p "$DATA_DIR" "$LOG_DIR" "$WORK_DIR" "$PID_DIR"

declare -A PIDS=()
CLEANED=0

timestamp() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

log() {
  echo "[$(timestamp)] $*"
}

die() {
  echo "[$(timestamp)] ERROR: $*" >&2
  echo "run directory: $RUN_DIR" >&2
  exit 1
}

node_port() {
  echo $((PORT_BASE + $1 - 1))
}

endpoint() {
  echo "127.0.0.1:$(node_port "$1")"
}

owned_process() {
  local node_id=$1
  local pid=${PIDS[$node_id]:-}
  [[ -n "$pid" && -r "/proc/$pid/cmdline" ]] || return 1
  tr '\0' '\n' < "/proc/$pid/cmdline" |
    grep -Fqx -- "--data-dir=$DATA_DIR/node$node_id"
}

stop_node() {
  local node_id=$1
  local signal=${2:-TERM}
  local pid=${PIDS[$node_id]:-}
  if owned_process "$node_id"; then
    kill "-$signal" "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  if (( CLEANED )); then
    return
  fi
  CLEANED=1
  local node_id
  for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
    stop_node "$node_id" TERM
  done
  sleep 0.1
  for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
    stop_node "$node_id" KILL
  done
}
trap cleanup EXIT INT TERM

port_is_used() {
  local port=$1
  (echo >"/dev/tcp/127.0.0.1/$port") >/dev/null 2>&1
}

for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
  port=$(node_port "$node_id")
  if port_is_used "$port"; then
    die "port $port is already in use"
  fi
done

PEERS=""
for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
  if [[ -n "$PEERS" ]]; then
    PEERS+=","
  fi
  PEERS+="$node_id@$(endpoint "$node_id")"
done

ENDPOINTS=""
for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
  if [[ -n "$ENDPOINTS" ]]; then
    ENDPOINTS+=","
  fi
  ENDPOINTS+="$(endpoint "$node_id")"
done

start_node() {
  local node_id=$1
  local data_dir="$DATA_DIR/node$node_id"
  local log_file="$LOG_DIR/node$node_id.log"
  mkdir -p "$data_dir"
  "$SERVER_BIN" \
    --id="$node_id" \
    --addr="$(endpoint "$node_id")" \
    --listen-ip=127.0.0.1 \
    --peers="$PEERS" \
    --data-dir="$data_dir" \
    --rpc-io-threads=2 \
    >>"$log_file" 2>&1 &
  local pid=$!
  PIDS[$node_id]=$pid
  echo "$pid" >"$PID_DIR/node$node_id.pid"
  log "started node$node_id pid=$pid endpoint=$(endpoint "$node_id")"
}

cluster_status_line() {
  local node_id=$1
  "$CLI_BIN" \
    --endpoints="$(endpoint "$node_id")" \
    --commands="$WORK_DIR/status.cmd" \
    --timeout-ms=500 \
    --max-retries=1 2>&1
}

printf 'status\n' >"$WORK_DIR/status.cmd"

find_leader() {
  local -a leaders=()
  local node_id output
  for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
    if ! owned_process "$node_id"; then
      continue
    fi
    if output=$(cluster_status_line "$node_id"); then
      if [[ "$output" == *"role=leader"* &&
            "$output" == *"running=true"* ]]; then
        leaders+=("$node_id")
      fi
    fi
  done
  if (( ${#leaders[@]} == 1 )); then
    echo "${leaders[0]}"
    return 0
  fi
  return 1
}

all_nodes_running() {
  local node_id output
  for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
    if ! owned_process "$node_id"; then
      return 1
    fi
    if ! output=$(cluster_status_line "$node_id"); then
      return 1
    fi
    if [[ "$output" != *"running=true"* ]]; then
      return 1
    fi
  done
  return 0
}

wait_for_cluster() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if all_nodes_running && leader_id=$(find_leader); then
      log "cluster ready, leader=node$leader_id"
      return 0
    fi
    sleep 0.1
  done
  return 1
}

wait_for_leader() {
  local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
  while (( SECONDS < deadline )); do
    if leader_id=$(find_leader); then
      log "new leader=node$leader_id"
      return 0
    fi
    sleep 0.1
  done
  return 1
}

generate_puts() {
  local prefix=$1
  local path=$2
  local index
  : >"$path"
  for ((index = 0; index < WRITE_COUNT; ++index)); do
    printf 'put %s-%06d value-%06d\n' \
      "$prefix" "$index" "$index" >>"$path"
  done
}

run_batch() {
  local commands=$1
  local endpoint_list=$2
  local output=$3
  "$CLI_BIN" \
    --endpoints="$endpoint_list" \
    --commands="$commands" \
    --timeout-ms=2000 \
    --max-retries=50 >"$output" 2>&1
}

run_put_workload() {
  local commands=$1
  local output=$2
  local total
  total=$(wc -l <"$commands")
  local processed=0
  local attempt=1
  : >"$output"

  while (( processed < total )); do
    local remaining="$WORK_DIR/workload-attempt.cmd"
    local attempt_output="$WORK_DIR/workload-attempt.out"
    tail -n "+$((processed + 1))" "$commands" >"$remaining"
    if run_batch "$remaining" "$ENDPOINTS" "$attempt_output"; then
      cat "$attempt_output" >>"$output"
      processed=$total
      break
    fi

    local succeeded
    succeeded=$(grep -c '^OK$' "$attempt_output" || true)
    cat "$attempt_output" >>"$output"
    processed=$((processed + succeeded))
    log "workload attempt $attempt stopped after $succeeded commands"
    sleep 1
    attempt=$((attempt + 1))
    if (( attempt > 10 )); then
      return 1
    fi
  done
  return 0
}

scan_node() {
  local node_id=$1
  local output=$2
  run_batch \
    "$WORK_DIR/scan-local.cmd" "$(endpoint "$node_id")" "$output"
}

wait_for_consistent_data() {
  local expected_entries=$((WRITE_COUNT * 2))
  local deadline=$((SECONDS + SCAN_TIMEOUT_SECONDS))
  local node_id output entries
  while (( SECONDS < deadline )); do
    local reference=""
    local consistent=1
    for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
      output="$WORK_DIR/scan-node$node_id.out"
      if ! scan_node "$node_id" "$output"; then
        consistent=0
        break
      fi
      entries=$(grep -c $'\t' "$output" || true)
      if [[ "$entries" != "$expected_entries" ]] ||
          ! grep -Fqx "has_more=false" "$output"; then
        consistent=0
        break
      fi
      if [[ -z "$reference" ]]; then
        reference=$output
      elif ! cmp -s "$reference" "$output"; then
        consistent=0
        break
      fi
    done
    if (( consistent )); then
      log "all $NODE_COUNT nodes contain identical $expected_entries entries"
      return 0
    fi
    sleep 0.2
  done
  return 1
}

log "starting $NODE_COUNT-node cluster in $RUN_DIR"
for ((node_id = 1; node_id <= NODE_COUNT; ++node_id)); do
  start_node "$node_id"
done
wait_for_cluster || die "cluster did not become ready"

generate_puts before "$WORK_DIR/before.cmd"
log "writing $WRITE_COUNT keys before failure"
run_put_workload \
  "$WORK_DIR/before.cmd" "$WORK_DIR/before.out" ||
  die "pre-failure workload failed"

leader_id=$(find_leader) || die "cannot locate current leader"
leader_pid=${PIDS[$leader_id]}
killed_node_id=$leader_id
log "killing leader node$leader_id pid=$leader_pid"
kill -9 "$leader_pid"
wait "$leader_pid" 2>/dev/null || true
PIDS[$leader_id]=""
sleep 1

wait_for_leader || die "cluster did not elect a new leader"
generate_puts after "$WORK_DIR/after.cmd"
log "writing $WRITE_COUNT keys after failure"
run_put_workload \
  "$WORK_DIR/after.cmd" "$WORK_DIR/after.out" ||
  die "post-failure workload failed"

log "restarting killed node$killed_node_id"
start_node "$killed_node_id"
wait_for_cluster || die "restarted cluster did not become ready"

printf 'scan-local a z 10000\n' >"$WORK_DIR/scan-local.cmd"
log "waiting for all replicas to catch up"
wait_for_consistent_data || die "node scans did not converge"

log "F6.1 PASS"
log "run directory: $RUN_DIR"
