#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root_dir="$(cd "${script_dir}/../.." && pwd)"
artifacts_root="${ARTIFACTS_ROOT:-${script_dir}/artifacts}"
controller_bin="${CONTROLLER_BIN:-${root_dir}/target/release/controller}"
dataplane_bin="${NEXTMINI_BIN:-${root_dir}/target/release/nextmini}"
cargo_bin="${CARGO_BIN:-}"
database_container_name="${DATABASE_CONTAINER_NAME:-nextmini-database}"

# RaptorQ legacy baseline used for namespace sanity checks:
#   --mode fec --trees 2 --receivers 10 --payload-size $((256*1024*1024)) \
#     --block-size $((128*1024)) --symbols-per-block 16
case_name=""
no_build="false"
mode=""
receivers=""
trees=""
solution_json=""
block_size=""
symbols_per_block=""
payload_size=""
synthetic_payload="false"
receive_timeout_ms=""
peer_report_timeout_ms=""
packet_processors=""
channel_capacity=""
queue_capacity=""
tc_profile="none"
tc_target="relay-b"
tc_slow_rate_mbit="100"
tc_slow_delay_ms="20"
tc_min_rate_mbit="0"
wire_overhead_comp="1.0456"
link_delay_ms=""
buffer_bdp="1"
data_loss_pct="0"
control_loss_pct="0"
keep_offloads="false"
tcp_buf_max=""
shaping_side="egress"
edge_capacities_json=""
capacity_schedule_json=""
require_bbr="false"
bbr_available_cc=""
bbr_modprobe_ok="false"
tree_sweep_max=""
tree_sweep_receivers="20"
receiver_sweep_max=""
receiver_sweep_trees="3"
status_timeout_seconds="300"
original_args=("$@")
current_case_dir=""
current_cpu_sampler_pid=""
current_cpu_case_dir=""
cpu_ceiling_pct="75"
calibration_mode="false"
lossless_mode=""
congestion_control=""
require_congestion_control=""
tbp_v=""
tbp_v_bytes=""
tbp_profile=""
tbp_params=()

usage() {
  cat <<'EOF'
Usage: run.sh [options]

Options:
  --case NAME                Run one named case: plain-1r | fec-1r | fec-2r-block | fec-2r-symbols | raptorq-2t-2r-k2400.
  --mode MODE                Custom run/sweep mode: plain | fec (default for custom runs: fec).
  --lossless-mode MODE       FEC sender: fec (legacy) | tbp-family | tbp-generated | tbp-static-equal | tbp-static-lp
                             (default: fec; tbp-* needs --mode fec; tbp-static-* run the planner's trees with fixed
                             windows and an equal or planner-weighted split, no prices).
  --tbp-profile v5           Load the v5 controller settings and default to CUBIC for tbp-* modes.
  --tbp-param KEY=VALUE      Override a TBP parameter with a TOML value, e.g. inbound_backlog=false (repeatable).
  --congestion-control CC    tbp-* only: bbr | cubic | default (kernel default). Defaults to bbr without a profile.
  --require-congestion-control / --no-require-congestion-control
                             tbp-* only: fail at startup when the kernel rejects CC (default: require).
  --tbp-v N                  tbp-* only: TBP price target V in symbols (default: dataplane default 1024).
  --tbp-v-bytes N            tbp-* only: TBP price target in bytes (overrides --tbp-v).
  --receivers N              Custom run receiver count.
  --trees N                  Custom run tree count.
  --solution-json PATH       Use solver solution.json trees for a custom FEC run.
  --block-size N             Custom run block size (default: 8192).
  --symbols-per-block N      Custom run symbols_per_block (default: 32).
  --payload-size N           Custom run payload size bytes (default: 262144).
  --synthetic-payload        Use deterministic in-dataplane payload generation and skip large artifact files.
  --receive-timeout-ms N     Session completion timeout in ms (default: 120000).
  --peer-report-timeout-ms N Sender feedback timeout after SourceDone in ms (default: 15000).
  --packet-processors N      Dataplane packet processor lanes (default: 1).
  --channel-capacity N       Dataplane channel capacity (default: 2048).
  --queue-capacity N         Dataplane queue capacity (default: 2048).
  --tc-profile PROFILE       Namespace traffic-control profile: none | tree-skew | solution-edge-rates | solution-two-edge-rates (default: none).
  --tc-target TARGET         Tree node to shape for tree-skew: relay-a | relay-b (default: relay-b).
  --tc-slow-rate-mbit N      Rate limit for shaped tree veths in Mbit/s (default: 100).
  --tc-slow-delay-ms N       Added one-way delay for shaped tree veths in ms (default: 20).
  --tc-min-rate-mbit N       Minimum per-edge rate for solution-* tc profiles in Mbit/s (default: 0).
  --wire-overhead-comp F     solution-* profiles: multiply node budgets and per-edge rate/ceil by F (default: 1.0456, HTB counts wire bytes).
  --link-delay-ms MS         solution-* profiles: one-way delay on every edge, ingress-only (default: per-edge delay_ms from the scenario JSON).
  --buffer-bdp F             solution-* profiles: netem queue = (1 + F) x BDP packets (default: 1).
  --data-loss-pct P          solution-* profiles: loss % on data leaves and the ACK class of host-ingress devices (default: 0).
  --control-loss-pct P       solution-* profiles: loss % on the CS6 control class of host-ingress devices (default: 0).
  --edge-capacities-json P   testbed-parity: override every scenario edge capacity with the capacity plan.json initial_mbps (case suffix -cap-<label>).
  --capacity-schedule-json P testbed-parity: implies the plan's initial_mbps; limits sized for peak; replays capacity_schedule via tools/capacity_player.py (suffix -sched-<label>).
  --keep-offloads            Do not disable tso/gso/gro (and gso_max_size/segs) on the veth devices (default: disabled).
  --tcp-buf-max BYTES        testbed-parity: per-node-netns tcp_wmem[2]/tcp_rmem[2] ceiling, set before any overlay socket (default: 33554432; 0 keeps kernel defaults).
  --require-bbr              Fail fast unless 'bbr' is listed in tcp_available_congestion_control (modprobe tcp_bbr is always attempted).
  --tree-sweep-max N         Run a sweep from 1..N trees with fixed receivers.
  --tree-sweep-receivers N   Receiver count for tree sweep (default: 20).
  --receiver-sweep-max N     Run a sweep from 1..N receivers with fixed trees.
  --receiver-sweep-trees N   Tree count for receiver sweep (default: 3).
  --status-timeout-seconds N Seconds to wait for status files per case (default: 300).
  --cpu-ceiling-pct N       Mark a run invalid above this host CPU utilization (default: 75).
  --calibration             Run the requested scenario unshaped to record max-throughput capability.
  --no-build                 Skip cargo build and use the existing binaries.
  -h, --help                 Show this help.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --case)
      case_name="${2:-}"
      shift 2
      ;;
    --mode)
      mode="${2:-}"
      shift 2
      ;;
    --receivers)
      receivers="${2:-}"
      shift 2
      ;;
    --lossless-mode)
      lossless_mode="${2:-}"
      shift 2
      ;;
    --congestion-control)
      congestion_control="${2:-}"
      shift 2
      ;;
    --require-congestion-control)
      require_congestion_control="true"
      shift
      ;;
    --no-require-congestion-control)
      require_congestion_control="false"
      shift
      ;;
    --tbp-v)
      tbp_v="${2:-}"
      shift 2
      ;;
    --tbp-v-bytes)
      tbp_v_bytes="${2:-}"
      shift 2
      ;;
    --tbp-profile)
      tbp_profile="${2:?--tbp-profile requires v5}"
      shift 2
      ;;
    --tbp-param)
      tbp_params+=("${2:-}")
      shift 2
      ;;
    --trees)
      trees="${2:-}"
      shift 2
      ;;
    --solution-json)
      solution_json="${2:-}"
      shift 2
      ;;
    --block-size)
      block_size="${2:-}"
      shift 2
      ;;
    --symbols-per-block)
      symbols_per_block="${2:-}"
      shift 2
      ;;
    --payload-size)
      payload_size="${2:-}"
      shift 2
      ;;
    --synthetic-payload)
      synthetic_payload="true"
      shift
      ;;
    --receive-timeout-ms)
      receive_timeout_ms="${2:-}"
      shift 2
      ;;
    --peer-report-timeout-ms)
      peer_report_timeout_ms="${2:-}"
      shift 2
      ;;
    --packet-processors)
      packet_processors="${2:-}"
      shift 2
      ;;
    --channel-capacity)
      channel_capacity="${2:-}"
      shift 2
      ;;
    --queue-capacity)
      queue_capacity="${2:-}"
      shift 2
      ;;
    --tc-profile)
      tc_profile="${2:-}"
      shift 2
      ;;
    --tc-target)
      tc_target="${2:-}"
      shift 2
      ;;
    --tc-slow-rate-mbit)
      tc_slow_rate_mbit="${2:-}"
      shift 2
      ;;
    --tc-slow-delay-ms)
      tc_slow_delay_ms="${2:-}"
      shift 2
      ;;
    --tc-min-rate-mbit)
      tc_min_rate_mbit="${2:-}"
      shift 2
      ;;
    --wire-overhead-comp)
      wire_overhead_comp="${2:-}"
      shift 2
      ;;
    --link-delay-ms)
      link_delay_ms="${2:-}"
      shift 2
      ;;
    --buffer-bdp)
      buffer_bdp="${2:-}"
      shift 2
      ;;
    --data-loss-pct)
      data_loss_pct="${2:-}"
      shift 2
      ;;
    --control-loss-pct)
      control_loss_pct="${2:-}"
      shift 2
      ;;
    --shaping-side)
      shaping_side="${2:?--shaping-side requires split|egress}"
      shift 2
      ;;
    --edge-capacities-json)
      edge_capacities_json="${2:?--edge-capacities-json requires a plan.json path}"
      shift 2
      ;;
    --capacity-schedule-json)
      capacity_schedule_json="${2:?--capacity-schedule-json requires a plan.json path}"
      shift 2
      ;;
    --keep-offloads)
      keep_offloads="true"
      shift
      ;;
    --tcp-buf-max)
      tcp_buf_max="${2:?--tcp-buf-max requires a byte count}"
      shift 2
      ;;
    --require-bbr)
      require_bbr="true"
      shift
      ;;
    --tree-sweep-max)
      tree_sweep_max="${2:-}"
      shift 2
      ;;
    --tree-sweep-receivers)
      tree_sweep_receivers="${2:-}"
      shift 2
      ;;
    --receiver-sweep-max)
      receiver_sweep_max="${2:-}"
      shift 2
      ;;
    --receiver-sweep-trees)
      receiver_sweep_trees="${2:-}"
      shift 2
      ;;
    --status-timeout-seconds)
      status_timeout_seconds="${2:-}"
      shift 2
      ;;
    --cpu-ceiling-pct)
      cpu_ceiling_pct="${2:-}"
      shift 2
      ;;
    --calibration)
      calibration_mode="true"
      shift
      ;;
    --no-build)
      no_build="true"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage
      exit 1
      ;;
  esac
done

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "run.sh requires Linux network namespaces." >&2
  exit 1
fi

if [[ "${EUID:-$(id -u)}" -ne 0 ]]; then
  exec sudo -E "$0" "${original_args[@]}"
fi

resolve_user_home() {
  local user="$1"
  local entry=""

  if [[ -z "$user" ]]; then
    return 1
  fi

  if command -v getent >/dev/null 2>&1; then
    entry="$(getent passwd "$user" 2>/dev/null || true)"
  fi

  if [[ -z "$entry" ]]; then
    return 1
  fi

  printf '%s\n' "$entry" | cut -d: -f6
}

require_positive_int() {
  local label="$1"
  local value="$2"

  if [[ ! "$value" =~ ^[0-9]+$ ]] || (( value <= 0 )); then
    echo "${label} must be a positive integer." >&2
    exit 1
  fi
}

require_nonnegative_int() {
  local label="$1"
  local value="$2"

  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    echo "${label} must be a non-negative integer." >&2
    exit 1
  fi
}

require_decimal() {
  local label="$1"
  local value="$2"

  if [[ ! "$value" =~ ^([0-9]+([.][0-9]*)?|[.][0-9]+)$ ]]; then
    echo "${label} must be a non-negative number." >&2
    exit 1
  fi
}

validate_mode() {
  local selected_mode="$1"

  case "$selected_mode" in
    plain|fec) ;;
    *)
      echo "--mode must be either plain or fec." >&2
      exit 1
      ;;
  esac
}

validate_lossless_options() {
  if [[ -n "${tbp_profile:-}" ]]; then
    if [[ "$tbp_profile" != v5 || "${lossless_mode:-fec}" != tbp-* ]]; then
      echo "--tbp-profile v5 requires --lossless-mode tbp-*." >&2
      exit 1
    fi
    congestion_control="${congestion_control:-cubic}"
  fi
  case "${lossless_mode:-fec}" in
    fec|tbp-family|tbp-generated|tbp-static-equal|tbp-static-lp) ;;
    *)
      echo "--lossless-mode must be fec, tbp-family, tbp-generated, tbp-static-equal, or tbp-static-lp." >&2
      exit 1
      ;;
  esac
  if [[ "${lossless_mode:-fec}" == tbp-* ]]; then
    if [[ "${mode:-fec}" != "fec" ]]; then
      echo "--lossless-mode ${lossless_mode} requires --mode fec." >&2
      exit 1
    fi
    case "${congestion_control:-bbr}" in
      bbr|cubic|default) ;;
      *)
        echo "--congestion-control must be bbr, cubic, or default." >&2
        exit 1
        ;;
    esac
    if [[ -n "$tbp_v" ]]; then
      require_decimal "--tbp-v" "$tbp_v"
      # same rule as generate.py: V must be strictly positive
      if [[ ! "$tbp_v" =~ [1-9] ]]; then
        echo "--tbp-v must be positive." >&2
        exit 1
      fi
    fi
    if [[ -n "$tbp_v_bytes" ]]; then
      require_positive_int "--tbp-v-bytes" "$tbp_v_bytes"
    fi
    local param
    for param in ${tbp_params[@]+"${tbp_params[@]}"}; do
      if [[ ! "$param" =~ ^[a-z_][a-z0-9_]*=.+$ ]]; then
        echo "--tbp-param must be KEY=VALUE with a lowercase key: ${param}" >&2
        exit 1
      fi
    done
    if [[ "$lossless_mode" == "tbp-static-lp" && -z "$solution_json" ]]; then
      echo "--lossless-mode tbp-static-lp needs --solution-json (the planner's tree weights)." >&2
      exit 1
    fi
  elif [[ -n "$congestion_control" || -n "$require_congestion_control" || -n "$tbp_v" || -n "$tbp_v_bytes" || -n "${tbp_params[*]+x}" ]]; then
    echo "--congestion-control, --[no-]require-congestion-control, --tbp-v, --tbp-v-bytes and --tbp-param only apply to --lossless-mode tbp-*." >&2
    exit 1
  fi
}

# Extra generate.py flags for the selected lossless sender.
lossless_generate_args() {
  local args=()
  if [[ "${lossless_mode:-fec}" != "fec" ]]; then
    args+=(--lossless-mode "$lossless_mode" --congestion-control "${congestion_control:-bbr}")
    if [[ -n "${tbp_profile:-}" ]]; then
      args+=(--tbp-profile "$tbp_profile")
    fi
    if [[ "$require_congestion_control" == "false" ]]; then
      args+=(--no-require-congestion-control)
    else
      args+=(--require-congestion-control)
    fi
    if [[ -n "$tbp_v" ]]; then
      args+=(--tbp-v "$tbp_v")
    fi
    if [[ -n "$tbp_v_bytes" ]]; then
      args+=(--tbp-v-bytes "$tbp_v_bytes")
    fi
    local param
    for param in ${tbp_params[@]+"${tbp_params[@]}"}; do
      args+=(--tbp-param "$param")
    done
  fi
  if ((${#args[@]})); then
    printf '%s\n' "${args[@]}"
  fi
}

validate_tc_options() {
  case "${tc_profile:-none}" in
    none|tree-skew|solution-edge-rates|solution-two-edge-rates) ;;
    *)
      echo "--tc-profile must be none, tree-skew, solution-edge-rates, or solution-two-edge-rates." >&2
      exit 1
      ;;
  esac

  case "${tc_target:-relay-b}" in
    relay-a|relay-b) ;;
    *)
      echo "--tc-target must be either relay-a or relay-b." >&2
      exit 1
      ;;
  esac

  require_positive_int "--tc-slow-rate-mbit" "${tc_slow_rate_mbit:-100}"
  require_nonnegative_int "--tc-slow-delay-ms" "${tc_slow_delay_ms:-20}"
  require_nonnegative_int "--tc-min-rate-mbit" "${tc_min_rate_mbit:-0}"
  require_decimal "--wire-overhead-comp" "${wire_overhead_comp}"
  if ! awk -v v="$wire_overhead_comp" 'BEGIN { exit !(v > 0) }'; then
    echo "--wire-overhead-comp must be positive." >&2
    exit 1
  fi
  if [[ -n "$link_delay_ms" ]]; then
    require_decimal "--link-delay-ms" "$link_delay_ms"
  fi
  require_decimal "--buffer-bdp" "${buffer_bdp}"
  require_decimal "--data-loss-pct" "${data_loss_pct}"
  require_decimal "--control-loss-pct" "${control_loss_pct}"
  if [[ -n "$tcp_buf_max" ]]; then
    require_nonnegative_int "--tcp-buf-max" "$tcp_buf_max"
  fi

  if [[ "${tc_profile:-none}" == solution-* && -z "${solution_json:-}" ]]; then
    echo "--tc-profile ${tc_profile} requires --solution-json." >&2
    exit 1
  fi
  local capacity_file
  for capacity_file in "$edge_capacities_json" "$capacity_schedule_json"; do
    if [[ -n "$capacity_file" && ! -f "$capacity_file" ]]; then
      echo "capacity plan not found: ${capacity_file}" >&2
      exit 1
    fi
  done
  if [[ ( -n "$edge_capacities_json" || -n "$capacity_schedule_json" ) && "${tc_profile:-none}" != solution-* ]]; then
    echo "--edge-capacities-json/--capacity-schedule-json require a solution-* --tc-profile." >&2
    exit 1
  fi
}

validate_run_request() {
  local selected_mode="$1"
  local selected_receivers="$2"
  local selected_trees="$3"
  local selected_block_size="$4"
  local selected_symbols_per_block="$5"
  local selected_payload_size="$6"
  local selected_receive_timeout_ms="$7"
  local selected_packet_processors="$8"
  local selected_channel_capacity="$9"
  local selected_queue_capacity="${10}"

  validate_mode "$selected_mode"
  require_positive_int "--receivers" "$selected_receivers"
  require_positive_int "--trees" "$selected_trees"
  require_positive_int "--block-size" "$selected_block_size"
  require_positive_int "--symbols-per-block" "$selected_symbols_per_block"
  require_positive_int "--payload-size" "$selected_payload_size"
  require_positive_int "--receive-timeout-ms" "$selected_receive_timeout_ms"
  require_positive_int "--packet-processors" "$selected_packet_processors"
  require_positive_int "--channel-capacity" "$selected_channel_capacity"
  require_positive_int "--queue-capacity" "$selected_queue_capacity"

  if [[ "$selected_mode" == "plain" ]] && (( selected_trees != 1 )); then
    echo "plain mode only supports exactly one tree." >&2
    exit 1
  fi
}

# Short label for a capacity plan file: its basename, or its directory name for plan.json.
capacity_plan_label() {
  local path="$1" base dir
  base="$(basename "$path" .json)"
  if [[ "$base" == "plan" ]]; then
    dir="$(cd "$(dirname "$path")" && pwd)"
    base="$(basename "$dir")"
  fi
  printf '%s' "$base" | tr -c 'A-Za-z0-9_.-' '_'
}

make_case_name() {
  local prefix="$1"
  local selected_mode="$2"
  local selected_receivers="$3"
  local selected_trees="$4"
  local selected_block_size="$5"
  local selected_symbols_per_block="$6"
  local selected_packet_processors="$7"
  local selected_channel_capacity="$8"
  local selected_queue_capacity="$9"

  printf '%s-%s-%st-%sr-b%s-s%s-p%s-c%s-q%s' \
    "$prefix" \
    "$selected_mode" \
    "$selected_trees" \
    "$selected_receivers" \
    "$selected_block_size" \
    "$selected_symbols_per_block" \
    "$selected_packet_processors" \
    "$selected_channel_capacity" \
    "$selected_queue_capacity"

  if [[ "${tc_profile:-none}" != "none" ]]; then
    printf -- '-tc%s-%s-%sm-%sms' \
      "$tc_profile" \
      "$tc_target" \
      "$tc_slow_rate_mbit" \
      "$tc_slow_delay_ms"
    if [[ "${tc_min_rate_mbit:-0}" != "0" ]]; then
      printf -- '-floor%sm' "$tc_min_rate_mbit"
    fi
  fi
  if [[ -n "$capacity_schedule_json" ]]; then
    printf -- '-sched-%s' "$(capacity_plan_label "$capacity_schedule_json")"
  elif [[ -n "$edge_capacities_json" ]]; then
    printf -- '-cap-%s' "$(capacity_plan_label "$edge_capacities_json")"
  fi
  if [[ "${lossless_mode:-fec}" != "fec" ]]; then
    printf -- '-%s' "$lossless_mode"
  fi
  if [[ "$calibration_mode" == "true" ]]; then
    printf -- '-calibration'
  fi
}

validate_solution_json() {
  if [[ -z "${solution_json:-}" ]]; then
    return 0
  fi

  if [[ ! -f "$solution_json" ]]; then
    echo "--solution-json not found: ${solution_json}" >&2
    exit 1
  fi
}

build_binaries() {
  if [[ "$no_build" == "true" ]]; then
    return
  fi

  local cargo_prefix=()
  local resolved_cargo_bin="$cargo_bin"

  if [[ "${EUID:-$(id -u)}" -eq 0 && -n "${SUDO_USER:-}" && "${SUDO_USER}" != "root" ]]; then
    local invoking_home=""
    local invoking_cargo_home=""
    local invoking_rustup_home=""

    invoking_home="$(resolve_user_home "$SUDO_USER" || true)"
    if [[ -z "$invoking_home" ]]; then
      echo "Could not determine the home directory for sudo user ${SUDO_USER}." >&2
      echo "Build the binaries manually, then rerun with --no-build." >&2
      exit 1
    fi

    invoking_cargo_home="${CARGO_HOME:-${invoking_home}/.cargo}"
    invoking_rustup_home="${RUSTUP_HOME:-${invoking_home}/.rustup}"
    resolved_cargo_bin="${resolved_cargo_bin:-${invoking_cargo_home}/bin/cargo}"
    cargo_prefix=(
      sudo -u "$SUDO_USER"
      env
      "HOME=${invoking_home}"
      "CARGO_HOME=${invoking_cargo_home}"
      "RUSTUP_HOME=${invoking_rustup_home}"
      "PATH=${invoking_cargo_home}/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
    )
  else
    resolved_cargo_bin="${resolved_cargo_bin:-$(command -v cargo 2>/dev/null || true)}"
  fi

  if [[ -z "$resolved_cargo_bin" || ! -x "$resolved_cargo_bin" ]]; then
    echo "cargo was not found for the current build context." >&2
    echo "Run this script without sudo so it can re-exec itself after building, or build manually and rerun with --no-build." >&2
    exit 1
  fi

  (
    cd "$root_dir"
    "${cargo_prefix[@]}" "$resolved_cargo_bin" build -p controller --release
    "${cargo_prefix[@]}" "$resolved_cargo_bin" build -p nextmini --release --features python-extension
  )
}

wait_for_port() {
  local host="$1"
  local port="$2"
  local pid="${3:-}"
  local label="${4:-service}"
  local deadline=$((SECONDS + 30))
  while (( SECONDS < deadline )); do
    if port_is_open "$host" "$port"; then
      return 0
    fi
    if [[ -n "$pid" ]] && ! kill -0 "$pid" >/dev/null 2>&1; then
      echo "${label} exited before ${host}:${port} became reachable." >&2
      return 1
    fi
    sleep 1
  done
  return 1
}

port_is_open() {
  local host="$1"
  local port="$2"
  (echo >"/dev/tcp/${host}/${port}") >/dev/null 2>&1
}

assert_port_available() {
  local host="$1"
  local port="$2"

  if port_is_open "$host" "$port"; then
    echo "Required port ${host}:${port} is already in use." >&2
    echo "Stop the conflicting service or container before running ns-lossless." >&2
    return 1
  fi
}

report_case_logs() {
  local case_dir="$1"

  if [[ -f "${case_dir}/controller.log" ]]; then
    echo "Controller log tail:" >&2
    tail -n 40 "${case_dir}/controller.log" >&2 || true
  fi

  if [[ -f "${case_dir}/dataplane.log" ]]; then
    echo "Dataplane log tail:" >&2
    tail -n 40 "${case_dir}/dataplane.log" >&2 || true
  fi
}

# Wait until Postgres accepts connections (not merely until the port is open).
wait_for_postgres_ready() {
  local deadline=$((SECONDS + 60))
  local have_probe="false"

  while (( SECONDS < deadline )); do
    if command -v docker >/dev/null 2>&1 &&
      docker ps --format '{{.Names}}' 2>/dev/null | grep -Fx -- "$database_container_name" >/dev/null; then
      have_probe="true"
      if docker exec "$database_container_name" pg_isready -U postgres >/dev/null 2>&1; then
        return 0
      fi
    fi
    if command -v pg_isready >/dev/null 2>&1; then
      have_probe="true"
      if pg_isready -h 127.0.0.1 -p 5432 >/dev/null 2>&1; then
        return 0
      fi
    fi
    if [[ "$have_probe" == "false" ]]; then
      echo "Neither 'docker exec ${database_container_name} pg_isready' nor host pg_isready is available; falling back to the TCP port probe." >&2
      port_is_open 127.0.0.1 5432 && return 0
    fi
    sleep 1
  done

  echo "Postgres did not report ready (pg_isready) within 60 s on 127.0.0.1:5432 / container ${database_container_name}." >&2
  return 1
}

ensure_database() {
  if ! port_is_open 127.0.0.1 5432; then
    (
      cd "$root_dir"
      bash utils/start-database.sh
    )

    if ! wait_for_port 127.0.0.1 5432 "" "Postgres"; then
      if command -v docker >/dev/null 2>&1; then
        if docker ps -a --format '{{.Names}}' | grep -Fx -- "$database_container_name" >/dev/null; then
          if ! docker port "$database_container_name" 5432 >/dev/null 2>&1; then
            echo "Database container '$database_container_name' is not publishing host port 5432." >&2
            echo "Recreate that container so the controller can reach 127.0.0.1:5432." >&2
            exit 1
          fi
        fi
      fi

      echo "Postgres did not become reachable on 127.0.0.1:5432." >&2
      exit 1
    fi
  fi

  wait_for_postgres_ready || exit 1
}

# Try to load tcp_bbr and record which congestion controls the kernel offers.
preflight_congestion_control() {
  if modprobe tcp_bbr >/dev/null 2>&1; then
    bbr_modprobe_ok="true"
  else
    echo "modprobe tcp_bbr failed or is unavailable (continuing)." >&2
  fi
  bbr_available_cc="$(cat /proc/sys/net/ipv4/tcp_available_congestion_control 2>/dev/null || true)"
  echo "tcp_available_congestion_control: ${bbr_available_cc:-<unreadable>}"
  if [[ "$require_bbr" == "true" ]] && ! grep -qw bbr <<<"$bbr_available_cc"; then
    echo "--require-bbr: 'bbr' is not listed in tcp_available_congestion_control (${bbr_available_cc:-unreadable})." >&2
    exit 1
  fi
  # TBP data sockets verify BBR at startup when required (the default); fail here instead of
  # on every dataplane node.
  if [[ "${lossless_mode:-fec}" == tbp-* && "${congestion_control:-bbr}" == "bbr" && "${require_congestion_control:-}" != "false" ]] \
    && ! grep -qw bbr <<<"$bbr_available_cc"; then
    echo "--lossless-mode ${lossless_mode} requires TCP congestion control 'bbr', but it is not listed in tcp_available_congestion_control (${bbr_available_cc:-unreadable}) after 'modprobe tcp_bbr'. Load tcp_bbr, or pass --congestion-control cubic|default or --no-require-congestion-control." >&2
    exit 1
  fi
}

generate_case() {
  local case_dir="$1"
  shift
  python3 "${script_dir}/generate.py" --out-dir "$case_dir" "$@"
}

start_controller() {
  local case_dir="$1"
  local controller_pid=""

  assert_port_available 127.0.0.1 3000
  mkdir -p "${case_dir}/controller-run"
  cp "${case_dir}/controller-config.toml" "${case_dir}/controller-run/config.toml"
  echo "Starting controller for case $(basename "$case_dir")."
  (
    cd "${case_dir}/controller-run"
    RUST_LOG="${RUST_LOG:-info}" "$controller_bin" >"${case_dir}/controller.log" 2>&1 &
    echo $! >"${case_dir}/controller.pid"
  )
  controller_pid="$(cat "${case_dir}/controller.pid")"

  if ! wait_for_port 127.0.0.1 3000 "$controller_pid" "controller"; then
    echo "Controller failed to bind 127.0.0.1:3000 for case ${case_dir}." >&2
    report_case_logs "$case_dir"
    exit 1
  fi
}

start_dataplane() {
  local case_dir="$1"
  echo "Starting dataplane for case $(basename "$case_dir")."
  RUST_LOG="${RUST_LOG:-info}" "$dataplane_bin" --config-path "${case_dir}/dataplane-config.toml" \
    >"${case_dir}/dataplane.log" 2>&1 &
  echo $! >"${case_dir}/dataplane.pid"
}

start_capacity_player() {
  local case_dir="$1"
  if [[ -z "$capacity_schedule_json" ]]; then
    return 0
  fi
  if [[ ! -f "${case_dir}/tc-edge-classes.json" || ! -f "${case_dir}/node-namespace-pids.json" ]]; then
    echo "capacity schedule requested but the testbed-parity plan did not produce its edge map." >&2
    exit 1
  fi
  python3 "${script_dir}/tools/capacity_player.py" \
    --plan "$capacity_schedule_json" \
    --edge-classes "${case_dir}/tc-edge-classes.json" \
    --ns-pids "${case_dir}/node-namespace-pids.json" \
    --out-dir "$case_dir" \
    --watch-pid "$$" \
    >"${case_dir}/capacity-player.stdout" 2>&1 &
  echo $! >"${case_dir}/capacity-player.pid"
  echo "Started capacity player (t=0 now) for case $(basename "$case_dir")."
}

stop_capacity_player() {
  local case_dir="$1"
  if [[ -f "${case_dir}/capacity-player.pid" ]]; then
    local player_pid
    player_pid="$(cat "${case_dir}/capacity-player.pid")"
    kill "$player_pid" >/dev/null 2>&1 || true
    wait "$player_pid" 2>/dev/null || true
    rm -f "${case_dir}/capacity-player.pid"
  fi
}

stop_case() {
  local case_dir="$1"
  local config_path="${case_dir}/dataplane-config.toml"
  stop_capacity_player "$case_dir"
  stop_cpu_monitor "$case_dir"
  if [[ -f "${case_dir}/dataplane.pid" ]]; then
    kill "$(cat "${case_dir}/dataplane.pid")" >/dev/null 2>&1 || true
    wait "$(cat "${case_dir}/dataplane.pid")" 2>/dev/null || true
    rm -f "${case_dir}/dataplane.pid"
  fi
  if [[ -f "${case_dir}/controller.pid" ]]; then
    kill "$(cat "${case_dir}/controller.pid")" >/dev/null 2>&1 || true
    wait "$(cat "${case_dir}/controller.pid")" 2>/dev/null || true
    rm -f "${case_dir}/controller.pid"
  fi
  while IFS= read -r pid; do
    [[ -z "$pid" ]] && continue
    kill "$pid" >/dev/null 2>&1 || true
    wait "$pid" 2>/dev/null || true
  done < <(
    ps -eo pid=,args= | awk -v bin="$dataplane_bin" -v cfg="$config_path" '
      index($0, bin " --config-path " cfg) { print $1 }
    '
  )
  ARTIFACTS_ROOT="$case_dir" bash "${script_dir}/cleanup.sh" --config "${case_dir}/dataplane-config.toml" >/dev/null 2>&1 || true
}

start_cpu_monitor() {
  local case_dir="$1"
  local samples_path="${case_dir}/cpu-utilization.csv"

  python3 "${script_dir}/tools/cpu_monitor.py" sample --output "$samples_path" &
  current_cpu_sampler_pid=$!
  current_cpu_case_dir="$case_dir"
  printf '%s\n' "$current_cpu_sampler_pid" >"${case_dir}/cpu-monitor.pid"
}

stop_cpu_monitor() {
  local case_dir="$1"
  if [[ -z "$current_cpu_sampler_pid" || "$current_cpu_case_dir" != "$case_dir" ]]; then
    return 0
  fi

  kill "$current_cpu_sampler_pid" >/dev/null 2>&1 || true
  wait "$current_cpu_sampler_pid" 2>/dev/null || true
  rm -f "${case_dir}/cpu-monitor.pid"
  current_cpu_sampler_pid=""
  current_cpu_case_dir=""

  local summarize_args=(
    summarize "${case_dir}/cpu-utilization.csv"
    --ceiling-pct "$cpu_ceiling_pct"
    --ledger "${case_dir}/run-ledger.json"
    --metrics-dir "${case_dir}/artifacts"
  )
  if [[ "$calibration_mode" == "true" ]]; then
    summarize_args+=(--calibration)
  fi
  python3 "${script_dir}/tools/cpu_monitor.py" "${summarize_args[@]}" \
    >"${case_dir}/cpu-validity.json"
}

wait_for_veth_devices() {
  local n_nodes="$1"
  local deadline=$((SECONDS + 30))

  while (( SECONDS < deadline )); do
    local missing="false"
    for ((idx = 0; idx < n_nodes; idx++)); do
      if [[ ! -e "/sys/class/net/veth${idx}a" ]]; then
        missing="true"
        break
      fi
    done

    if [[ "$missing" == "false" ]]; then
      return 0
    fi

    sleep 0.1
  done

  echo "Timed out waiting for namespace veth devices." >&2
  return 1
}

find_node_namespace_pid() {
  local dataplane_parent_pid="$1"
  local node_id="$2"
  local target_ip="172.16.8.$((node_id + 1))"
  local deadline=$((SECONDS + 30))

  while (( SECONDS < deadline )); do
    local child_pid
    while IFS= read -r child_pid; do
      [[ -z "$child_pid" ]] && continue
      if nsenter -t "$child_pid" -n ip -o -4 addr show 2>/dev/null |
        grep -F " ${target_ip}/" >/dev/null; then
        printf '%s\n' "$child_pid"
        return 0
      fi
    done < <(pgrep -P "$dataplane_parent_pid" 2>/dev/null || true)
    sleep 0.1
  done

  echo "Could not find network namespace for node ${node_id}." >&2
  return 1
}

# Execute the testbed-parity plan from tools/tc_testbed.py: offloads off, node-budget HTB
# trees with every scenario edge, ingress-only netem, CS6/ACK isolation.
apply_testbed_parity_tc() {
  local case_dir="$1"
  local n_nodes="$2"
  local tc_log="$3"
  local plan_file="${case_dir}/tc-testbed-commands.tsv"
  local parity_file="${case_dir}/testbed-parity.json"
  local readback_file="${case_dir}/offload-readback.txt"
  # nproc --all: an inherited affinity mask must not shrink the per-node CPU groups
  local ncpu
  ncpu="$(nproc --all 2>/dev/null || nproc)"
  local plan_args=(
    plan "$solution_json"
    --n-nodes "$n_nodes"
    --n-cpus "$ncpu"
    --wire-overhead-comp "$wire_overhead_comp"
    --buffer-bdp "$buffer_bdp"
    --data-loss-pct "$data_loss_pct"
    --control-loss-pct "$control_loss_pct"
    --available-cc "$bbr_available_cc"
    --modprobe-ok "$bbr_modprobe_ok"
    --commands-output "$plan_file"
    --metadata-output "$parity_file"
  )
  if [[ -n "$link_delay_ms" ]]; then
    plan_args+=(--link-delay-ms "$link_delay_ms")
  fi
  plan_args+=(--shaping-side "$shaping_side")
  if [[ -n "$tcp_buf_max" ]]; then
    plan_args+=(--tcp-buf-max "$tcp_buf_max")
  fi
  if [[ -n "$edge_capacities_json" ]]; then
    plan_args+=(--edge-capacities-json "$edge_capacities_json")
  fi
  if [[ -n "$capacity_schedule_json" ]]; then
    plan_args+=(--capacity-schedule-json "$capacity_schedule_json"
      --edge-classes-output "${case_dir}/tc-edge-classes.json")
  fi
  if [[ "$keep_offloads" == "true" ]]; then
    plan_args+=(--keep-offloads)
  elif ! command -v ethtool >/dev/null 2>&1; then
    echo "ethtool not found: offloads cannot be disabled (continuing)." | tee -a "$tc_log" >&2
  fi
  python3 "${script_dir}/tools/tc_testbed.py" "${plan_args[@]}"
  echo "plan_file=${plan_file}" >>"$tc_log"
  : >"$readback_file"

  local dataplane_parent_pid
  dataplane_parent_pid="$(cat "${case_dir}/dataplane.pid")"
  local -A namespace_pids=()
  local kind scope node cmd
  while IFS=$'\t' read -r kind scope node cmd; do
    [[ -z "$kind" ]] && continue
    local argv=()
    read -r -a argv <<<"$cmd"
    local prefix=()
    if [[ "$scope" == "node" ]]; then
      if [[ -z "${namespace_pids[$node]:-}" ]]; then
        namespace_pids[$node]="$(find_node_namespace_pid "$dataplane_parent_pid" "$node")"
      fi
      prefix=(nsenter -t "${namespace_pids[$node]}" -n)
    fi
    case "$kind" in
      run)
        # stdout (e.g. set_tcp_buffers.sh's readback) goes to the tc log; a failure aborts the case
        "${prefix[@]}" "${argv[@]}" >>"$tc_log"
        ;;
      soft)
        "${prefix[@]}" "${argv[@]}" >>"$tc_log" 2>&1 || echo "tolerated failure: ${prefix[*]} ${argv[*]}" >>"$tc_log"
        ;;
      readback)
        {
          echo "dev=${argv[$((${#argv[@]} - 1))]}"
          "${prefix[@]}" "${argv[@]}" 2>&1 || true
        } | tee -a "$readback_file" >>"$tc_log"
        ;;
      log)
        {
          echo "# ${prefix[*]} ${argv[*]}"
          "${prefix[@]}" "${argv[@]}" 2>&1 || true
        } >>"$tc_log"
        ;;
      *)
        echo "unknown tc plan entry kind: ${kind}" >&2
        return 1
        ;;
    esac
  done <"$plan_file"
  python3 "${script_dir}/tools/tc_testbed.py" readback "$parity_file" "$readback_file"

  if [[ -n "$capacity_schedule_json" ]]; then
    # node -> netns pid map for tools/capacity_player.py (started right after the controller)
    local ns_node
    for ((ns_node = 1; ns_node <= n_nodes; ns_node++)); do
      if [[ -z "${namespace_pids[$ns_node]:-}" ]]; then
        namespace_pids[$ns_node]="$(find_node_namespace_pid "$dataplane_parent_pid" "$ns_node" 2>/dev/null)" || unset "namespace_pids[$ns_node]"
      fi
    done
    {
      printf '{'
      local sep=""
      for ns_node in "${!namespace_pids[@]}"; do
        printf '%s"%s": %s' "$sep" "$ns_node" "${namespace_pids[$ns_node]}"
        sep=", "
      done
      printf '}\n'
    } >"${case_dir}/node-namespace-pids.json"
  fi

  # Emulate one machine per node: pin each node process (all threads) to the same CPU group its
  # veth pair's RPS uses (tools/tc_testbed.py cpu_group_for_node: min(4, ncpu / n_nodes) CPUs at
  # width * (node - 1)), so a node's user and kernel work stays on its own disjoint cores instead
  # of contending for other nodes' qdisc locks.
  if [[ "$keep_offloads" != "true" ]] && command -v taskset >/dev/null 2>&1; then
    local width node first last pid
    width=$(( ncpu / (n_nodes > 1 ? n_nodes : 1) ))
    (( width > 4 )) && width=4
    (( width < 1 )) && width=1
    echo "cpu_groups ncpu=${ncpu} n_nodes=${n_nodes} rps_group_width=${width}" >>"$tc_log"
    for ((node = 1; node <= n_nodes; node++)); do
      pid="${namespace_pids[$node]:-}"
      if [[ -z "$pid" ]]; then
        pid="$(find_node_namespace_pid "$dataplane_parent_pid" "$node" 2>/dev/null)" || continue
      fi
      first=$(( (width * (node - 1)) % ncpu ))
      last=$(( first + width - 1 ))
      (( last >= ncpu )) && last=$(( ncpu - 1 ))
      echo "cpu_group node=${node} cpus=${first}-${last}" >>"$tc_log"
      taskset -a -cp "${first}-${last}" "$pid" >>"$tc_log" 2>&1 ||
        echo "tolerated failure: taskset node ${node}" >>"$tc_log"
    done
  fi
}

apply_tc_profile() {
  local case_dir="$1"
  local receivers="$2"
  local trees="$3"

  if [[ "${tc_profile:-none}" == "none" ]]; then
    return 0
  fi

  if ! command -v tc >/dev/null 2>&1; then
    echo "--tc-profile requires iproute2 'tc'." >&2
    return 1
  fi

  local n_nodes
  n_nodes="$(awk -F'= *' '/^n_nodes =/{print $2; exit}' "${case_dir}/dataplane-config.toml" | tr -d '[:space:]')"
  if [[ -z "$n_nodes" ]]; then
    n_nodes=$((1 + (trees * 2) + receivers))
  fi
  wait_for_veth_devices "$n_nodes"

  local tc_log="${case_dir}/tc-profile.txt"
  {
    echo "profile=${tc_profile}"
    echo "target=${tc_target}"
    echo "slow_rate_mbit=${tc_slow_rate_mbit}"
    echo "slow_delay_ms=${tc_slow_delay_ms}"
    echo "min_rate_mbit=${tc_min_rate_mbit}"
    echo "wire_overhead_comp=${wire_overhead_comp}"
    echo "link_delay_ms=${link_delay_ms:-scenario}"
    echo "buffer_bdp=${buffer_bdp}"
    echo "data_loss_pct=${data_loss_pct}"
    echo "control_loss_pct=${control_loss_pct}"
    echo "keep_offloads=${keep_offloads}"
    echo "tcp_buf_max=${tcp_buf_max:-default}"
  } >"$tc_log"

  case "$tc_profile" in
    tree-skew)
      for ((tree_idx = 0; tree_idx < trees; tree_idx++)); do
        if (( tree_idx % 2 == 0 )); then
          continue
        fi

        local node_id
        case "$tc_target" in
          relay-a) node_id=$((2 + (tree_idx * 2))) ;;
          relay-b) node_id=$((3 + (tree_idx * 2))) ;;
        esac

        local dev="veth$((node_id - 1))a"
        echo "tree=${tree_idx} node_id=${node_id} dev=${dev}" >>"$tc_log"
        tc qdisc del dev "$dev" root >/dev/null 2>&1 || true
        if (( tc_slow_delay_ms > 0 )); then
          tc qdisc replace dev "$dev" root netem delay "${tc_slow_delay_ms}ms" rate "${tc_slow_rate_mbit}mbit"
        else
          tc qdisc replace dev "$dev" root netem rate "${tc_slow_rate_mbit}mbit"
        fi
        tc qdisc show dev "$dev" >>"$tc_log"
      done
      ;;
    solution-edge-rates|solution-two-edge-rates)
      local edge_file="${case_dir}/tc-solution-edges.tsv"
      local node_budget_file="${case_dir}/tc-node-budgets.tsv"
      local node_budget_edge_file="${case_dir}/tc-node-budget-edges.tsv"
      python3 "${script_dir}/tools/solution_edges.py" \
        "$solution_json" \
        --profile "$tc_profile" \
        --min-rate-mbit "${tc_min_rate_mbit:-0}" \
        --wire-overhead-comp "$wire_overhead_comp" \
        --node-budgets-output "$node_budget_file" \
        --node-budget-edges-output "$node_budget_edge_file" \
        >"$edge_file"

      {
        echo "solution_json=${solution_json}"
        echo "edge_file=${edge_file}"
        echo "node_budget_file=${node_budget_file}"
        echo "node_budget_edge_file=${node_budget_edge_file}"
      } >>"$tc_log"

      if [[ -s "$node_budget_file" ]]; then
        apply_testbed_parity_tc "$case_dir" "$n_nodes" "$tc_log"
      else
        local shaped_devs
        shaped_devs="$(cut -f1 "$edge_file" | sort -u)"
        while IFS= read -r dev; do
          [[ -z "$dev" ]] && continue
          tc qdisc del dev "$dev" root >/dev/null 2>&1 || true
          tc qdisc replace dev "$dev" root handle 1: htb default ffff
          tc class replace dev "$dev" parent 1: classid 1:ffff htb rate 10000mbit ceil 10000mbit
        done <<<"$shaped_devs"

        local class_id=10
        local dev src_ip dst_ip bw_kbit src_node dst_node delay_ms jitter_ms loss_pct
        while IFS=$'\t' read -r dev src_ip dst_ip bw_kbit src_node dst_node delay_ms jitter_ms loss_pct; do
          [[ -z "$dev" ]] && continue
          local class_hex
          class_hex="$(printf '%x' "$class_id")"
          tc class replace dev "$dev" parent 1: classid "1:${class_hex}" htb rate "${bw_kbit}kbit" ceil "${bw_kbit}kbit"
          tc filter add dev "$dev" parent 1: protocol ip prio "$class_id" u32 \
            match ip src "${src_ip}/32" \
            match ip dst "${dst_ip}/32" \
            flowid "1:${class_hex}"
          if [[ "$delay_ms" != "0" || "$jitter_ms" != "0" || "$loss_pct" != "0" ]]; then
            local netem_args=()
            if [[ "$delay_ms" != "0" || "$jitter_ms" != "0" ]]; then
              netem_args+=(delay "${delay_ms}ms")
              if [[ "$jitter_ms" != "0" ]]; then
                netem_args+=("${jitter_ms}ms")
              fi
            fi
            if [[ "$loss_pct" != "0" ]]; then
              netem_args+=(loss "${loss_pct}%")
            fi
            tc qdisc replace dev "$dev" parent "1:${class_hex}" handle "${class_hex}:" netem "${netem_args[@]}"
          fi
          printf 'edge=%s->%s dev=%s src_ip=%s dst_ip=%s rate_kbit=%s class=1:%s delay_ms=%s jitter_ms=%s loss_pct=%s\n' \
            "$src_node" "$dst_node" "$dev" "$src_ip" "$dst_ip" "$bw_kbit" "$class_hex" \
            "$delay_ms" "$jitter_ms" "$loss_pct" >>"$tc_log"
          class_id=$((class_id + 1))
        done <"$edge_file"
        while IFS= read -r dev; do
          [[ -z "$dev" ]] && continue
          {
            tc qdisc show dev "$dev"
            tc class show dev "$dev"
            tc filter show dev "$dev" parent 1:
          } >>"$tc_log"
        done <<<"$shaped_devs"
      fi
      ;;
  esac
}

cleanup_on_exit() {
  if [[ -n "$current_case_dir" ]]; then
    stop_case "$current_case_dir"
  fi
}

wait_for_statuses() {
  local case_dir="$1"
  local expected_receivers="$2"
  local artifact_dir="${case_dir}/artifacts"
  local controller_pid=""
  local dataplane_pid=""
  local deadline=$((SECONDS + status_timeout_seconds))

  if [[ -f "${case_dir}/controller.pid" ]]; then
    controller_pid="$(cat "${case_dir}/controller.pid")"
  fi
  if [[ -f "${case_dir}/dataplane.pid" ]]; then
    dataplane_pid="$(cat "${case_dir}/dataplane.pid")"
  fi

  echo "Waiting for source and ${expected_receivers} receiver status file(s)."
  while (( SECONDS < deadline )); do
    if [[ -n "$controller_pid" ]] && ! kill -0 "$controller_pid" >/dev/null 2>&1; then
      echo "Controller exited before the case completed." >&2
      report_case_logs "$case_dir"
      return 1
    fi
    if [[ -n "$dataplane_pid" ]] && ! kill -0 "$dataplane_pid" >/dev/null 2>&1; then
      echo "Dataplane exited before the case completed." >&2
      report_case_logs "$case_dir"
      return 1
    fi

    if [[ -f "${artifact_dir}/source-1.status" ]]; then
      local ready_count
      ready_count="$(find "$artifact_dir" -maxdepth 1 -name 'receiver-*.status' | wc -l | tr -d '[:space:]')"
      if [[ "$ready_count" == "$expected_receivers" ]]; then
        return 0
      fi
    fi
    sleep 1
  done

  echo "Timed out waiting for case status files in ${artifact_dir}." >&2
  report_case_logs "$case_dir"
  return 1
}

assert_status_ok() {
  local path="$1"
  if [[ ! -f "$path" ]]; then
    echo "Missing status file: $path" >&2
    return 1
  fi
  if ! grep -qx 'ok' "$path"; then
    echo "Non-success status in $path:" >&2
    cat "$path" >&2
    return 1
  fi
}

run_case() {
  local name="$1"
  local mode="$2"
  local receivers="$3"
  local trees="$4"
  local block_size="$5"
  local symbols_per_block="$6"
  local payload_size="$7"
  local receive_timeout_ms="$8"
  local selected_packet_processors="$9"
  local selected_channel_capacity="${10}"
  local selected_queue_capacity="${11}"
  local selected_peer_report_timeout_ms="${12:-15000}"
  local case_dir="${artifacts_root}/${name}"

  current_case_dir="$case_dir"
  rm -rf "$case_dir"
  mkdir -p "$case_dir"
  echo "Preparing case ${name}."

  local generate_args=(
    "$case_dir" \
    --case-name "$name" \
    --mode "$mode" \
    --receivers "$receivers" \
    --trees "$trees" \
    --block-size "$block_size" \
    --symbols-per-block "$symbols_per_block" \
    --payload-size "$payload_size" \
    --receive-timeout-ms "$receive_timeout_ms" \
    --peer-report-timeout-ms "$selected_peer_report_timeout_ms" \
    --packet-processors "$selected_packet_processors" \
    --channel-capacity "$selected_channel_capacity" \
    --queue-capacity "$selected_queue_capacity"
  )
  if [[ -n "${solution_json:-}" ]]; then
    generate_args+=(--solution-json "$solution_json")
  fi
  if [[ "$synthetic_payload" == "true" ]]; then
    generate_args+=(--synthetic-payload)
  fi
  local lossless_arg
  while IFS= read -r lossless_arg; do
    [[ -n "$lossless_arg" ]] && generate_args+=("$lossless_arg")
  done < <(lossless_generate_args)
  generate_case "${generate_args[@]}"
  if [[ -n "${solution_json:-}" ]]; then
    python3 "${script_dir}/tools/check_laminarity.py" \
      "$solution_json" \
      --output "${case_dir}/laminarity.json" \
      --ledger "${case_dir}/run-ledger.json" \
      >/dev/null
  fi

  # Shape first, then let the overlay connect: the dataplane creates its namespaces on its own
  # and retries the controller until it is up, and the controller is what tells nodes to dial
  # each other. Every overlay TCP connection therefore starts on the shaped 20 ms paths, so no
  # congestion controller (notably BBR's 10 s min-RTT filter) learns pre-shaping RTTs.
  start_cpu_monitor "$case_dir"
  start_dataplane "$case_dir"
  apply_tc_profile "$case_dir" "$receivers" "$trees"
  start_controller "$case_dir"
  start_capacity_player "$case_dir"
  wait_for_statuses "$case_dir" "$receivers"
  stop_cpu_monitor "$case_dir"

  assert_status_ok "${case_dir}/artifacts/source-1.status"
  while IFS= read -r status_file; do
    [[ -z "$status_file" ]] && continue
    assert_status_ok "$status_file"
  done < <(find "${case_dir}/artifacts" -maxdepth 1 -name 'receiver-*.status' | sort)

  echo "Verifying hashes for case ${name}."
  local verify_args=("${case_dir}/artifacts")
  if [[ "$synthetic_payload" == "true" ]]; then
    verify_args+=(--synthetic)
  fi
  python3 "${script_dir}/verify_hashes.py" "${verify_args[@]}"
  stop_case "$case_dir"
  current_case_dir=""
  echo "Case ${name} completed successfully."
}

run_tree_sweep() {
  local max_trees="$1"
  local selected_receivers="$2"
  local selected_mode="$3"
  local selected_block_size="$4"
  local selected_symbols_per_block="$5"
  local selected_payload_size="$6"
  local selected_receive_timeout_ms="$7"
  local selected_packet_processors="$8"
  local selected_channel_capacity="$9"
  local selected_queue_capacity="${10}"

  require_positive_int "--tree-sweep-max" "$max_trees"
  require_positive_int "--tree-sweep-receivers" "$selected_receivers"

  for ((tree_count = 1; tree_count <= max_trees; tree_count++)); do
    validate_run_request \
      "$selected_mode" \
      "$selected_receivers" \
      "$tree_count" \
      "$selected_block_size" \
      "$selected_symbols_per_block" \
      "$selected_payload_size" \
      "$selected_receive_timeout_ms" \
      "$selected_packet_processors" \
      "$selected_channel_capacity" \
      "$selected_queue_capacity"

    run_case \
      "$(make_case_name tree-sweep "$selected_mode" "$selected_receivers" "$tree_count" "$selected_block_size" "$selected_symbols_per_block" "$selected_packet_processors" "$selected_channel_capacity" "$selected_queue_capacity")" \
      "$selected_mode" \
      "$selected_receivers" \
      "$tree_count" \
      "$selected_block_size" \
      "$selected_symbols_per_block" \
      "$selected_payload_size" \
      "$selected_receive_timeout_ms" \
      "$selected_packet_processors" \
      "$selected_channel_capacity" \
      "$selected_queue_capacity"
  done
}

run_receiver_sweep() {
  local max_receivers="$1"
  local selected_trees="$2"
  local selected_mode="$3"
  local selected_block_size="$4"
  local selected_symbols_per_block="$5"
  local selected_payload_size="$6"
  local selected_receive_timeout_ms="$7"
  local selected_packet_processors="$8"
  local selected_channel_capacity="$9"
  local selected_queue_capacity="${10}"

  require_positive_int "--receiver-sweep-max" "$max_receivers"
  require_positive_int "--receiver-sweep-trees" "$selected_trees"

  for ((receiver_count = 1; receiver_count <= max_receivers; receiver_count++)); do
    validate_run_request \
      "$selected_mode" \
      "$receiver_count" \
      "$selected_trees" \
      "$selected_block_size" \
      "$selected_symbols_per_block" \
      "$selected_payload_size" \
      "$selected_receive_timeout_ms" \
      "$selected_packet_processors" \
      "$selected_channel_capacity" \
      "$selected_queue_capacity"

    run_case \
      "$(make_case_name receiver-sweep "$selected_mode" "$receiver_count" "$selected_trees" "$selected_block_size" "$selected_symbols_per_block" "$selected_packet_processors" "$selected_channel_capacity" "$selected_queue_capacity")" \
      "$selected_mode" \
      "$receiver_count" \
      "$selected_trees" \
      "$selected_block_size" \
      "$selected_symbols_per_block" \
      "$selected_payload_size" \
      "$selected_receive_timeout_ms" \
      "$selected_packet_processors" \
      "$selected_channel_capacity" \
      "$selected_queue_capacity"
  done
}

trap cleanup_on_exit EXIT

require_positive_int "--status-timeout-seconds" "$status_timeout_seconds"
if [[ ! "$cpu_ceiling_pct" =~ ^([0-9]+([.][0-9]*)?|[.][0-9]+)$ ]]; then
  echo "--cpu-ceiling-pct must be a number in (0, 100]." >&2
  exit 1
fi
if ! awk -v ceiling="$cpu_ceiling_pct" 'BEGIN { exit !(ceiling > 0 && ceiling <= 100) }'; then
  echo "--cpu-ceiling-pct must be in (0, 100]." >&2
  exit 1
fi
if [[ "$calibration_mode" == "true" ]]; then
  if [[ "${tc_profile:-none}" != "none" ]]; then
    echo "Calibration mode disabled the requested tc profile to remain unshaped."
  fi
  tc_profile="none"
fi
validate_tc_options
validate_lossless_options
validate_solution_json
if [[ "$require_bbr" == "true" || "${tc_profile:-none}" == solution-* || ( "${lossless_mode:-fec}" == tbp-* && "${congestion_control:-bbr}" == "bbr" ) ]]; then
  preflight_congestion_control
fi

if [[ -n "$case_name" ]]; then
  if [[ -n "$mode" || -n "$receivers" || -n "$trees" || -n "$solution_json" || -n "$block_size" || -n "$symbols_per_block" || -n "$payload_size" || "$synthetic_payload" == "true" || -n "$receive_timeout_ms" || -n "$peer_report_timeout_ms" || -n "$packet_processors" || -n "$channel_capacity" || -n "$queue_capacity" || "${tc_profile:-none}" != "none" || -n "$tree_sweep_max" || -n "$receiver_sweep_max" || "$calibration_mode" == "true" || -n "$lossless_mode" ]]; then
    echo "--case cannot be combined with custom run or sweep options." >&2
    exit 1
  fi
fi

if [[ ( -n "$tree_sweep_max" || -n "$receiver_sweep_max" ) && ( -n "$receivers" || -n "$trees" ) ]]; then
  echo "--receivers and --trees are only for one-off custom runs." >&2
  echo "Use --tree-sweep-receivers or --receiver-sweep-trees with sweep options." >&2
  exit 1
fi

build_binaries
ensure_database
mkdir -p "$artifacts_root"

if [[ -n "$case_name" ]]; then
  case "$case_name" in
    plain-1r) run_case plain-1r plain 1 1 8192 32 262144 120000 1 2048 2048 ;;
    fec-1r) run_case fec-1r fec 1 1 8192 32 262144 120000 1 2048 2048 ;;
    fec-2r-block) run_case fec-2r-block fec 2 2 4096 32 393216 120000 1 2048 2048 ;;
    fec-2r-symbols) run_case fec-2r-symbols fec 2 2 8192 16 393216 120000 1 2048 2048 ;;
    raptorq-2t-2r-k2400) run_case raptorq-2t-2r-k2400 fec 2 2 2457600 2400 67108864 120000 1 2048 2048 ;;
    *)
      echo "Unknown case: ${case_name}" >&2
      exit 1
      ;;
  esac
  exit 0
fi

selected_mode="${mode:-fec}"
selected_block_size="${block_size:-8192}"
selected_symbols_per_block="${symbols_per_block:-32}"
selected_payload_size="${payload_size:-262144}"
selected_receive_timeout_ms="${receive_timeout_ms:-120000}"
selected_peer_report_timeout_ms="${peer_report_timeout_ms:-15000}"
require_positive_int "--peer-report-timeout-ms" "$selected_peer_report_timeout_ms"
selected_packet_processors="${packet_processors:-1}"
selected_channel_capacity="${channel_capacity:-2048}"
selected_queue_capacity="${queue_capacity:-2048}"
ran_any="false"

if [[ -n "$tree_sweep_max" ]]; then
  run_tree_sweep \
    "$tree_sweep_max" \
    "$tree_sweep_receivers" \
    "$selected_mode" \
    "$selected_block_size" \
    "$selected_symbols_per_block" \
    "$selected_payload_size" \
    "$selected_receive_timeout_ms" \
    "$selected_packet_processors" \
    "$selected_channel_capacity" \
    "$selected_queue_capacity"
  ran_any="true"
fi

if [[ -n "$receiver_sweep_max" ]]; then
  run_receiver_sweep \
    "$receiver_sweep_max" \
    "$receiver_sweep_trees" \
    "$selected_mode" \
    "$selected_block_size" \
    "$selected_symbols_per_block" \
    "$selected_payload_size" \
    "$selected_receive_timeout_ms" \
    "$selected_packet_processors" \
    "$selected_channel_capacity" \
    "$selected_queue_capacity"
  ran_any="true"
fi

if [[ "$ran_any" == "false" && ( -n "$mode" || -n "$receivers" || -n "$trees" || -n "$solution_json" || -n "$block_size" || -n "$symbols_per_block" || -n "$payload_size" || "$synthetic_payload" == "true" || -n "$receive_timeout_ms" || -n "$peer_report_timeout_ms" || -n "$packet_processors" || -n "$channel_capacity" || -n "$queue_capacity" || "${tc_profile:-none}" != "none" || "$calibration_mode" == "true" || -n "$lossless_mode" ) ]]; then
  if [[ -z "$receivers" || -z "$trees" ]]; then
    echo "Custom runs require both --receivers and --trees." >&2
    exit 1
  fi

  validate_run_request \
    "$selected_mode" \
    "$receivers" \
    "$trees" \
    "$selected_block_size" \
    "$selected_symbols_per_block" \
    "$selected_payload_size" \
    "$selected_receive_timeout_ms" \
    "$selected_packet_processors" \
    "$selected_channel_capacity" \
    "$selected_queue_capacity"

  run_case \
    "$(make_case_name custom "$selected_mode" "$receivers" "$trees" "$selected_block_size" "$selected_symbols_per_block" "$selected_packet_processors" "$selected_channel_capacity" "$selected_queue_capacity")" \
    "$selected_mode" \
    "$receivers" \
    "$trees" \
    "$selected_block_size" \
    "$selected_symbols_per_block" \
    "$selected_payload_size" \
    "$selected_receive_timeout_ms" \
    "$selected_packet_processors" \
    "$selected_channel_capacity" \
    "$selected_queue_capacity" \
    "$selected_peer_report_timeout_ms"
  ran_any="true"
fi

if [[ "$ran_any" == "false" ]]; then
  run_case plain-1r plain 1 1 8192 32 262144 120000 1 2048 2048
fi
