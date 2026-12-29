#!/usr/bin/env bash
# TBP validation matrix: runs examples/ns-lossless/run.sh strictly serially, one case at a time,
# and collects compact artifacts under <out-dir>/<run-id>/ (see TBP_MATRIX.md).
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
run_sh="${script_dir}/run.sh"

usage() {
  cat <<'USAGE'
Usage: tbp_matrix.sh --solution-json PATH --out-dir DIR [options]

Required:
  --solution-json PATH     Solver solution.json for all suites but k1 and k1big. Receivers and trees are read from it.
  --out-dir DIR            Collected results (<DIR>/<run-id>/, <DIR>/matrix.log).
Optional:
  --k1-solution-json PATH  Solution of a second scenario for the k1 and k1big suites (skipped when absent).
  --plans-dir DIR          Dir with <name>/plan.json capacity plans: m1d m2d m3d s10d2 s100d2.
  --baseline-bin PATH      Dataplane binary for the baseline suite, the ordinary FEC sender (skipped when absent).
  --suites "a b c"         Subset of: nominal mismatch switching loss k1 baseline big k1big
                           (default: all, in that order; comma or space separated).
  --reps N                 Repetitions of the nominal suite (default 2).
  --k1-reps N              BBR repetitions per mode of the k1 suite (default 2).
  --k1-cubic-reps N        CUBIC repetitions per mode of the k1 suite (default 1).
  --prefix STR             Run-id prefix (default tbp).
  --modes "a b"            TBP senders of the nominal, mismatch, switching, k1 and k1big suites
                           (default "tbp-family tbp-generated", k1 suites generated first; also
                           tbp-static-equal tbp-static-lp).
  --ccs "a b"              Congestion controls of those suites and of loss (default "bbr cubic"; k1big is bbr only).
  --tbp-profile tuned      Load tbp-tuned.toml in every tbp-* run. The matrix still selects CC via --ccs.
  --tbp-param KEY=VALUE    Extra TBP parameter for every tbp-* run (repeatable; see run.sh).
  --only "GLOB ..."        Run only the cases whose run id (prefix included) matches one of these
                           bash globs (comma or space separated), e.g. 'tbp_mis_m1d_*'.
  --nominal-mib N          Payload MiB per suite (defaults: nominal 500, mismatch 1024,
  --mismatch-mib N         switching 2048, loss 256, k1 500, big 4096, baseline-nominal 4096).
  --switching-mib N  --loss-mib N  --k1-mib N  --big-mib N  --k1-big-mib N (k1big, default 4096)
  --packet-processors N    Default 4 (baseline suite uses 55 unless --baseline-processors).
  --channel-capacity N     Default 2048 (baseline: 1).
  --queue-capacity N       Default 2048 (baseline: 1).
  --baseline-processors N / --baseline-channel N / --baseline-queue N
  --receive-timeout-ms N   Default 300000 (env RECEIVE_TIMEOUT_MS).
  --case-timeout S         Per-case wall timeout in seconds (default 1500).
  --link-delay-ms N        Default 20.
  --sudo                   Prefix run.sh with `sudo -E` (run.sh needs root for namespaces).
  --dry-run                Print the run.sh command lines; execute nothing, write nothing.
  -h, --help
Env: CONTROLLER_BIN / NEXTMINI_BIN (as run.sh), RUST_LOG_OVERRIDE (default info).
USAGE
}

solution=""; k1_solution=""; plans_dir=""; baseline_bin=""; out_dir=""
suites="nominal mismatch switching loss k1 baseline big k1big"
reps=2; prefix="tbp"; only=""; dry_run="false"; use_sudo="false"; k1_reps=2; k1_cubic_reps=1
modes=(tbp-family tbp-generated); k1_modes=(tbp-generated tbp-family); ccs=(bbr cubic); tbp_params=()
nominal_mib=500; mismatch_mib=1024; switching_mib=2048; loss_mib=256; k1_mib=500; big_mib=4096; k1_big_mib=4096
procs=4; chan=2048; queue=2048; b_procs=55; b_chan=1; b_queue=1
recv_timeout="${RECEIVE_TIMEOUT_MS:-300000}"; case_timeout=1500; link_delay=20

while [[ $# -gt 0 ]]; do
  case "$1" in
    --solution-json) solution="$2"; shift 2 ;;
    --k1-solution-json) k1_solution="$2"; shift 2 ;;
    --plans-dir) plans_dir="$2"; shift 2 ;;
    --baseline-bin) baseline_bin="$2"; shift 2 ;;
    --out-dir) out_dir="$2"; shift 2 ;;
    --suites) suites="${2//,/ }"; shift 2 ;;
    --reps) reps="$2"; shift 2 ;;
    --k1-reps) k1_reps="$2"; shift 2 ;;
    --k1-cubic-reps) k1_cubic_reps="$2"; shift 2 ;;
    --prefix) prefix="$2"; shift 2 ;;
    --modes) read -r -a modes <<<"${2//,/ }"; k1_modes=("${modes[@]}"); shift 2 ;;
    --ccs) read -r -a ccs <<<"${2//,/ }"; shift 2 ;;
    --tbp-profile)
      [[ "${2:-}" == tuned ]] || { echo "--tbp-profile requires tuned" >&2; exit 2; }
      tbp_params+=(--tbp-profile "$2"); shift 2 ;;
    --tbp-param) tbp_params+=(--tbp-param "$2"); shift 2 ;;
    --only) only="$2"; shift 2 ;;
    --nominal-mib) nominal_mib="$2"; shift 2 ;;
    --mismatch-mib) mismatch_mib="$2"; shift 2 ;;
    --switching-mib) switching_mib="$2"; shift 2 ;;
    --loss-mib) loss_mib="$2"; shift 2 ;;
    --k1-mib) k1_mib="$2"; shift 2 ;;
    --big-mib) big_mib="$2"; shift 2 ;;
    --k1-big-mib) k1_big_mib="$2"; shift 2 ;;
    --packet-processors) procs="$2"; shift 2 ;;
    --channel-capacity) chan="$2"; shift 2 ;;
    --queue-capacity) queue="$2"; shift 2 ;;
    --baseline-processors) b_procs="$2"; shift 2 ;;
    --baseline-channel) b_chan="$2"; shift 2 ;;
    --baseline-queue) b_queue="$2"; shift 2 ;;
    --receive-timeout-ms) recv_timeout="$2"; shift 2 ;;
    --case-timeout) case_timeout="$2"; shift 2 ;;
    --link-delay-ms) link_delay="$2"; shift 2 ;;
    --sudo) use_sudo="true"; shift ;;
    --dry-run) dry_run="true"; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ -n "$solution" && -n "$out_dir" ]] || { echo "--solution-json and --out-dir are required" >&2; usage >&2; exit 2; }
[[ -f "$solution" ]] || { echo "solution not found: $solution" >&2; exit 2; }
MiB=1048576
log_file="${out_dir}/matrix.log"

log() {
  local line
  line="$(date -Iseconds) $*"
  echo "$line"
  if [[ "$dry_run" != "true" ]]; then echo "$line" >>"$log_file"; fi
}

json_count() { # file expr
  python3 -c "import json,sys;d=json.load(open(sys.argv[1]));print(len(d[sys.argv[2]]) if sys.argv[2]!='receivers' else len(d['scenario']['receivers']))" "$1" "$2"
}

plan_reference() { # plan.json -> reference_mbps or empty
  python3 -c "import json,sys;v=json.load(open(sys.argv[1])).get('reference_mbps');print('' if v is None else v)" "$1" 2>/dev/null || true
}

has() { [[ " $suites " == *" $1 "* ]]; }

selected() { # RUN_ID: matches --only (or no --only given)
  [[ -n "$only" ]] || return 0
  local globs g
  read -r -a globs <<<"${only//,/ }"
  for g in "${globs[@]}"; do
    # shellcheck disable=SC2053 # the right-hand side is a glob on purpose
    [[ "$1" == $g ]] && return 0
  done
  return 1
}

# collect CASE_DIR DEST
collect() {
  local case_dir="$1" dest="$2" f
  mkdir -p "$dest"
  if [[ -n "$case_dir" && -d "$case_dir" ]]; then
    # Recompute comparison.json for the finished case (same as the manual workflow).
    PYTHONPATH="${script_dir}/tools" python3 "${script_dir}/tools/compare_results.py" "$cur_solution" \
      --metrics-dir "${case_dir}/artifacts" --log "${case_dir}/dataplane.log" \
      --output "${case_dir}/comparison.json" --ledger "${case_dir}/run-ledger.json" >/dev/null 2>&1 || true
    [[ -d "${case_dir}/artifacts" ]] && cp -R "${case_dir}/artifacts" "${dest}/artifacts"
    for f in comparison.json cpu-validity.json cpu-utilization.csv run-ledger.json solution-import.json \
             tc-profile.txt testbed-parity.json dataplane-config.toml controller-config.toml capacity-player.json; do
      [[ -f "${case_dir}/${f}" ]] && cp "${case_dir}/${f}" "${dest}/${f}"
    done
    if [[ -f "${case_dir}/capacity-player.log" ]]; then
      tail -n 400 "${case_dir}/capacity-player.log" >"${dest}/capacity-player.tail.log" || true
    fi
    if [[ -f "${case_dir}/dataplane.log" ]]; then
      {
        grep -aE 'TBP sender summary|TBP sender generation summary|reached the startup quorum|SourceDone|SessionEnd' "${case_dir}/dataplane.log" || true
        echo "=== WARN/ERROR tail ==="
        grep -aE '\bWARN\b|\bERROR\b' "${case_dir}/dataplane.log" | tail -n 50 || true
      } >"${dest}/dataplane-key.log"
    fi
    find "${dest}" -name '*.bin' -type f -delete 2>/dev/null || true
  fi
}

# run_case ID SUITE MODE CC PAYLOAD_BYTES SOLUTION BIN(dataplane) PROCS CHAN QUEUE BUFFER_BDP REF_PLAN -- extra run.sh args...
run_case() {
  local id="$1" suite="$2" mode="$3" cc="$4" payload="$5" sol="$6" dbin="$7"
  local p="$8" c="$9" q="${10}" bdp="${11}" refplan="${12}"
  shift 13
  local extra=("$@")
  local run_id="${prefix}_${id}"
  [[ "$run_id" =~ ^[a-zA-Z0-9._-]+$ ]] || { echo "Invalid run ID '$run_id'" >&2; exit 2; }
  selected "$run_id" || return 0
  local receivers trees
  receivers="$(json_count "$sol" receivers)"; trees="$(json_count "$sol" trees)"
  local mode_args=(--mode fec)
  if [[ "$mode" != "fec" ]]; then
    mode_args+=(--lossless-mode "$mode" --congestion-control "$cc" ${tbp_params[@]+"${tbp_params[@]}"})
  fi
  local cmd=()
  if [[ "$use_sudo" == "true" ]]; then cmd+=(sudo -E); fi
  cmd+=(env)
  [[ -n "${CONTROLLER_BIN:-}" ]] && cmd+=("CONTROLLER_BIN=${CONTROLLER_BIN}")
  [[ -n "$dbin" ]] && cmd+=("NEXTMINI_BIN=${dbin}")
  cmd+=("RUST_LOG=${RUST_LOG_OVERRIDE:-info}" bash "$run_sh" "${mode_args[@]}"
    --receivers "$receivers" --trees "$trees" --solution-json "$sol"
    --block-size 131072 --symbols-per-block 16 --payload-size "$payload" --synthetic-payload
    --tc-profile solution-edge-rates --packet-processors "$p" --channel-capacity "$c" --queue-capacity "$q"
    --receive-timeout-ms "$recv_timeout" --no-build --link-delay-ms "$link_delay" --buffer-bdp "$bdp"
    --wire-overhead-comp 1.0456 ${extra[@]+"${extra[@]}"})
  if [[ "$dry_run" == "true" ]]; then
    printf '[dry-run] %s :' "$run_id"; printf ' %q' "${cmd[@]}"; printf '\n'
    return 0
  fi

  cur_solution="$sol"
  log "START ${run_id}"
  local dest="${out_dir}/${run_id}"
  rm -rf -- "$dest"; mkdir -p -- "$dest"
  # Isolate this case from manual runs and other batches, including identical case names.
  local work case_dir="" rc wall_start wall_end
  work="$(mktemp -d "$(cd "$dest" && pwd)/.case.XXXXXXXX")"
  wall_start="$(date -Iseconds)"
  set +e
  if command -v timeout >/dev/null 2>&1; then
    ARTIFACTS_ROOT="$work" timeout "$case_timeout" "${cmd[@]}" >"${dest}/harness-stdout.log" 2>&1
  else
    ARTIFACTS_ROOT="$work" "${cmd[@]}" >"${dest}/harness-stdout.log" 2>&1
  fi
  rc=$?
  set -e
  wall_end="$(date -Iseconds)"
  local candidate
  for candidate in "$work"/*; do
    if [[ -d "$candidate" ]]; then case_dir="$candidate"; break; fi
  done
  collect "$case_dir" "$dest"
  tail -n 200 "${dest}/harness-stdout.log" >"${dest}/harness-stdout.tail.log" 2>/dev/null || true
  rm -f "${dest}/harness-stdout.log"
  local ref=""
  [[ -n "$refplan" && -f "$refplan" ]] && ref="$(plan_reference "$refplan")"
  python3 - "$dest/run-meta.json" "$run_id" "$suite" "$mode" "$cc" "$payload" "$rc" "$wall_start" "$wall_end" \
    "$p" "$c" "$q" "$bdp" "$ref" "${refplan:-}" "$sol" "${extra[*]:-}" <<'PY'
import json, sys
a = sys.argv
keys = ["run_id", "suite", "mode", "cc", "payload", "rc", "wall_start", "wall_end", "p", "c", "q",
        "buffer_bdp", "reference_mbps", "plan", "solution", "extra"]
m = dict(zip(keys, a[2:]))
for k in ("payload", "rc", "p", "c", "q"):
    m[k] = int(m[k])
m["reference_mbps"] = float(m["reference_mbps"]) if m["reference_mbps"] else None
m["plan"] = m["plan"] or None
json.dump(m, open(a[1], "w"), indent=1)
PY
  if [[ "$use_sudo" == "true" ]]; then
    sudo rm -rf -- "$work"
  else
    rm -rf -- "$work"
  fi
  log "END ${run_id} rc=${rc}"
  return 0
}

if [[ "$dry_run" != "true" ]]; then mkdir -p "$out_dir"; fi
cur_solution="$solution"
base_dp="${NEXTMINI_BIN:-}"
skip() { log "SKIP suite $1: $2"; }

need_plans() {
  local d
  [[ -n "$plans_dir" ]] || { skip "$1" "--plans-dir not given"; return 1; }
  for d in "${@:2}"; do
    [[ -f "${plans_dir}/${d}/plan.json" ]] || { skip "$1" "missing ${plans_dir}/${d}/plan.json"; return 1; }
  done
}


if has nominal; then
  for rep in $(seq 1 "$reps"); do for mode in "${modes[@]}"; do for cc in "${ccs[@]}"; do
    run_case "nom${nominal_mib}_${mode#tbp-}_${cc}_r${rep}" nominal "$mode" "$cc" $((nominal_mib * MiB)) \
      "$solution" "$base_dp" "$procs" "$chan" "$queue" 1 "" --
  done; done; done
fi
if has mismatch && need_plans mismatch m1d m2d m3d; then
  for d in m1d m2d m3d; do for mode in "${modes[@]}"; do for cc in "${ccs[@]}"; do
    run_case "mis_${d}_${mode#tbp-}_${cc}" mismatch "$mode" "$cc" $((mismatch_mib * MiB)) "$solution" "$base_dp" \
      "$procs" "$chan" "$queue" 1 "${plans_dir}/${d}/plan.json" -- --edge-capacities-json "${plans_dir}/${d}/plan.json"
  done; done; done
fi
if has switching && need_plans switching s10d2 s100d2; then
  for s in s10d2 s100d2; do for mode in "${modes[@]}"; do for cc in "${ccs[@]}"; do
    run_case "sw_${s}_${mode#tbp-}_${cc}" switching "$mode" "$cc" $((switching_mib * MiB)) "$solution" "$base_dp" \
      "$procs" "$chan" "$queue" 1 "${plans_dir}/${s}/plan.json" -- --capacity-schedule-json "${plans_dir}/${s}/plan.json"
  done; done; done
fi
if has loss; then
  for l in 0.01 0.05 0.2 0.5; do for cc in "${ccs[@]}"; do
    run_case "loss${l}_gen_${cc}" loss tbp-generated "$cc" $((loss_mib * MiB)) "$solution" "$base_dp" \
      "$procs" "$chan" "$queue" 1 "" -- --data-loss-pct "$l" --control-loss-pct 0
  done; done
  for l in 0.01 0.05; do
    run_case "loss${l}_coupled_gen_bbr" loss tbp-generated bbr $((loss_mib * MiB)) "$solution" "$base_dp" \
      "$procs" "$chan" "$queue" 1 "" -- --data-loss-pct "$l" --control-loss-pct "$l"
  done
fi
if has k1; then
  if [[ -z "$k1_solution" || ! -f "$k1_solution" ]]; then
    skip k1 "--k1-solution-json not given or missing"
  else
    for mode in "${k1_modes[@]}"; do for cc in "${ccs[@]}"; do
      n="$k1_reps"; [[ "$cc" == "cubic" ]] && n="$k1_cubic_reps"
      for ((r = 1; r <= n; r++)); do
        run_case "k1_${k1_mib}_${mode#tbp-}_${cc}_r${r}" k1 "$mode" "$cc" $((k1_mib * MiB)) "$k1_solution" "$base_dp" \
          "$procs" "$chan" "$queue" 1 "" --
      done
    done; done
  fi
fi
if has baseline; then
  if [[ -z "$baseline_bin" ]]; then
    skip baseline "--baseline-bin not given"
  else
    bargs=("$solution" "$baseline_bin" "$b_procs" "$b_chan" "$b_queue" 1)
    if [[ -n "$plans_dir" ]]; then
      for d in m1d m2d m3d; do
        [[ -f "${plans_dir}/${d}/plan.json" ]] || continue
        run_case "base_mis_${d}" baseline fec default $((mismatch_mib * MiB)) "${bargs[@]}" "${plans_dir}/${d}/plan.json" -- \
          --edge-capacities-json "${plans_dir}/${d}/plan.json"
      done
      for s in s10d2 s100d2; do
        [[ -f "${plans_dir}/${s}/plan.json" ]] || continue
        run_case "base_sw_${s}" baseline fec default $((switching_mib * MiB)) "${bargs[@]}" "${plans_dir}/${s}/plan.json" -- \
          --capacity-schedule-json "${plans_dir}/${s}/plan.json"
      done
    fi
    for l in 0.01 0.05 0.2 0.5; do
      run_case "base_loss${l}" baseline fec default $((loss_mib * MiB)) "${bargs[@]}" "" -- \
        --data-loss-pct "$l" --control-loss-pct 0
    done
    run_case "base_nom${big_mib}" baseline fec default $((big_mib * MiB)) "${bargs[@]}" "" --
  fi
fi
if has big; then
  run_case "nom${big_mib}_gen_bbr_1bdp" big tbp-generated bbr $((big_mib * MiB)) "$solution" "$base_dp" "$procs" "$chan" "$queue" 1 "" --
  run_case "nom${big_mib}_gen_bbr_3bdp" big tbp-generated bbr $((big_mib * MiB)) "$solution" "$base_dp" "$procs" "$chan" "$queue" 3 "" --
  run_case "nom${big_mib}_gen_cubic_1bdp" big tbp-generated cubic $((big_mib * MiB)) "$solution" "$base_dp" "$procs" "$chan" "$queue" 1 "" --
  run_case "nom${big_mib}_fam_bbr_1bdp" big tbp-family bbr $((big_mib * MiB)) "$solution" "$base_dp" "$procs" "$chan" "$queue" 1 "" --
fi
if has k1big; then
  if [[ -z "$k1_solution" || ! -f "$k1_solution" ]]; then
    skip k1big "--k1-solution-json not given or missing"
  else
    for mode in "${k1_modes[@]}"; do
      run_case "k1_${k1_big_mib}_${mode#tbp-}_bbr" k1big "$mode" bbr $((k1_big_mib * MiB)) "$k1_solution" "$base_dp" \
        "$procs" "$chan" "$queue" 1 "" --
    done
  fi
fi
log "BATCH DONE"
