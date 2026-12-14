#!/usr/bin/env bash

# Copyright The Kubernetes Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -o errexit
set -o nounset
set -o pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${REPO_ROOT}"

MODE="all"
REPEATS="${PERF_REPEATS:-3}"
NODES="${PERF_NODES:-2048}"
FILTER=""
OUT_DIR="${PERF_OUT_DIR:-${REPO_ROOT}/artifacts/was-2k-perf-$(date +%Y%m%d_%H%M%S)}"
E2E_CONFIG="${PERF_E2E_CONFIG:-${REPO_ROOT}/test/performance/scheduler/configs/tas-2k-preemption-cohort/generator.yaml}"
TIMEOUT="${PERF_TIMEOUT:-60m}"

usage() {
  cat <<EOF
Usage: $0 [OPTIONS]

Runs 2,048-node DeepWAS + Committed Victims performance benchmarks and builds
a Markdown report document in OUT_DIR/REPORT.md.

Modes (pick one, default: --all):
  --quick          Fast 24-node sanity check of all 24 sweep scenarios (1 repeat)
  --sweep          Run the 2,048-node curated parameter sweep + per-scenario pprof
  --bench          Run testing.B microbenchmarks (BenchmarkWAS2kBottlenecks + BenchmarkSchedulerTAS)
  --e2e            Run 2,048-node minimalkueue + performance-scheduler-runner (Classic vs DeepWAS)
  --report-only    Recompile REPORT.md from existing artifacts in OUT_DIR without re-running
  --all            Run --sweep, --bench, and --e2e and compile everything into REPORT.md

Options:
  -r, --repeats N       Repeats per sweep cell (default: ${REPEATS})
  -n, --nodes N         Node count override for sweep/bench (default: ${NODES})
  -f, --filter REGEX    Subtest regex filter for TestWAS2kBottlenecks/<REGEX>
  -o, --out-dir DIR     Output directory (default: artifacts/was-2k-perf-<timestamp>)
  -t, --timeout DUR     Go test timeout (default: ${TIMEOUT})
  -h, --help            Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --quick)   MODE="quick"; NODES=24; REPEATS=1; TIMEOUT="10m"; shift ;;
    --sweep)       MODE="sweep"; shift ;;
    --bench)       MODE="bench"; shift ;;
    --e2e)         MODE="e2e"; shift ;;
    --report-only) MODE="report"; shift ;;
    --all)         MODE="all"; shift ;;
    -r|--repeats) REPEATS="$2"; shift 2 ;;
    -n|--nodes)   NODES="$2"; shift 2 ;;
    -f|--filter)  FILTER="$2"; shift 2 ;;
    -o|--out-dir) OUT_DIR="$2"; shift 2 ;;
    -t|--timeout) TIMEOUT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 1 ;;
  esac
done

mkdir -p "${OUT_DIR}/pprof"
# Resolve to absolute path because `go test ./pkg/scheduler` runs with cwd=pkg/scheduler.
OUT_DIR="$(cd "${OUT_DIR}" && pwd)"
REPORT="${OUT_DIR}/REPORT.md"
SWEEP_MD="${OUT_DIR}/sweep_table.md"
SWEEP_CSV="${OUT_DIR}/sweep_results.csv"
BENCH_TXT="${OUT_DIR}/bench_results.txt"

run_sweep() {
  local run_regex="TestWAS2kBottlenecks"
  if [[ -n "${FILTER}" ]]; then
    run_regex="TestWAS2kBottlenecks/${FILTER}"
  fi
  echo "==> Running parameter sweep (${NODES} nodes, ${REPEATS} repeats): ${run_regex}"
  PERF_NODES="${NODES}" \
  PERF_REPEATS="${REPEATS}" \
  PERF_OUT_MD="${SWEEP_MD}" \
  PERF_OUT_CSV="${SWEEP_CSV}" \
  PERF_PPROF_DIR="${OUT_DIR}/pprof" \
  go test -v -count=1 -timeout "${TIMEOUT}" -run "${run_regex}" ./pkg/scheduler | tee "${OUT_DIR}/sweep.log"
}

run_bench() {
  echo "==> Running testing.B benchmarks (${NODES} nodes)"
  PERF_NODES="${NODES}" \
  go test -run=^$ -bench="BenchmarkWAS2kBottlenecks" -benchmem -count="${REPEATS}" -timeout "${TIMEOUT}" \
    -cpuprofile="${OUT_DIR}/pprof/bench_was2k.cpu.prof" \
    -memprofile="${OUT_DIR}/pprof/bench_was2k.mem.prof" \
    ./pkg/scheduler | tee "${BENCH_TXT}"

  if [[ "${NODES}" -ge 2048 ]]; then
    echo "==> Running BenchmarkSchedulerTAS (nodes=2048)"
    go test -run=^$ -bench="BenchmarkSchedulerTAS/nodes=2048" -benchmem -count="${REPEATS}" -timeout "${TIMEOUT}" \
      -cpuprofile="${OUT_DIR}/pprof/bench_schedtas_2k.cpu.prof" \
      -memprofile="${OUT_DIR}/pprof/bench_schedtas_2k.mem.prof" \
      ./pkg/scheduler | tee -a "${BENCH_TXT}"
  fi
}

run_e2e() {
  echo "==> Building minimalkueue and performance-scheduler-runner"
  go build -o "${REPO_ROOT}/bin/minimalkueue" ./test/performance/scheduler/minimalkueue
  go build -o "${REPO_ROOT}/bin/performance-scheduler-runner" ./test/performance/scheduler/runner

  if [[ -z "${KUBEBUILDER_ASSETS:-}" ]]; then
    export KUBEBUILDER_ASSETS="$("${REPO_ROOT}/bin/setup-envtest" use -p path)"
  fi
  echo "==> Using KUBEBUILDER_ASSETS=${KUBEBUILDER_ASSETS}"

  for m in classic deepwas; do
    local extra=""
    [[ "${m}" == "deepwas" ]] && extra="--enableDeepWAS=true"
    local e2e_out="${OUT_DIR}/e2e-${m}"
    mkdir -p "${e2e_out}"
    echo "==> Running 2k-node E2E (${m}) with ${E2E_CONFIG}"
    "${REPO_ROOT}/bin/performance-scheduler-runner" \
      --crds="${REPO_ROOT}/config/components/crd/bases" \
      --minimalKueue="${REPO_ROOT}/bin/minimalkueue" \
      --generatorConfig="${E2E_CONFIG}" \
      --o="${e2e_out}" \
      --qps=500 --burst=1000 --timeout=20m \
      --enableTAS=true ${extra} \
      --withCPUProfile=true \
      --cpuProfileStartDelay="${PERF_CPU_PROFILE_START_DELAY:-105s}" --cpuProfileDuration=30s --cpuProfileCount=1 \
      --withMemProfile=true \
      --withLogs=true --logToFile=true --withLogsLevel=3 \
      --metricsScrapeInterval=1s
  done
}

build_report() {
  echo "==> Compiling Markdown report: ${REPORT}"
  {
    echo "# 2,048-Node DeepWAS + Committed Victims Performance Report"
    echo ""
    echo "- **Date:** $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "- **Branch:** \`$(git rev-parse --abbrev-ref HEAD)\` (\`$(git rev-parse --short HEAD)\`)"
    echo "- **Machine:** \`$(uname -srm)\`, CPUs: \`$(nproc)\`"
    echo "- **Go:** \`$(go version)\`"
    echo "- **Baseline Fixed Parameters:** \`nodes=${NODES}\` (default \`32 racks x 64 nodes\`, \`64 CPU/node\`, \`numResources=4\`), \`candidates=2048\` (1 per node), \`podsPerWl=2\`, \`requestedPods=64\` (\`48 CPU/pod\`), \`tasMode=required (rack)\`, \`quota=exact\`, \`repeats=${REPEATS}\` (median)"
    echo ""
    echo "## Patch Stack"
    echo '```'
    git log --oneline -n 12
    echo '```'
    echo ""

    if [[ -f "${SWEEP_MD}" ]]; then
      echo "## 1. Curated Parameter Sweep (Classic vs DeepWAS)"
      echo ""
      cat "${SWEEP_MD}"
      echo ""
    fi

    if [[ -f "${BENCH_TXT}" ]]; then
      echo "## 2. Go \`testing.B\` Microbenchmarks"
      echo ""
      echo '```'
      awk '
        /^(goos:|goarch:|pkg:|cpu:|PASS|FAIL|ok[[:space:]])/ { print; next }
        /^Benchmark/ {
          name = $1
          if ($0 ~ /ns\/op/) {
            print
            pending = ""
          } else {
            pending = name
          }
          next
        }
        /ns\/op/ {
          sub(/^[[:space:]]+/, "")
          if (pending != "") {
            printf "%-82s\t%s\n", pending, $0
          } else {
            print
          }
        }
      ' "${BENCH_TXT}"
      echo '```'
      echo ""
    fi

    if [[ -d "${OUT_DIR}/e2e-classic" && -d "${OUT_DIR}/e2e-deepwas" ]]; then
      echo "## 3. 2,048-Node End-to-End (\`minimalkueue\` + \`performance-scheduler-runner\`)"
      echo ""
      echo "Config: \`${E2E_CONFIG}\`"
      echo ""
      for m in classic deepwas; do
        echo "### E2E ${m}"
        echo ""
        echo "**minimalkueue.stats.yaml:**"
        echo '```yaml'
        cat "${OUT_DIR}/e2e-${m}/minimalkueue.stats.yaml" 2>/dev/null || echo "(missing)"
        echo '```'
        echo ""
        echo "**summary.yaml:**"
        echo '```yaml'
        cat "${OUT_DIR}/e2e-${m}/summary.yaml" 2>/dev/null || echo "(missing)"
        echo '```'
        echo ""
      done
    fi

    echo "## 4. Top CPU & Memory Profiles (DeepWAS)"
    echo ""
    if [[ -f "${SWEEP_CSV}" ]]; then
      # Auto-pick top 3 slowest DeepWAS scenarios from CSV and include both flat and cum CPU pprof.
      echo "### Top 3 Slowest Sweep Scenarios (DeepWAS CPU Profiles)"
      echo ""
      local top3
      top3="$(tail -n +2 "${SWEEP_CSV}" | sort -t, -k22 -rn | awk -F, 'NR<=3 { print $2 }')"
      for sc in ${top3}; do
        local prof="${OUT_DIR}/pprof/${sc}.cpu.prof"
        if [[ -f "${prof}" ]]; then
          echo "#### \`${sc}\` (flat CPU)"
          echo '```'
          go tool pprof -top -nodecount=15 "${prof}" 2>/dev/null || true
          echo '```'
          echo ""
          echo "#### \`${sc}\` (cumulative CPU)"
          echo '```'
          go tool pprof -top -cum -nodecount=15 "${prof}" 2>/dev/null || true
          echo '```'
          echo ""
        fi
      done
    fi

    if [[ -f "${OUT_DIR}/e2e-deepwas/minimalkueue.cpu.001.prof" ]]; then
      echo "### E2E DeepWAS Windowed CPU Profile"
      echo '```'
      go tool pprof -top -cum -nodecount=25 "${OUT_DIR}/e2e-deepwas/minimalkueue.cpu.001.prof" 2>/dev/null || true
      echo '```'
      echo ""
    fi

    if [[ -f "${OUT_DIR}/e2e-deepwas/minimalkueue.mem.prof" ]]; then
      echo "### E2E DeepWAS Heap Profile (\`-alloc_space\`)"
      echo '```'
      go tool pprof -top -alloc_space -nodecount=25 "${OUT_DIR}/e2e-deepwas/minimalkueue.mem.prof" 2>/dev/null || true
      echo '```'
      echo ""
    fi
  } > "${REPORT}"

  echo ""
  echo "=========================================================="
  echo " Done! Report written to: ${REPORT}"
  echo "=========================================================="
}

case "${MODE}" in
  quick)  run_sweep; build_report ;;
  sweep)  run_sweep; build_report ;;
  bench)  run_bench; build_report ;;
  e2e)    run_e2e; build_report ;;
  report) build_report ;;
  all)    run_sweep; run_bench; run_e2e; build_report ;;
esac
