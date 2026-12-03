#!/usr/bin/env bash
# Regenerates the results in experiments/results.
#
#   experiments/run.sh            everything
#   experiments/run.sh sim        simulator experiments only
#   experiments/run.sh safety     correctness campaign and seeded bugs
#   experiments/run.sh real       real-cluster experiments (see real.sh)
#
# Simulator results are deterministic: the same seeds give byte-identical
# CSV files on any machine. Real-cluster results depend on the machine.
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=experiments/results
WORKERS=${WORKERS:-$(nproc)}
mkdir -p "$OUT"
go build -o bin/ ./cmd/...

sim=bin/keel-sim
pause_rates=500,1000,1500,2000,2500,3000,3500,4000,4500,5000
# Finer around the 500 ms election timeout, where the outcome changes.
pause_durations=0.1s,0.2s,0.3s,0.4s,0.5s,0.6s,0.8s,1s,2s,4s,8s
durations=0.25s,0.5s,1s,2s,4s,8s

run_sim() {
	echo "== steady state against offered load"
	$sim map -workers "$WORKERS" -systems baseline,baseline/rr,K1,keel -trigger none \
		-rates 1000,2000,3000,4000,4500,5000,5500,6000,6500,7000,8000,10000 \
		-seeds 3 -warmup 5s -observe 10s -out "$OUT/steady.csv"

	echo "== timelines"
	# A 2 s leader pause at 80% of capacity, a 0.5 s pause at 40%, and two
	# seconds of doubled load at 75%.
	for s in baseline keel; do
		$sim run -system "$s" -rate 4000 -duration 30s -trigger pause:5s:2s -out "$OUT/timeline-pause-$s.csv"
		$sim run -system "$s" -rate 2000 -duration 30s -trigger pause:5s:0.5s -out "$OUT/timeline-shortpause-$s.csv"
		$sim run -system "$s" -rate 3750 -duration 30s -trigger spike:5s:2s:2 -out "$OUT/timeline-spike-$s.csv"
	done

	echo "== metastability maps"
	$sim map -workers "$WORKERS" -systems baseline,keel -trigger pause \
		-rates $pause_rates -durations $pause_durations -seeds 5 -out "$OUT/map-pause.csv"
	$sim map -workers "$WORKERS" -systems baseline,keel -trigger slowdisk -factor 20 \
		-rates $pause_rates -durations $durations -seeds 3 -out "$OUT/map-slowdisk.csv"
	$sim map -workers "$WORKERS" -systems baseline,keel -trigger spike -factor 2 \
		-rates 1000,1500,2000,2500,3000,3500,4000,4500 -durations $durations -seeds 3 -out "$OUT/map-spike.csv"

	echo "== ablation"
	systems=baseline,K1,K2,K3,K4,K4+K5,keel-K1,keel-K2,keel-K3,keel-K4,keel-K5,keel
	$sim map -workers "$WORKERS" -systems "$systems" -trigger pause -rates 2000,4000 -durations 0.5s,2s \
		-seeds 5 -out "$OUT/ablation.csv"
	$sim map -workers "$WORKERS" -systems "$systems" -trigger none -rates 6000 \
		-seeds 3 -warmup 5s -observe 10s -out "$OUT/ablation-overload.csv"

	echo "== client retry policies"
	$sim map -workers "$WORKERS" -trigger pause -rates 1000,1500,2000,2500,3000,3500,4000,4500 \
		-durations 0.5s,2s -seeds 3 \
		-systems baseline/aggressive,baseline/backoff,keel/aggressive,keel/backoff,keel \
		-out "$OUT/policies.csv"

	echo "== sensitivity to the admission targets"
	systems=keel/target=10ms,keel,keel/target=40ms,keel/target=80ms
	$sim map -workers "$WORKERS" -systems "$systems" -trigger none -rates 4000,5000,6000,8000 \
		-seeds 3 -warmup 5s -observe 10s -out "$OUT/targets-steady.csv"
	$sim map -workers "$WORKERS" -systems "$systems" -trigger pause -rates 2000,4000,4500 \
		-durations 0.5s,2s -seeds 5 -out "$OUT/targets-pause.csv"
}

run_safety() {
	echo "== correctness campaign"
	$sim check -workers "$WORKERS" -systems baseline,keel -seeds 1000 | tail -n 1 | tee "$OUT/campaign.txt"
	echo "== seeded bugs"
	KEEL_ORACLE_CSV="$PWD/$OUT/oracles.csv" go test -tags simbugs ./sim -run TestOracles -v -timeout 60m |
		grep -E 'campaign:|caught by|did not complete' || true
}

case "${1:-all}" in
sim) run_sim ;;
safety) run_safety ;;
real) experiments/real.sh ;;
all)
	run_sim
	run_safety
	experiments/real.sh
	;;
*)
	echo "usage: $0 [sim|safety|real|all]" >&2
	exit 2
	;;
esac
