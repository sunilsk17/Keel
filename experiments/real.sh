#!/usr/bin/env bash
# Real-cluster experiments: three keeld processes on this machine's loopback
# interface, driven by keel-load. Every run starts a fresh cluster with
# empty data directories and fsync enabled.
#
#   experiments/real.sh             capacity sweep, then leader-pause runs
#   experiments/real.sh capacity
#   experiments/real.sh pause
#   experiments/real.sh shortpause
#   experiments/real.sh targets      Keel's capacity with other admission targets
#
# Environment:
#   EXEC_COST   synthetic CPU time per applied command (default 100us, the
#               simulator's apply cost)
#   RATE        offered load for the 2 s pause runs (default 4000/s)
#   SHORT_RATE  offered load for the 0.4 s pause runs (default 2400/s)
#   REPS        pause runs per system (default 3)
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=experiments/results/real
EXEC_COST=${EXEC_COST:-100us}
RATE=${RATE:-4000}
SHORT_RATE=${SHORT_RATE:-2400}
REPS=${REPS:-3}
mkdir -p "$OUT"
go build -o bin/ ./cmd/...

PEERS=1=127.0.0.1:17001,2=127.0.0.1:17002,3=127.0.0.1:17003
export KEEL_SERVERS=1=127.0.0.1:18001,2=127.0.0.1:18002,3=127.0.0.1:18003
export KEEL_HTTP=1=127.0.0.1:19001,2=127.0.0.1:19002,3=127.0.0.1:19003
DATA=$(mktemp -d)
pids=()

stop_cluster() {
	for p in "${pids[@]}"; do
		# A paused node must be resumed before it can handle SIGTERM.
		kill -CONT "$p" 2>/dev/null || true
		kill "$p" 2>/dev/null || true
	done
	for p in "${pids[@]}"; do
		wait "$p" 2>/dev/null || true
	done
	pids=()
	rm -rf "${DATA:?}"/*
}
trap 'stop_cluster; rm -rf "$DATA"' EXIT

start_cluster() {
	local system=$1
	for i in 1 2 3; do
		bin/keeld -id "$i" -peers "$PEERS" -client-addr "127.0.0.1:1800$i" -http-addr "127.0.0.1:1900$i" \
			-dir "$DATA/node$i" -system "$system" -exec-cost "$EXEC_COST" 2>"$DATA/node$i.log" &
		pids+=($!)
	done
	for _ in $(seq 100); do
		if bin/keelctl status 2>/dev/null | awk '$2 == "leader" { found = 1 } END { exit !found }'; then
			return
		fi
		sleep 0.1
	done
	echo "real.sh: no leader elected" >&2
	cat "$DATA"/node*.log >&2
	exit 1
}

# Clients of Keel honor its retry hints (K5); clients of the baseline back
# off exponentially.
policy() {
	case $1 in
	keel*) echo pushback ;;
	*) echo backoff ;;
	esac
}

capacity() {
	echo "== capacity (EXEC_COST=$EXEC_COST)"
	for s in baseline keel; do
		for rate in 1000 2000 3000 4000 5000 6000 7000 8000; do
			start_cluster "$s"
			printf '%-8s %5d/s: ' "$s" "$rate"
			bin/keel-load -policy "$(policy "$s")" -rate "$rate" -duration 15s \
				-out "$OUT/steady-$s-$rate.csv" 2>&1 | tail -n 1
			stop_cluster
		done
	done
}

pause() {
	echo "== 2 s leader pause at $RATE/s"
	for s in baseline keel; do
		for r in $(seq "$REPS"); do
			start_cluster "$s"
			printf '%-8s run %d: ' "$s" "$r"
			bin/keel-load -policy "$(policy "$s")" -rate "$RATE" -duration 40s -seed "$r" \
				-trigger pause:10s:2s -out "$OUT/pause-$s-$r.csv" 2>&1 | tail -n 1
			stop_cluster
		done
	done
}

# A pause shorter than the 500 ms minimum election timeout: no failover.
shortpause() {
	echo "== 0.4 s leader pause at $SHORT_RATE/s"
	for s in baseline keel; do
		for r in $(seq "$REPS"); do
			start_cluster "$s"
			printf '%-8s run %d: ' "$s" "$r"
			bin/keel-load -policy "$(policy "$s")" -rate "$SHORT_RATE" -duration 40s -seed "$r" \
				-trigger pause:10s:0.4s -out "$OUT/shortpause-$s-$r.csv" 2>&1 | tail -n 1
			stop_cluster
		done
	done
}

# Keel's admission targets default to 20 ms. Real commit latency near
# capacity can exceed that, so the capacity sweep is repeated with looser
# targets.
targets() {
	echo "== capacity with other admission targets"
	for target in 40ms 80ms; do
		s=keel/target=$target
		for rate in 5000 6000 7000 8000; do
			start_cluster "$s"
			printf '%-18s %5d/s: ' "$s" "$rate"
			bin/keel-load -policy pushback -rate "$rate" -duration 15s \
				-out "$OUT/steady-keel-$target-$rate.csv" 2>&1 | tail -n 1
			stop_cluster
		done
	done
}

case "${1:-all}" in
capacity) capacity ;;
pause) pause ;;
shortpause) shortpause ;;
targets) targets ;;
all)
	capacity
	pause
	shortpause
	targets
	;;
*)
	echo "usage: $0 [capacity|pause|shortpause|targets|all]" >&2
	exit 2
	;;
esac
