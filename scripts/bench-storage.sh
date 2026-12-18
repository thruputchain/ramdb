#!/usr/bin/env bash
# Runs storage_probe and the storage-sensitive RamDB benchmarks on one or more
# directories (one per mount) and writes a spread summary.
#
# Usage: scripts/bench-storage.sh [-r REPS] [-o OUT_DIR] DIR...
#
#   -r REPS     repetitions of each benchmark per DIR (default 3)
#   -o OUT_DIR  output directory (default ./bench-storage-<timestamp>)
#   BIN_DIR     env: use the binaries in this directory and skip the build
#
# Each DIR must be empty or not exist. Every run gets a fresh subdirectory of
# DIR that is removed after the run. If that subdirectory exists before a run,
# the run fails and the script leaves the path alone. Raw outputs go to OUT_DIR/<idx>-<name>/,
# one line per run to OUT_DIR/runs.tsv, parsed values to OUT_DIR/metrics.tsv
# and the tables to OUT_DIR/summary.md.
#
# The script records only: it does not wait for a quiet host and it does not
# stop when a run fails. It exits 1 at the end if any run failed.
#
# Linux only: co-tenant CPU comes from /proc. Needs bash 5, awk and coreutils.

set -euo pipefail
export LC_ALL=C # EPOCHREALTIME and awk printf must use '.' as the decimal point.

die() {
	printf 'bench-storage: %s\n' "$*" >&2
	exit 2
}

warn() {
	printf 'bench-storage: %s\n' "$*" >&2
}

usage() {
	sed -n '5,9s/^# \{0,1\}//p' "${BASH_SOURCE[0]}" >&2
	exit 2
}

[[ $(uname -s) == Linux ]] || die "Linux only (reads /proc); run storage_probe directly on other systems"
[[ -n ${EPOCHREALTIME:-} ]] || die "needs bash 5 or later (EPOCHREALTIME)"

REPS=3
OUT_DIR=./bench-storage-$(date +%Y%m%d-%H%M%S)
while getopts 'r:o:h' opt; do
	case $opt in
	r) REPS=$OPTARG ;;
	o) OUT_DIR=$OPTARG ;;
	*) usage ;;
	esac
done
shift $((OPTIND - 1))
(($# > 0)) || usage
[[ $REPS =~ ^[1-9][0-9]*$ ]] || die "-r REPS must be a positive integer, got '$REPS'"

BENCHES=(qualify churn tx-local tx-sharded-a0 tx-sharded-a64)
CLK_TCK=$(getconf CLK_TCK)

# -H lists the target of a symlinked DIR, not the link. A DIR that find cannot
# read is an error, not empty.
is_empty_dir() {
	local first
	first=$(find -H "$1" -mindepth 1 -maxdepth 1 -print -quit) || die "cannot list $1"
	[[ -z $first ]]
}

# --- Check the directories before building or writing anything. ---

DIRS=()   # absolute paths, in argument order
LABELS=() # <idx>-<basename>, the raw output subdirectory of each DIR
CREATED=() # 1 if this script created the DIR
declare -A SEEN=()
for arg in "$@"; do
	if [[ -e $arg || -L $arg ]]; then
		[[ -d $arg ]] || die "$arg exists and is not a directory"
		is_empty_dir "$arg" || die "$arg is not empty; give an empty or new directory"
		[[ -w $arg ]] || die "$arg is not writable"
		CREATED+=(0)
	else
		CREATED+=(1)
	fi
	abs=$(realpath -m -- "$arg")
	[[ -z ${SEEN[$abs]:-} ]] || die "$arg and ${SEEN[$abs]} are the same directory"
	SEEN[$abs]=$arg
	DIRS+=("$abs")
	name=$(basename -- "$abs")
	LABELS+=("${#DIRS[@]}-${name//[^A-Za-z0-9._-]/_}")
done

if [[ -e $OUT_DIR ]]; then
	if [[ ! -d $OUT_DIR ]] || ! is_empty_dir "$OUT_DIR"; then
		die "OUT_DIR $OUT_DIR exists and is not an empty directory"
	fi
fi

# --- Binaries. ---

if [[ -n ${BIN_DIR:-} ]]; then
	[[ -d $BIN_DIR ]] || die "BIN_DIR $BIN_DIR is not a directory"
	BIN_DIR=$(realpath -- "$BIN_DIR")
else
	root=$(realpath -- "$(dirname -- "${BASH_SOURCE[0]}")/..")
	warn "building release binaries in $root"
	cargo build --locked --release --manifest-path "$root/Cargo.toml" \
		-p ramdb-tools -p ramdb-shard -p ramdb-tx --bins ||
		die "cargo build failed"
	BIN_DIR=$(realpath -m -- "${CARGO_TARGET_DIR:-$root/target}/release")
fi
for bin in storage_probe qualify churn tx_bench; do
	[[ -x $BIN_DIR/$bin ]] || warn "$BIN_DIR/$bin is missing; its runs will fail"
done

# --- Create the outputs. ---

RUN_DIR= # subdirectory of the current run, removed on exit if a run is cut short
TMP=
cleanup() {
	[[ -z $RUN_DIR ]] || rm -rf -- "$RUN_DIR"
	[[ -z $TMP ]] || rm -rf -- "$TMP"
	local i
	for i in "${!DIRS[@]}"; do
		[[ ${CREATED[i]} == 0 ]] || rmdir -- "${DIRS[i]}" 2>/dev/null || true
	done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for i in "${!DIRS[@]}"; do
	if [[ ${CREATED[i]} == 1 ]]; then
		mkdir -p -- "${DIRS[i]}" || die "cannot create ${DIRS[i]}"
	fi
done
mkdir -p -- "$OUT_DIR"
OUT_DIR=$(realpath -- "$OUT_DIR")
for label in "${LABELS[@]}"; do
	mkdir -p -- "$OUT_DIR/$label"
done
RUNS=$OUT_DIR/runs.tsv
METRICS=$OUT_DIR/metrics.tsv
SUMMARY=$OUT_DIR/summary.md
printf 'dir\tbench\trep\texit\twall_s\tcotenant_cores\ttop_other\n' >"$RUNS"
printf 'dir\tbench\trep\tkey\tvalue\n' >"$METRICS"

TMP=$(mktemp -d)

# --- CPU accounting. ---

# Sets BUSY to the host busy jiffies (user + nice + system + steal). No fork, so
# it adds no CPU to the window. irq and softirq are left out: with
# CONFIG_IRQ_TIME_ACCOUNTING the kernel charges the interrupt work that the
# benchmark causes (loopback TCP in sharded tx_bench, I/O completions) to
# those counters and not to the benchmark process. For sharded tx_bench that
# is several cores.
host_busy_jiffies() {
	local _cpu user nice system _idle _iowait _irq _softirq steal _rest
	read -r _cpu user nice system _idle _iowait _irq _softirq steal _rest </proc/stat
	BUSY=$((user + nice + system + steal))
}

# Prints "pid:starttime<TAB>comm[pid]<TAB>utime+stime" for every process except
# this shell and its children (the benchmark and this scan). comm can hold
# spaces and ')', so the fields are counted from the last ')'.
scan_procs() {
	cat /proc/[0-9]*/stat 2>/dev/null | awk -v self="$$" '
		{
			p = 0; s = $0
			while ((k = index(s, ")")) > 0) { p += k; s = substr(s, k + 1) }
			pid = $1
			o = index($0, "(")
			comm = substr($0, o + 1, p - o - 1)
			gsub(/[ \t]/, "_", comm)
			split(substr($0, p + 2), f, " ")
			if (pid == self || f[2] == self) next
			printf "%s:%s\t%s[%s]\t%d\n", pid, f[20], comm, pid, f[12] + f[13]
		}' || true
}

# Prints "wall_s<TAB>cotenant_cores<TAB>top_other" for one run.
#
# Co-tenant cores = (host busy CPU - our CPU) / wall time. Host busy CPU is the
# /proc/stat delta. Our CPU is the children user+sys delta of the `times`
# builtin: the benchmark is the only child this shell waits for between the two
# `times` samples, and the kernel adds its CPU (all threads) when it is reaped.
# A /proc scan cannot see the CPU of a process that has exited. Tick rounding
# can make the difference slightly negative; it is clamped to 0. A run shorter
# than 1 s is too short for tick-based counters, so its co-tenant value is NA.
cpu_report() {
	local b0=$1 b1=$2 t0=$3 t1=$4
	awk -F'\t' -v b0="$b0" -v b1="$b1" -v t0="$t0" -v t1="$t1" -v tck="$CLK_TCK" '
		function secs(field,   a) { split(field, a, "m"); sub(/s$/, "", a[2]); return a[1] * 60 + a[2] }
		function child_cpu(line,   x) { split(line, x, " "); return secs(x[1]) + secs(x[2]) }
		FNR == 1 { f++ }
		f == 1 && FNR == 2 { c0 = child_cpu($0) }
		f == 2 && FNR == 2 { c1 = child_cpu($0) }
		f == 3 { before[$1] = $3 }
		f == 4 {
			d = $3 - (($1 in before) ? before[$1] : 0)
			if (d > top) { top = d; name = $2 }
		}
		END {
			wall = t1 - t0
			if (wall <= 0) wall = 1e-6
			cot = ((b1 - b0) / tck - (c1 - c0)) / wall
			cot = wall < 1 ? "NA" : sprintf("%.2f", cot < 0 ? 0 : cot)
			other = top > 0 ? sprintf("%s=%.2f", name, top / tck / wall) : "-"
			printf "%.2f\t%s\t%s\n", wall, cot, other
		}' "$TMP/times0" "$TMP/times1" "$TMP/procs0" "$TMP/procs1"
}

# --- Output parsers. Each prints "key<TAB>value" lines. ---

# Prints KEY<TAB>VALUE for each KEY=VALUE token in FILE whose KEY is listed.
kv_tokens() {
	local file=$1
	shift
	awk -v want="$*" '
		BEGIN { n = split(want, w, " "); for (i = 1; i <= n; i++) keep[w[i]] = 1 }
		{ for (i = 1; i <= NF; i++) { j = index($i, "="); if (j && (substr($i, 1, j - 1) in keep)) print substr($i, 1, j - 1) "\t" substr($i, j + 1) } }
	' "$file"
}

AWK_STATS='
function sort_(a, n,   i, j, t) {
	for (i = 2; i <= n; i++) { t = a[i]; for (j = i - 1; j >= 1 && a[j] > t; j--) a[j + 1] = a[j]; a[j + 1] = t }
}
function pct(a, n, p,   k) {
	sort_(a, n); k = p * n / 100; if (k > int(k)) k = int(k) + 1; if (k < 1) k = 1; return a[k]
}
function median(a, n) {
	sort_(a, n); return n % 2 ? a[(n + 1) / 2] : (a[n / 2] + a[n / 2 + 1]) / 2
}
'

# qualify stdout: phase,pass,block,live,put_ms,sync_ms,early_bytes,wal_bytes.
# Every epoch writes one block of keys; the first grow row's live count is the
# block size. Throughput = keys written / (put + sync time) over the phase.
parse_qualify() {
	awk -F, "$AWK_STATS"'
		NR == 1 || ($1 != "grow" && $1 != "replace") { next }
		$1 == "grow" && !block { block = $4 }
		{ n[$1]++; t[$1] += $5 + $6; if ($1 == "grow") g[n[$1]] = $6 + 0; else r[n[$1]] = $6 + 0 }
		END {
			if (n["grow"]) printf "grow_mops_s\t%.4f\ngrow_sync_p50_ms\t%.4f\n", block * n["grow"] / t["grow"] / 1000, pct(g, n["grow"], 50)
			if (n["replace"]) printf "replace_mops_s\t%.4f\nreplace_sync_p50_ms\t%.4f\n", block * n["replace"] / t["replace"] / 1000, pct(r, n["replace"], 50)
		}' "$1"
	kv_tokens "$2" total_s snapshot_ms
}

# churn stdout: round,put_ms,sync_ms,early_bytes,wal_bytes.
parse_churn() {
	awk -F, "$AWK_STATS"'
		NR > 1 && NF >= 3 { n++; p[n] = $2 + 0; s[n] = $3 + 0 }
		END {
			if (!n) exit
			printf "put_p50_ms\t%.4f\nput_p95_ms\t%.4f\n", pct(p, n, 50), pct(p, n, 95)
			printf "sync_p50_ms\t%.4f\nsync_p95_ms\t%.4f\n", pct(s, n, 50), pct(s, n, 95)
		}' "$1"
	kv_tokens "$2" total_s
}

# tx_bench rows: "NAME | N tx/s | ... | p50= Nus p99= Nus", padded with spaces.
parse_tx() {
	awk -F'|' '
		/tx\/s/ {
			name = $1; gsub(/ /, "", name)
			if (name != "rw-disjoint" && name != "rw-hot-64") next
			tps = $2; sub(/tx\/s.*/, "", tps); gsub(/ /, "", tps)
			print name "_tx_s\t" tps
			if (match($0, /p50= *[0-9]+us/)) {
				p50 = substr($0, RSTART, RLENGTH); sub(/p50= */, "", p50); sub(/us/, "", p50)
				print name "_p50_us\t" p50
			}
		}' "$1"
}

parse_probe() {
	awk -F= 'NF == 2 { print $1 "\t" $2 }' "$1"
}

# --- Running. ---

RUN_NO=0
TOTAL_RUNS=$((${#DIRS[@]} * (1 + REPS * ${#BENCHES[@]})))
FAILED=0

# run_bench IDX BENCH REP: runs one benchmark on DIRS[IDX] and records it.
run_bench() {
	local i=$1 bench=$2 rep=$3
	local dir=${DIRS[i]} raw=$OUT_DIR/${LABELS[i]}
	local sub cmd
	case $bench in
	probe)
		sub=$dir/probe
		cmd=("$BIN_DIR/storage_probe" "$sub")
		;;
	qualify)
		sub=$dir/q
		cmd=("$BIN_DIR/qualify" "$sub" 16384 64)
		;;
	churn)
		sub=$dir/c
		cmd=("$BIN_DIR/churn" "$sub" 16384 200)
		;;
	tx-local)
		sub=$dir/t
		cmd=("$BIN_DIR/tx_bench" --mode local --threads 32 --secs 5 --dir "$sub")
		;;
	tx-sharded-a0 | tx-sharded-a64)
		sub=$dir/t
		cmd=("$BIN_DIR/tx_bench" --mode sharded --shards 4 --async-epochs "${bench#tx-sharded-a}"
			--threads 32 --secs 5 --dir "$sub")
		;;
	esac
	local base=$raw/$bench
	[[ $bench == probe ]] || base=$raw/$bench.r$rep
	printf '%s\n' "${cmd[*]}" >"$base.cmd" || warn "cannot write $base.cmd"

	local rc=0 b0 b1 t0 t1 wall=NA cot=NA top=-
	if [[ -e $sub || -L $sub ]]; then
		# Not created by this script: never run into it or remove it.
		warn "$sub exists; $bench rep $rep not run"
		printf '%s exists before the run; not run\n' "$sub" >"$base.err" || true
		rc=125
	else
		RUN_DIR=$sub
		scan_procs >"$TMP/procs0" || true
		host_busy_jiffies
		b0=$BUSY
		times >"$TMP/times0" || true
		t0=$EPOCHREALTIME
		"${cmd[@]}" </dev/null >"$base.out" 2>"$base.err" || rc=$?
		t1=$EPOCHREALTIME
		times >"$TMP/times1" || true
		host_busy_jiffies
		b1=$BUSY
		scan_procs >"$TMP/procs1" || true
		rm -rf -- "$sub" || warn "cannot remove $sub"
		RUN_DIR=
		IFS=$'\t' read -r wall cot top < <(cpu_report "$b0" "$b1" "$t0" "$t1") ||
			wall=NA cot=NA top=-
	fi
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$dir" "$bench" "$rep" "$rc" "$wall" "$cot" "$top" >>"$RUNS" ||
		warn "cannot append to $RUNS"

	if ((rc == 0)); then
		local parser=parse_${bench%%-*}
		"$parser" "$base.out" "$base.err" | awk -v pre="$dir	$bench	$rep" '{ print pre "\t" $0 }' >>"$METRICS" ||
			warn "cannot parse $base.out"
	else
		FAILED=$((FAILED + 1))
	fi
	RUN_NO=$((RUN_NO + 1))
	printf '[%d/%d] %s %s rep %s: exit %d, %s s, co-tenant %s cores\n' \
		"$RUN_NO" "$TOTAL_RUNS" "$dir" "$bench" "$rep" "$rc" "$wall" "$cot" >&2
}

# --- Summary. ---

# bench_table BENCH TITLE "key|Header|printf-format"...
# One row per DIR. Cells use only reps that exited 0.
bench_table() {
	local bench=$1 title=$2
	shift 2
	local IFS=';'
	printf '\n## %s\n\n' "$title"
	awk -F'\t' -v bench="$bench" -v cols="$*" "$AWK_STATS"'
		FNR == 1 { f++; next }
		f == 1 { nd++; dir[nd] = $1; next }
		f == 2 {
			if ($2 != bench) next
			d = $1; nr[d]++
			if ($4 != 0) nf[d]++; else ok[d, $3] = 1
			if ($6 != "NA" && (!(d in cmax) || $6 + 0 > cmax[d])) { cmax[d] = $6 + 0; ctop[d] = $7 }
			next
		}
		f == 3 && $2 == bench && (($1, $3) in ok) { k = $1 SUBSEP $4; val[k, ++cnt[k]] = $5 + 0 }
		END {
			nc = split(cols, c, ";")
			head = "| DIR | Runs | Co-tenant cores (max) |"; rule = "| --- | --- | --- |"
			for (j = 1; j <= nc; j++) { split(c[j], x, "|"); head = head " " x[2] " |"; rule = rule " ---: |" }
			print head; print rule
			for (i = 1; i <= nd; i++) {
				d = dir[i]
				if (!nr[d]) status = "not run"
				else if (nf[d]) status = sprintf("FAIL (%d of %d)", nf[d], nr[d])
				else status = sprintf("ok (%d)", nr[d])
				cot = "-"
				if (d in cmax) {
					cot = sprintf("%.2f", cmax[d])
					if (cmax[d] > 2) cot = cot " ⚠ top " ctop[d]
				}
				row = "| `" d "` | " status " | " cot " |"
				for (j = 1; j <= nc; j++) {
					split(c[j], x, "|"); k = d SUBSEP x[1]; n = cnt[k]
					if (!n) { row = row " — |"; continue }
					for (m = 1; m <= n; m++) a[m] = val[k, m]
					med = median(a, n); lo = a[1]; hi = a[n]
					cell = n == 1 ? sprintf(x[3], med) : sprintf(x[3] " (" x[3] "–" x[3] ")", med, lo, hi)
					if (n > 1 && med != 0 && (hi - lo) / (med < 0 ? -med : med) > 0.2) cell = cell " ⚠"
					row = row " " cell " |"
				}
				print row
			}
		}' "$OUT_DIR/dirs.tsv" "$RUNS" "$METRICS"
}

probe_tables() {
	awk -F'\t' '
		FNR == 1 { f++; next }
		f == 1 { nd++; dir[nd] = $1; next }
		f == 2 && $2 == "probe" { rc[$1] = $4; cot[$1] = $6; top[$1] = $7; next }
		f == 3 && $2 == "probe" { v[$1, $4] = $5 }
		function g(d, k) { return ((d, k) in v) ? v[d, k] : "—" }
		END {
			print "| DIR | Run | Co-tenant cores | Flush p50 µs | Flush p99 µs | Bandwidth MB/s | Break-even bytes | Class: tx batch | Class: qualify epoch | Class: churn epoch |"
			print "| --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- | --- |"
			for (i = 1; i <= nd; i++) {
				d = dir[i]
				status = !(d in rc) ? "not run" : rc[d] == 0 ? "ok" : "FAIL (exit " rc[d] ")"
				c = (d in cot) ? cot[d] : "-"
				if (c != "NA" && c != "-" && c + 0 > 2) c = c " ⚠ top " top[d]
				printf "| `%s` | %s | %s | %s | %s | %s | %s | %s | %s | %s |\n", d, status, c,
					g(d, "flush_p50_us"), g(d, "flush_p99_us"), g(d, "bandwidth_mb_s"), g(d, "break_even_bytes"),
					g(d, "class_tx_batch"), g(d, "class_qualify_epoch"), g(d, "class_churn_epoch")
			}
			print ""
			print "Epoch sweep, sync ms per commit: measured / predicted (flush p50 + WAL bytes ÷ bandwidth)."
			print ""
			print "| DIR | 64 KiB | 1 MiB | 8 MiB | 32 MiB |"
			print "| --- | ---: | ---: | ---: | ---: |"
			ns = split("64k 1m 8m 32m", s, " ")
			for (i = 1; i <= nd; i++) {
				d = dir[i]; row = "| `" d "` |"
				for (j = 1; j <= ns; j++)
					row = row " " g(d, "sweep_" s[j] "_sync_ms") " / " g(d, "sweep_" s[j] "_pred_sync_ms") " |"
				print row
			}
		}' "$OUT_DIR/dirs.tsv" "$RUNS" "$METRICS"
}

write_dirs_tsv() {
	local i src fstype target
	printf 'dir\tlabel\tsource\tfstype\tmount\n' >"$OUT_DIR/dirs.tsv"
	for i in "${!DIRS[@]}"; do
		read -r src fstype target < <(df --output=source,fstype,target -- "${DIRS[i]}" | tail -n 1) ||
			src='?' fstype='?' target='?'
		printf '%s\t%s\t%s\t%s\t%s\n' "${DIRS[i]}" "${LABELS[i]}" "$src" "$fstype" "$target" >>"$OUT_DIR/dirs.tsv"
	done
}

# shellcheck disable=SC2016 # backticks are Markdown code spans
write_summary() {
	{
		printf '# RamDB storage benchmarks\n\n'
		printf -- '- Started: %s on `%s` (Linux %s, %s CPUs)\n' "$STARTED" "$(uname -n)" "$(uname -r)" "$(nproc)"
		printf -- '- Reps: %s per benchmark and DIR, interleaved across DIRs\n' "$REPS"
		printf -- '- Binaries: `%s`\n' "$BIN_DIR"
		printf -- '- Cells: median of the reps that exited 0, then (min–max) when there is more than one. ⚠ marks a spread above 20%% of the median.\n'
		printf -- '- Co-tenant cores: average CPU of other processes during the run (worst rep). ⚠ marks more than 2 cores; do not quote those runs.\n'
		printf -- '- Raw outputs: `<idx>-<name>/`, `runs.tsv`, `metrics.tsv`.\n'
		printf '\n## Directories\n\n| # | DIR | Device | FS | Mount |\n| --- | --- | --- | --- | --- |\n'
		awk -F'\t' 'NR > 1 { printf "| %d | `%s` | %s | %s | %s |\n", NR - 1, $1, $3, $4, $5 }' "$OUT_DIR/dirs.tsv"
		printf '\n## storage_probe\n\n'
		probe_tables
		bench_table qualify 'qualify (64 workers, WA=16384)' \
			'grow_mops_s|Grow M ops/s|%.2f' 'replace_mops_s|Replace M ops/s|%.2f' \
			'grow_sync_p50_ms|Grow sync p50 ms|%.2f' 'replace_sync_p50_ms|Replace sync p50 ms|%.2f' \
			'total_s|Total s|%.2f' 'snapshot_ms|Snapshot ms|%.0f'
		bench_table churn 'churn (200 rounds, WA=16384)' \
			'put_p50_ms|Put p50 ms|%.2f' 'put_p95_ms|Put p95 ms|%.2f' \
			'sync_p50_ms|Sync p50 ms|%.2f' 'sync_p95_ms|Sync p95 ms|%.2f' 'total_s|Total s|%.2f'
		local bench title
		for bench in tx-local tx-sharded-a0 tx-sharded-a64; do
			case $bench in
			tx-local) title='tx_bench local (32 threads, 5 s)' ;;
			tx-sharded-a0) title='tx_bench sharded, 4 shards, async_epochs=0 (32 threads, 5 s)' ;;
			tx-sharded-a64) title='tx_bench sharded, 4 shards, async_epochs=64 (32 threads, 5 s)' ;;
			esac
			bench_table "$bench" "$title" \
				'rw-disjoint_tx_s|rw-disjoint tx/s|%.0f' 'rw-disjoint_p50_us|rw-disjoint p50 µs|%.0f' \
				'rw-hot-64_tx_s|rw-hot-64 tx/s|%.0f' 'rw-hot-64_p50_us|rw-hot-64 p50 µs|%.0f'
		done
	} >"$SUMMARY.tmp" || return
	mv -- "$SUMMARY.tmp" "$SUMMARY"
}

# --- Main. ---

STARTED=$(date '+%Y-%m-%d %H:%M:%S %Z')
write_dirs_tsv
warn "output: $OUT_DIR"

for i in "${!DIRS[@]}"; do
	run_bench "$i" probe 1
done
write_summary || warn "cannot write $SUMMARY"

for ((rep = 1; rep <= REPS; rep++)); do
	for i in "${!DIRS[@]}"; do
		for bench in "${BENCHES[@]}"; do
			run_bench "$i" "$bench" "$rep"
		done
	done
	write_summary || warn "cannot write $SUMMARY"
done

warn "summary: $SUMMARY"
if ((FAILED > 0)); then
	warn "$FAILED of $TOTAL_RUNS runs failed; see runs.tsv"
	exit 1
fi
