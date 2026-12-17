#!/usr/bin/env bash
# Runs the load-timing experiment's measurements once the workflow has built
# everything (see .github/workflows/load-timing.yml). "base" is main's build
# of de, "head" #61's, and "fix" #61's with the fix to hdt, if it was built.
#
# Writes one JSON object per probe run to $OUT/results.jsonl, the benchmark's
# output to $OUT/bench-*.txt, and what strace and perf report to $OUT.
set -uo pipefail
: "${BIN:?}" "${OUT:?}" "${WORK:?}" "${BASE_DIR:?}" "${HEAD_DIR:?}" "${HDT_REVS:?}"
ROUNDS=${ROUNDS:-3}
N=${N:-4000}
WARMUP=${WARMUP:-400}
mkdir -p "$OUT" "$WORK"
results=$OUT/results.jsonl
declare -A DIR=([base]=$BASE_DIR [head]=$HEAD_DIR)
declare -A OTHER=([base]=head [head]=base)
sides=(base head)
if [ -n "${FIX_DIR:-}" ] && [ -x "$BIN/fix-probe" ]; then
  sides+=(fix)
  DIR[fix]=$FIX_DIR
fi
hdt_labels=()
for rev in $HDT_REVS; do
  hdt_labels+=("${rev:0:7}")
done
if [ -x "$BIN/hdt-probe-fix" ]; then
  hdt_labels+=(fix)
fi

say() { printf '%s\n' "$*" >&2; }

# Runs a probe and keeps its line of JSON.
record() {
  local line
  if line=$("$@" 2>>"$OUT/errors.txt"); then
    printf '%s\n' "$line" >>"$results"
    say "$line"
  else
    say "FAILED: $*"
  fi
}

# 1. The benchmark group itself, as CI runs it. Its first run on each side
# builds that side's dataset.hdt and cache file, as in CI.
for round in $(seq "$ROUNDS"); do
  for side in "${sides[@]}"; do
    say "== sparql_http_overhead, $side, round $round"
    "$BIN/$side-bench" --bench sparql_http_overhead --noplot >"$OUT/bench-$side-$round.txt" 2>&1 \
      || say "FAILED: the benchmark on $side"
    grep -E 'time:' "$OUT/bench-$side-$round.txt" >&2
  done
done

# 2. Copies of the HDT files, each in a directory of its own so that each
# program keeps its own cache file, and that cache file built in a process of
# its own: building one starts rayon's pool, and the runs measured shouldn't
# have it unless they start it themselves.
for side in base head; do
  copy=$WORK/$side-on-${OTHER[$side]}
  mkdir -p "$copy"
  cp "${DIR[${OTHER[$side]}]}/dataset.hdt" "$copy/"
  "$BIN/$side-probe" --hdt "$copy/dataset.hdt" --mode direct --iterations 1 --warmup 0 >/dev/null \
    || say "FAILED: building $side's cache for $copy"
done
for short in "${hdt_labels[@]}"; do
  mkdir -p "$WORK/hdt-$short"
  cp "${DIR[head]}/dataset.hdt" "$WORK/hdt-$short/"
  "$BIN/hdt-probe-$short" --hdt "$WORK/hdt-$short/dataset.hdt" --iterations 1 --warmup 0 >/dev/null \
    || say "FAILED: building hdt $short's cache"
done

# 3. de's loads, phase by phase, alternating the two sides.
for round in $(seq "$ROUNDS"); do
  say "== de probes, round $round"
  for mode in "snapshot" "snapshot --server" "direct"; do
    for side in "${sides[@]}"; do
      # $mode is split on purpose.
      record "$BIN/$side-probe" --hdt "${DIR[$side]}/dataset.hdt" --mode $mode \
        --iterations "$N" --warmup "$WARMUP" --label "$side" --round "$round"
    done
  done
  # Each program on the other side's HDT file.
  for side in base head; do
    record "$BIN/$side-probe" --hdt "$WORK/$side-on-${OTHER[$side]}/dataset.hdt" --mode snapshot \
      --iterations "$N" --warmup "$WARMUP" --label "$side-on-${OTHER[$side]}" --round "$round"
  done
done

# 4. hdt's loads alone, one program per hdt commit, all on copies of #61's
# HDT file.
for round in $(seq "$ROUNDS"); do
  say "== hdt probes, round $round"
  for pool in "" "--pool"; do
    for short in "${hdt_labels[@]}"; do
      # $pool is split on purpose: empty or one argument.
      record "$BIN/hdt-probe-$short" --hdt "$WORK/hdt-$short/dataset.hdt" $pool \
        --iterations "$N" --warmup "$WARMUP" --label "$short" --round "$round"
    done
  done
done

# 5. System calls per load: the difference between two runs of different
# lengths, so that what a run does once cancels out. -w times each call
# from entry to exit.
if command -v strace >/dev/null; then
  for side in "${sides[@]}"; do
    for n in 500 1500; do
      strace -f -c -w -o "$OUT/strace-$side-$n.txt" "$BIN/$side-probe" --hdt "${DIR[$side]}/dataset.hdt" \
        --mode snapshot --iterations "$n" --warmup 0 --label "$side" >/dev/null \
        || say "FAILED: strace on $side"
    done
  done
else
  say "strace isn't installed"
fi

# 6. Where the time goes, by perf: counters, then samples of user and kernel
# code.
if perf stat -e task-clock -o /dev/null true 2>/dev/null; then
  for side in "${sides[@]}"; do
    probe=("$BIN/$side-probe" --hdt "${DIR[$side]}/dataset.hdt" --mode snapshot --warmup "$WARMUP" --label "$side")
    perf stat -e task-clock,context-switches,cpu-migrations,page-faults,minor-faults,major-faults \
      -o "$OUT/perf-stat-$side.txt" -- "${probe[@]}" --iterations "$N" >/dev/null \
      || say "FAILED: perf stat on $side"
    perf stat -e cycles,instructions,cache-misses,dTLB-load-misses,iTLB-load-misses \
      -o "$OUT/perf-stat-hw-$side.txt" -- "${probe[@]}" --iterations "$N" >/dev/null \
      || say "perf stat can't count hardware events on $side"
    perf record -q -e cpu-clock -F 20000 -g -o "$WORK/perf-$side.data" -- "${probe[@]}" --iterations 8000 >/dev/null \
      || say "FAILED: perf record on $side"
    perf report -i "$WORK/perf-$side.data" --stdio --no-children -g none --sort dso,sym --percent-limit 0.3 \
      >"$OUT/perf-report-$side.txt" 2>/dev/null
    perf report -i "$WORK/perf-$side.data" --stdio --no-children --call-graph=graph,0.5,callee --sort sym --percent-limit 2 \
      >"$OUT/perf-callers-$side.txt" 2>/dev/null
    perf report -i "$WORK/perf-$side.data" --stdio --no-children -g none --sort tid \
      >"$OUT/perf-threads-$side.txt" 2>/dev/null
  done
else
  say "perf can't run here"
fi
