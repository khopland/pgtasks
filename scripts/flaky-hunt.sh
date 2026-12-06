#!/usr/bin/env bash
# Runs a module's tests over and over, the way a busy CI runner runs them, to find flaky tests
# before CI does: each run turns on the engine's test jitter (random pauses where its threads race,
# see Jitter.java) with a new seed, and gives the JVM only a few CPUs. Stops at the first failing
# run and prints the command that runs it again with the same seed.
#
#   scripts/flaky-hunt.sh [-n runs] [-c cpus] [-m max-ms] [-s seed] [-k] <module> [test-filter]
#
#   scripts/flaky-hunt.sh pgtasks-spring-boot-starter TaskAutoConfigurationTest
#   scripts/flaky-hunt.sh -n 50 pgtasks-feed 'FeedsAckTest#a_lost_commit*'
#   scripts/flaky-hunt.sh -n 1 -s 8812345 pgtasks-engine FairnessGroupsTest    # run a seed again
#
#   -n runs    how many runs (default 20)
#   -c cpus    processors the test JVM sees (default 2, about what a GitHub runner gives it)
#   -m max-ms  the longest pause (default 100)
#   -s seed    the same seed every run, to repeat a failure; a new random one each run otherwise
#   -k         keep going after a failure, and count the failures at the end
#
# The test filter is Surefire's -Dtest (Class, Class#method, patterns). The seed repeats the pauses,
# not the threads' timing, so a seed that failed once may need a few runs to fail again. Pauses are
# counted per JVM: run a seed again with the same module and filter as the run that failed.
set -euo pipefail

runs=20
cpus=2
max_ms=100
seed=""
keep_going=false
while getopts "n:c:m:s:kh" option; do
  case "$option" in
    n) runs=$OPTARG ;;
    c) cpus=$OPTARG ;;
    m) max_ms=$OPTARG ;;
    s) seed=$OPTARG ;;
    k) keep_going=true ;;
    *) sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
  esac
done
shift $((OPTIND - 1))
if [ $# -lt 1 ]; then
  sed -n '2,21p' "$0" | sed 's/^# \{0,1\}//'
  exit 2
fi
module=$1
filter=${2:-}

cd "$(dirname "$0")/.."
logs=$(mktemp -d "${TMPDIR:-/tmp}/flaky-hunt.XXXXXX")

echo "Building $module and what it needs..."
mvn -B -q -ntp install -DskipTests -Djapicmp.skip=true -pl "$module" -am

test_args=(-pl "$module" -Dsurefire.failIfNoSpecifiedTests=false)
if [ -n "$filter" ]; then
  test_args+=("-Dtest=$filter")
fi

failed=0
for run in $(seq 1 "$runs"); do
  run_seed=${seed:-$(( (RANDOM << 30) | (RANDOM << 15) | RANDOM ))}
  arg_line="-XX:ActiveProcessorCount=$cpus -Djdk.virtualThreadScheduler.parallelism=$cpus -Dpgtasks.test.jitter=$run_seed -Dpgtasks.test.jitter.max-ms=$max_ms"
  log="$logs/run-$run-seed-$run_seed.log"
  printf 'run %d/%d, seed %s: ' "$run" "$runs" "$run_seed"
  if mvn -B -ntp surefire:test "${test_args[@]}" "-DargLine=$arg_line" > "$log" 2>&1; then
    echo "passed"
    continue
  fi
  failed=$((failed + 1))
  echo "FAILED"
  grep -E '<<< (FAILURE|ERROR)!' "$log" | sed -E 's/^.*\[ERROR\] /    /' || true
  echo "    log: $log"
  echo "    again: scripts/flaky-hunt.sh -n 5 -c $cpus -m $max_ms -s $run_seed $module${filter:+ '$filter'}"
  if [ "$keep_going" = false ]; then
    exit 1
  fi
done

echo "$failed of $runs runs failed; logs in $logs"
[ "$failed" -eq 0 ]
