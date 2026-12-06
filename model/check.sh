#!/usr/bin/env bash
# Model-checks PgTasks.tla with TLC, one run per configuration (all *.cfg here, or those named).
# Each configuration says what it expects on its "\* expect:" line: "pass", or the invariant
# TLC must find violated. Prints the steps of each counterexample, and exits non-zero if any
# configuration doesn't get what it expects.
#
# Needs Java 11 or later. Downloads tla2tools.jar once, checked against its SHA-256, into
# ${XDG_CACHE_HOME:-~/.cache}/pgtasks; set TLA2TOOLS to use a jar of your own.
set -euo pipefail

VERSION=1.7.4
SHA256=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88

here=$(cd "$(dirname "$0")" && pwd)
cd "$here"

sha256() {
    if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

jar=${TLA2TOOLS:-}
if [[ -z "$jar" ]]; then
    jar="${XDG_CACHE_HOME:-$HOME/.cache}/pgtasks/tla2tools-$VERSION.jar"
    if [[ ! -f "$jar" ]]; then
        mkdir -p "$(dirname "$jar")"
        curl -fsSL --retry 3 -o "$jar.part" "https://github.com/tlaplus/tlaplus/releases/download/v$VERSION/tla2tools.jar"
        if [[ "$(sha256 "$jar.part")" != "$SHA256" ]]; then
            echo "tla2tools.jar $VERSION doesn't match its SHA-256" >&2
            rm -f "$jar.part"
            exit 1
        fi
        mv "$jar.part" "$jar"
    fi
fi

if [[ $# -gt 0 ]]; then configs=("$@"); else configs=(*.cfg); fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

failed=0
for config in "${configs[@]}"; do
    expect=$(sed -n 's/^\\\* expect: *//p' "$config")
    if [[ -z "$expect" ]]; then
        echo "$config: no \"\\* expect:\" line" >&2
        failed=1
        continue
    fi
    log="$work/${config%.cfg}.log"
    started=$SECONDS
    java -XX:+UseParallelGC -cp "$jar" tlc2.TLC -workers auto -metadir "$work/${config%.cfg}" \
        -config "$config" MCPgTasks >"$log" 2>&1 || true
    took=$((SECONDS - started))
    states=$(sed -n 's/^\([0-9]*\) states generated, \([0-9]*\) distinct states found.*/\2 distinct states/p' "$log" | tail -1)
    if [[ "$expect" == pass ]]; then
        if grep -q "^Model checking completed. No error has been found." "$log"; then
            echo "$config: passed ($states, ${took}s)"
            continue
        fi
    elif grep -q "^Error: Invariant $expect is violated" "$log"; then
        echo "$config: $expect violated, as expected (${took}s):"
        grep -E '^State [0-9]+: <' "$log" | sed -E 's/^State ([0-9]+): <Initial predicate>.*/    \1. Init/; s/^State ([0-9]+): <([A-Za-z]+).*/    \1. \2/'
        continue
    fi
    echo "$config: expected $expect, but TLC said:" >&2
    cat "$log" >&2
    failed=1
done
exit $failed
