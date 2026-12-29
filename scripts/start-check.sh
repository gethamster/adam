#!/bin/bash
# On a plain Linux machine: does the released `adam` start, and does an agent it built answer?
#
#   start-check.sh build ADAM SOURCE OUT   with a Rust toolchain: ADAM creates and builds an agent with a scripted model
#   start-check.sh run ADAM AGENT          without one: ADAM starts, and the agent from OUT answers one message
#                                          (creating and building an agent needs the toolchain, so `run` cannot)
#
# `run` uses only what a fresh Ubuntu has: no curl, no Python, no compiler, no network.
set -euo pipefail
REPLY_TEXT="Hello from a plain machine"

build() {
    local adam=$1 source=$2 out=$3 project
    project=$(mktemp -d)/plain-agent
    ADAM_LOCAL_PATH=$source "$adam" init "$project" --non-interactive
    printf 'adam::agent! {\n    model: adam::models::mock("hello"),\n}\n' > "$project/agent/agent.rs"
    printf '{ "hello": [ { "text": "%s" } ] }\n' "$REPLY_TEXT" > "$project/mock.json"
    "$adam" --cwd "$project" build --release
    mkdir -p "$out"
    cp "$CARGO_TARGET_DIR/release/plain-agent" "$out/agent-program"
    cp -R "$project" "$out/project"
}

# One HTTP request over bash's own TCP; prints what arrives until UNTIL is seen or 30 s pass.
request() {
    local method=$1 path=$2 body=$3 until=$4 line seen='' end=$((SECONDS + 30))
    exec 3<>"/dev/tcp/127.0.0.1/$PORT"
    printf '%s %s HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\ncontent-type: application/json\r\ncontent-length: %s\r\n\r\n%s' \
        "$method" "$path" "${#body}" "$body" >&3
    while [ $SECONDS -lt $end ]; do
        line=''
        if IFS= read -r -t 2 line <&3; then :; elif [ $? -le 128 ] && [ -z "$line" ]; then break; fi
        seen+=$line$'\n'
        case $seen in *"$until"*) break ;; esac
    done
    exec 3>&-
    printf '%s' "$seen"
    case $seen in *"$until"*) return 0 ;; esac
    return 1
}

run() {
    local adam=$1 agent=$2 work server answer session
    for tool in cargo rustc cc curl python3; do
        if command -v "$tool" >/dev/null; then echo "this machine is not plain: it has $tool" >&2; exit 1; fi
    done
    "$adam" --version
    "$adam" --help >/dev/null
    work=$(mktemp -d)
    cp -R "$agent/project" "$work/project"
    PORT=38080
    (cd "$work/project" && ADAM_DEV=1 ADAM_MOCK_SCRIPT="$work/project/mock.json" ADAM_DB="$work/adam.db" \
        exec "$agent/agent-program" serve --port $PORT --app-root "$work/project") >"$work/server.log" 2>&1 &
    server=$!
    # shellcheck disable=SC2064 # the number of this server, not of a later one
    trap "kill $server 2>/dev/null || true" EXIT
    for _ in $(seq 120); do
        (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null && break
        kill -0 $server 2>/dev/null || break
        sleep 0.5
    done
    answer=$(request POST /eve/v1/session '{"message":"hello"}' sessionId) || fail "$work" "it took no message: $answer"
    session=$(sed -n 's/.*"sessionId":"\([^"]*\)".*/\1/p' <<<"$answer" | head -1)
    answer=$(request GET "/eve/v1/session/$session/stream" '' "$REPLY_TEXT") || fail "$work" "no answer: $answer"
    echo "start check: adam started and an agent it built answered on a machine without tools"
}

fail() {
    echo "start check failed: $2" >&2
    tail -c 4000 "$1/server.log" >&2
    exit 1
}

case ${1:-} in
    build) shift; build "$@" ;;
    run) shift; run "$@" ;;
    *) echo "usage: start-check.sh build ADAM SOURCE OUT | run ADAM AGENT" >&2; exit 64 ;;
esac
