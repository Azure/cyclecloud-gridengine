#!/bin/bash

fail() {
    local errorMsg="${1-Command failed}"
    [[ -z "$errorMsg" ]] || echo -e "ERROR: $errorMsg" >&2
    exit 2
}

config() {
    jetpack config "$1" "$2"
}

config_list() {
    jetpack config --json "${1%.*}" |
        "${CYCLECLOUD_HOME}/system/embedded/bin/python" -c '
import json, sys
value = json.load(sys.stdin).get(sys.argv[1].rsplit(".", 1)[-1])
if value is not None and value is not False and not isinstance(value, list):
    raise TypeError(sys.argv[1] + " must be a list")
print(sys.argv[2] if value is None or value is False else ",".join(value))
' "$1" "$2"
}

apply_once() {
    local marker=$1
    shift
    if [[ ! -e $STATE_DIR/$marker ]]; then
        "$@" || fail
        touch "$STATE_DIR/$marker" || fail
    fi
}

version_at_least() {
    local left=$1 right=$2 left_version right_version i count
    local -a left_parts right_parts
    [[ $left =~ ^[0-9]+(\.[0-9]+)* ]] || fail "Invalid version: $left"
    left_version=${BASH_REMATCH[0]}
    [[ $right =~ ^[0-9]+(\.[0-9]+)* ]] || fail "Invalid version: $right"
    right_version=${BASH_REMATCH[0]}
    IFS=. read -r -a left_parts <<< "$left_version" || fail
    IFS=. read -r -a right_parts <<< "$right_version" || fail
    count=${#left_parts[@]}
    if (( ${#right_parts[@]} > count )); then count=${#right_parts[@]}; fi
    for ((i=0; i<count; i++)); do
        if (( 10#${left_parts[i]:-0} > 10#${right_parts[i]:-0} )); then return 0; fi
        if (( 10#${left_parts[i]:-0} < 10#${right_parts[i]:-0} )); then return 1; fi
    done
    [[ $left == "$left_version" ]]
}
