#!/bin/bash
# Run image acquisition separately from starting containers or running tests.
set -euo pipefail

log=$(mktemp)
trap 'rm -f "$log"' EXIT

retryable() {
    # A failed RUN step (including the tini checksum check) is a build
    # failure. Only retry builds that failed to resolve a base image.
    if [[ $1 == build ]]; then
        grep -Eiq 'failed to (resolve source metadata|fetch (oauth|anonymous) token|authorize|resolve image config)' "$log" || return 1
    fi

    # In #564 even anonymous pulls of public images failed at Docker Hub's
    # token service. Persistent authentication errors still fail the job.
    grep -Eiq \
        -e '(^|[ :])(429|50[0234])([[:space:]]|$)|too many requests' \
        -e 'timed? ?out|deadline exceeded|connection (reset|refused)|unexpected EOF|temporary failure in name resolution' \
        -e 'auth\.docker\.io/token.*401|authentication required - incorrect username or password' "$log"
}

# Stream each attempt and return the last Docker exit status on failure.
for delay in 10 20 40 0; do
    if docker "$@" 2>&1 | tee "$log"; then
        exit 0
    else
        status=$?
    fi

    if [[ $delay == 0 ]] || ! retryable "$1"; then
        exit "$status"
    fi
    echo "Docker registry request failed. Retrying in ${delay}s." >&2
    sleep "$delay"
done
