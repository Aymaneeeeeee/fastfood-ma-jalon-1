#!/bin/sh
set -eu

connect() {
  attempts=0
  until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 30 ]; then return 1; fi
    sleep 2
  done
}

case "${1:-}" in
  init)
    connect
    mc mb --ignore-existing local/lake
    ;;
  upload)
    connect
    mc cp /work/artifacts/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
    ;;
  list)
    connect >/dev/null
    mc ls --recursive local/lake/
    ;;
  *)
    printf '%s\n' 'Usage: storage.sh init|upload|list' >&2
    exit 2
    ;;
esac
