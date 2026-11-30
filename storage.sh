#!/bin/sh
set -eu

case "${1:-}" in
  init)
    until mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"; do sleep 2; done
    mc mb --ignore-existing local/lake
    ;;
  upload)
    mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
    mc cp /work/artifacts/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
    ;;
  list)
    mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    mc ls --recursive local/lake/
    ;;
  *)
    printf '%s\n' 'Usage: storage.sh init|upload|list' >&2
    exit 2
    ;;
esac
