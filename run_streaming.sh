#!/bin/sh
# Run inside the jupyter container: sh run_streaming.sh 5|6 [script arguments].
set -eu
part="${1:-6}"
shift || true
packages="org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.2.0"
case "$part" in
  5) script=partie_5_streaming.py ;;
  6) script=partie_6_production.py ;;
  *) printf '%s\n' 'Usage: sh run_streaming.sh 5|6 [--seconds N | --inspect]' >&2; exit 2 ;;
esac
exec /opt/spark/bin/spark-submit --packages "$packages" "$script" "$@"
