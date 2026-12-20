#!/bin/bash
# Full real-cluster validation. Run on a fresh Docker environment, never deletes volumes.
set -euo pipefail
mkdir -p artifacts
packages='org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,io.delta:delta-spark_2.12:3.2.0'
docker compose up -d --build
for attempt in $(seq 1 120); do
  if docker compose exec -T jupyter python3 -c 'print("ready")' >/dev/null 2>&1; then break; fi
  sleep 3
done
docker compose ps -a > artifacts/services.txt
for attempt in $(seq 1 40); do
  curl --fail --silent http://127.0.0.1:8080/json/ > artifacts/master.json
  if python3 -c 'import json; d=json.load(open("artifacts/master.json")); assert sum(w["state"]=="ALIVE" for w in d["workers"])==2' 2>/dev/null; then break; fi
  sleep 3
done
python3 -c 'import json; d=json.load(open("artifacts/master.json")); assert sum(w["state"]=="ALIVE" for w in d["workers"])==2'
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders > artifacts/topic.txt
cp livraison/orders_history.jsonl artifacts/orders_history.jsonl
docker compose run --rm --no-deps -T mc upload
for part in partie_1_cluster.py partie_2_rdd.py partie_3_dataframes.py partie_4_graphframes.py; do
  docker compose exec -T jupyter /opt/spark/bin/spark-submit "$part" > "artifacts/${part%.py}.log" 2>&1
done
# Keep one producer alive across the pause: restarting an accelerated producer
# would reset its simulated clock and create artificial lateness in the test.
docker compose exec -T jupyter sh -c 'echo $$ > /work/artifacts/producer.pid; exec python3 producer.py --mode kafka --bootstrap kafka:9092 --rate 20 --speed 120' > artifacts/producer.log 2>&1 &
producer_job=$!
docker compose exec -T jupyter sh run_streaming.sh 5 --seconds 420 > artifacts/partie_5_console.log 2>&1 &
p5_job=$!
# First run and inspection snapshot.
docker compose exec -T jupyter sh run_streaming.sh 6 --seconds 100 > artifacts/partie_6_first.log 2>&1
docker compose exec -T jupyter sh run_streaming.sh 6 --inspect > artifacts/delta_history.log 2>&1
docker compose exec -T jupyter /opt/spark/bin/spark-submit --packages "$packages" tools/recovery_snapshot.py --name before
# Producer continues for 2 minutes while the consumers are stopped, as required by the brief.
sleep 120
# Stop only the recorded producer PID, with a command-line identity check.
docker compose exec -T jupyter python3 -c 'import os,signal,pathlib; pid=int(pathlib.Path("/work/artifacts/producer.pid").read_text()); assert b"producer.py" in pathlib.Path(f"/proc/{pid}/cmdline").read_bytes(); os.kill(pid,signal.SIGINT)'
wait "$producer_job"
docker compose exec -T jupyter sh run_streaming.sh 6 --seconds 100 > artifacts/partie_6_restart.log 2>&1
docker compose exec -T jupyter /opt/spark/bin/spark-submit --packages "$packages" tools/recovery_snapshot.py --name after
# A further restart without new events must leave committed Silver/Gold unchanged.
docker compose exec -T jupyter sh run_streaming.sh 6 --seconds 50 > artifacts/partie_6_idempotent.log 2>&1
docker compose exec -T jupyter /opt/spark/bin/spark-submit --packages "$packages" tools/recovery_snapshot.py --name replay
docker compose exec -T jupyter sh run_streaming.sh 6 --inspect > artifacts/delta_history.log 2>&1
wait "$p5_job"
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list > artifacts/consumer_groups.txt
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe > artifacts/consumer_groups_describe.txt 2>&1 || true
docker compose run --rm --no-deps -T mc list > artifacts/lake_listing.txt
python3 tools/check_recovery.py
