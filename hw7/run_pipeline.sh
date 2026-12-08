#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
PY=.venv/bin/python
KILL_AT=${KILL_AT:-75}
PAUSE=${PAUSE:-120}
groups() {
  docker exec hw7-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group "$1" 2>/dev/null
}

$PY -m streaming.sink >> logs/05_sink.txt 2>&1 &
SINK=$!
$PY -m streaming.monitor --every 10 > logs/07_lag_monitor.txt 2>&1 &
MONITOR=$!
$PY -m streaming.decision_service > logs/04_decision_run1.txt 2>&1 &
DECISION=$!
$PY -m streaming.producer --pause 0.2 > logs/03_producer.txt 2>&1

until grep -q "processed=${KILL_AT} " logs/04_decision_run1.txt; do sleep 2; done
kill -9 "$DECISION"
{
  echo "$(date -Iseconds) kill -9 decision service pid $DECISION after processed=${KILL_AT}"
  echo "\$ kafka-consumer-groups.sh --describe --group decision-service   (right after kill)"
  groups decision-service
  echo
  echo "$(date -Iseconds) waiting ${PAUSE} s"
  sleep "$PAUSE"
  echo "\$ kafka-consumer-groups.sh --describe --group decision-service   (after ${PAUSE} s, before restart)"
  groups decision-service
  echo
  echo "$(date -Iseconds) restart decision service"
} > logs/06_restart_test.txt 2>&1
$PY -m streaming.decision_service > logs/04_decision_run2.txt 2>&1 &
DECISION=$!

until [ "$(groups decision-service | awk '$1=="decision-service"{print $6}')" = "0" ] \
  && [ "$(groups iceberg-sink | awk '$1=="iceberg-sink"{print $6}')" = "0" ] \
  && [ "$(groups iceberg-sink | awk '$1=="iceberg-sink"{print $4}')" != "-" ]; do sleep 5; done
sleep 15
{
  echo
  echo "$(date -Iseconds) all messages processed"
  echo "\$ kafka-consumer-groups.sh --describe --group decision-service"
  groups decision-service
  echo "\$ kafka-consumer-groups.sh --describe --group iceberg-sink"
  groups iceberg-sink
} >> logs/06_restart_test.txt 2>&1
kill -TERM "$DECISION" "$SINK"
kill "$MONITOR"
wait 2>/dev/null || true
echo "pipeline finished"
