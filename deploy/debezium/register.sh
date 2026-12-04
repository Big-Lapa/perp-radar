#!/bin/bash
# registers the outbox connector and waits until its task runs
set -eu

url=http://connect:8083/connectors
name=perp-radar-outbox

while true; do
  code=$(curl -s -o /dev/null -w '%{http_code}' -X POST -H 'Content-Type: application/json' \
    --data @/debezium/outbox-connector.json "$url")
  # 409: it is already registered
  if [ "$code" != 201 ] && [ "$code" != 409 ]; then
    echo "registration answered $code, retrying"
    sleep 5
    continue
  fi
  sleep 5
  status=$(curl -s "$url/$name/status")
  if echo "$status" | grep -q '"tasks":\[{[^]]*"state":"RUNNING"'; then
    echo "connector is running"
    exit 0
  fi
  # the task fails until the aggregator has created the outbox table
  echo "connector is not running yet: $(echo "$status" | cut -c1-300)"
  curl -s -o /dev/null -X POST "$url/$name/restart?includeTasks=true&onlyFailed=true"
  sleep 5
done
