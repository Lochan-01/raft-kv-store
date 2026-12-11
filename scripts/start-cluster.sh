#!/usr/bin/env bash
# Start a 3-node Raft cluster on ports 9001-9003 (each node is a separate Java process).
# Logs go to logs/node-N.log. Stop with: scripts/stop-cluster.sh
cd "$(dirname "$0")/.."
PEERS="1=localhost:9001,2=localhost:9002,3=localhost:9003"
mkdir -p logs
for id in 1 2 3; do
  java -jar raft-kv.jar $id $PEERS data/node-$id > logs/node-$id.log 2>&1 &
  echo $! > logs/node-$id.pid
done
echo "Cluster starting. Try:  curl -L -X PUT localhost:9001/kv/name -d Lochan   then   curl localhost:9002/status"
