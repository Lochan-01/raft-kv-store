@echo off
REM Start a 3-node Raft cluster, each node in its own window. Close the windows to stop the nodes.
cd /d %~dp0\..
set PEERS=1=localhost:9001,2=localhost:9002,3=localhost:9003
start "raft node 1" java -jar raft-kv.jar 1 %PEERS% data\node-1
start "raft node 2" java -jar raft-kv.jar 2 %PEERS% data\node-2
start "raft node 3" java -jar raft-kv.jar 3 %PEERS% data\node-3
echo Cluster starting. Try: curl -L -X PUT localhost:9001/kv/name -d Lochan
