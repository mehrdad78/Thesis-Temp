@echo off
REM ============================================================
REM  complie_run_baseline_nomig.bat
REM  Frozen no-migration baseline run.
REM
REM  Uses the SAME Go codebase as AERO-Plus but:
REM    - AERO_NOOP_ONLY=1  -> Go side queues no migrations
REM    - noop_agent.py     -> Python side always returns NOOP
REM
REM  This produces the correct comparable control group.
REM  Run configuration must match complie_run_IpAddr=127_0_0_1.bat
REM  (same -N, -S, paramsConfig.json, dataset).
REM ============================================================

REM Set run-identity environment variables
set AERO_NOOP_ONLY=1
set AERO_REWARD_MODE=noop_baseline
set AERO_PPO_SEED=0

REM Launch the no-op Python agent first (it listens on port 5000)
start "AERO-Noop-Agent" cmd /k python supervisor\noop_agent.py

timeout /t 3 /nobreak > nul

REM Launch the Go supervisor (controller)
start "AERO-Supervisor" cmd /k go run main.go -c -N 2 -S 4

timeout /t 3 /nobreak > nul

REM Launch PBFT nodes (4 shards x 2 nodes)
start "Shard0-Node0" cmd /k go run main.go -n 0 -N 2 -s 0 -S 4
start "Shard0-Node1" cmd /k go run main.go -n 1 -N 2 -s 0 -S 4

start "Shard1-Node0" cmd /k go run main.go -n 0 -N 2 -s 1 -S 4
start "Shard1-Node1" cmd /k go run main.go -n 1 -N 2 -s 1 -S 4

start "Shard2-Node0" cmd /k go run main.go -n 0 -N 2 -s 2 -S 4
start "Shard2-Node1" cmd /k go run main.go -n 1 -N 2 -s 2 -S 4

start "Shard3-Node0" cmd /k go run main.go -n 0 -N 2 -s 3 -S 4
start "Shard3-Node1" cmd /k go run main.go -n 1 -N 2 -s 3 -S 4
