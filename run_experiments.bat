@echo off
REM ============================================================
REM  run_experiments.bat
REM  Multi-seed experiment harness for AERO-Plus thesis.
REM
REM  Runs the PPO agent with seeds 1, 2, 3 for a specified
REM  reward mode, then copies results to named directories.
REM
REM  Usage:
REM    run_experiments.bat [reward_mode]
REM    reward_mode defaults to "constrained"
REM
REM  Prerequisites:
REM    - ppo.py dependencies installed (torch, gymnasium, tyro, etc.)
REM    - Go project compiles (go build ./...)
REM    - Port 5000 is free when each run starts
REM
REM  NOTE: This script starts each run sequentially. Each run
REM  requires manual termination of Go processes after completion,
REM  OR the Go supervisor auto-terminates when all txs are done.
REM  The script sleeps between runs to allow cleanup.
REM ============================================================

setlocal enabledelayedexpansion

set REWARD_MODE=%1
if "%REWARD_MODE%"=="" set REWARD_MODE=constrained

echo ============================================================
echo  AERO-Plus Multi-Seed Experiment Run
echo  Reward mode: %REWARD_MODE%
echo  Seeds: 1 2 3
echo ============================================================

for %%S in (1 2 3) do (
    echo.
    echo ============================================================
    echo  Starting seed %%S  [reward_mode=%REWARD_MODE%]
    echo ============================================================

    REM Set environment for this run
    set AERO_PPO_SEED=%%S
    set AERO_REWARD_MODE=%REWARD_MODE%
    set AERO_NOOP_ONLY=0

    REM Launch PPO agent in background
    start "PPO-seed-%%S" cmd /k "set AERO_PPO_SEED=%%S && set AERO_REWARD_MODE=%REWARD_MODE% && python supervisor\ppo.py --seed %%S --reward-mode %REWARD_MODE% --resume"

    timeout /t 5 /nobreak > nul

    REM Launch Go supervisor
    start "Supervisor-seed-%%S" cmd /k "set AERO_PPO_SEED=%%S && set AERO_REWARD_MODE=%REWARD_MODE% && set AERO_NOOP_ONLY=0 && go run main.go -c -N 2 -S 4"

    timeout /t 3 /nobreak > nul

    REM Launch PBFT nodes
    start "S0N0-seed-%%S" cmd /k go run main.go -n 0 -N 2 -s 0 -S 4
    start "S0N1-seed-%%S" cmd /k go run main.go -n 1 -N 2 -s 0 -S 4
    start "S1N0-seed-%%S" cmd /k go run main.go -n 0 -N 2 -s 1 -S 4
    start "S1N1-seed-%%S" cmd /k go run main.go -n 1 -N 2 -s 1 -S 4
    start "S2N0-seed-%%S" cmd /k go run main.go -n 0 -N 2 -s 2 -S 4
    start "S2N1-seed-%%S" cmd /k go run main.go -n 1 -N 2 -s 2 -S 4
    start "S3N0-seed-%%S" cmd /k go run main.go -n 0 -N 2 -s 3 -S 4
    start "S3N1-seed-%%S" cmd /k go run main.go -n 1 -N 2 -s 3 -S 4

    echo  [seed %%S] All processes launched. Waiting for run to complete...
    echo  Close all cmd windows for seed %%S when the supervisor finishes,
    echo  then press any key to continue to the next seed.
    pause

    echo  [seed %%S] Run complete. Results are in results\AERO\run-*
    echo.
)

echo ============================================================
echo  All 3 seeds complete. Run aggregate_results.py to summarise:
echo    python results\AERO\aggregate_results.py --condition %REWARD_MODE%
echo ============================================================
