@echo off
setlocal

REM ============================================================
REM AERO thesis runner: Basic AERO-inspired baseline or AERO-Plus
REM
REM Usage:
REM   run_aero_profile.bat baseline 1 fresh
REM   run_aero_profile.bat plus     1 fresh
REM
REM Arguments:
REM   1: profile = baseline | plus
REM   2: seed    = 1 | 2 | 3
REM   3: state   = fresh | resume
REM ============================================================

set PROFILE=%~1
set SEED=%~2
set STATE=%~3

if "%PROFILE%"=="" goto usage
if "%SEED%"=="" set SEED=1
if "%STATE%"=="" set STATE=fresh

if not "%SEED%"=="1" if not "%SEED%"=="2" if not "%SEED%"=="3" (
    echo ERROR: seed must be 1, 2, or 3.
    exit /b 1
)

if /I "%PROFILE%"=="baseline" (
    set PROFILE=baseline
    set REWARD_MODE=baseline
) else if /I "%PROFILE%"=="plus" (
    set PROFILE=plus
    set REWARD_MODE=constrained
) else (
    echo ERROR: profile must be baseline or plus.
    exit /b 1
)

if /I "%STATE%"=="fresh" (
    set RESUME_ARG=
) else if /I "%STATE%"=="resume" (
    set RESUME_ARG=--resume
) else (
    echo ERROR: state must be fresh or resume.
    exit /b 1
)

netstat -ano | findstr /R /C:":5000 .*LISTENING" >nul
if not errorlevel 1 (
    echo ERROR: Port 5000 is already in use. Close the previous PPO process first.
    exit /b 1
)

set CHECKPOINT=supervisor\aero_%PROFILE%_seed_%SEED%.pt
set AERO_EXPERIMENT_PROFILE=%PROFILE%
set AERO_PPO_SEED=%SEED%
set AERO_REWARD_MODE=%REWARD_MODE%
set AERO_CHECKPOINT_PATH=%CHECKPOINT%
set AERO_NOOP_ONLY=0

echo ============================================================
echo AERO thesis experiment
echo Profile:    %PROFILE%
echo Reward:     %REWARD_MODE%
echo Seed:       %SEED%
echo State:      %STATE%
echo Checkpoint: %CHECKPOINT%
echo ============================================================
echo.

start "PPO-%PROFILE%-seed-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& set AERO_PPO_SEED=%SEED%&& set AERO_REWARD_MODE=%REWARD_MODE%&& set AERO_CHECKPOINT_PATH=%CHECKPOINT%&& python supervisor\ppo.py --seed %SEED% --reward-mode %REWARD_MODE% --checkpoint-path %CHECKPOINT% %RESUME_ARG%"

timeout /t 5 /nobreak >nul

start "Supervisor-%PROFILE%-seed-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& set AERO_PPO_SEED=%SEED%&& set AERO_REWARD_MODE=%REWARD_MODE%&& set AERO_CHECKPOINT_PATH=%CHECKPOINT%&& set AERO_NOOP_ONLY=0&& go run main.go -c -N 2 -S 4"

timeout /t 3 /nobreak >nul

start "S0N0-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 0 -N 2 -s 0 -S 4"
start "S0N1-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 1 -N 2 -s 0 -S 4"
start "S1N0-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 0 -N 2 -s 1 -S 4"
start "S1N1-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 1 -N 2 -s 1 -S 4"
start "S2N0-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 0 -N 2 -s 2 -S 4"
start "S2N1-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 1 -N 2 -s 2 -S 4"
start "S3N0-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 0 -N 2 -s 3 -S 4"
start "S3N1-%PROFILE%-%SEED%" cmd /k "set AERO_EXPERIMENT_PROFILE=%PROFILE%&& go run main.go -n 1 -N 2 -s 3 -S 4"

echo Processes launched. The result directory will end with:
echo   -%PROFILE%-seed-%SEED%
echo.
echo Wait until the supervisor writes final_metrics.csv, then close all
echo experiment windows before starting the next run.
exit /b 0

:usage
echo Usage: run_aero_profile.bat baseline^|plus seed fresh^|resume
echo Example: run_aero_profile.bat baseline 1 fresh
exit /b 1
