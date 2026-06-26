# Baseline vs AERO-Plus Analysis (2026-06-15)

## Validity

The three baseline runs are complete at 300,000 transactions.
AERO-Plus seeds 1 and 2 are complete. AERO-Plus seed 3 is invalid because
`final_metrics.csv` contains only 287,884 completed transactions.

The incomplete seed 3 run must not be included in thesis averages or figures.

## Preliminary Paired Result (Seeds 1 and 2)

| Metric | Basic AERO-inspired | AERO-Plus | Change |
|---|---:|---:|---:|
| TPS | 114.96 | 139.04 | +20.95% |
| Latency (ms) | 1289.56 | 1073.21 | -16.78% |
| Final CSTX | 71.55% | 73.79% | +2.24 pp (worse) |
| Weighted CSTX | 70.39% | 72.39% | +2.00 pp (worse) |
| Applied migrations | 82.5 | 46.5 | -43.64% |
| Boundary wait (s) | 2251.75 | 1781.84 | -20.87% |

For the valid paired seeds, AERO-Plus improves throughput and operational
overhead but does not improve CSTX. It is currently a tradeoff rather than a
strictly dominating approach.

## Cause

AERO-Plus uses a two-migration boundary cap and a 0.005 minimum migration-gain
fraction. It therefore applies substantially fewer migrations than the
baseline. The faster drain boundary recovers TPS, but the reduced migration
aggressiveness leaves more cross-shard transactions.

## Safety Fix

The incomplete seed 3 run exposed premature final termination while relay
transactions were still being processed. The final boundary now always waits
for a full empty AERO epoch, and convergence detection no longer forces the
global stop signal during a fixed-size workload.

## Required Next Step

At minimum, rerun AERO-Plus seed 3 after the safety fix. For a final
same-revision thesis dataset, rerun all three AERO-Plus seeds. If the thesis
claim requires both higher TPS and lower CSTX, tune migration aggressiveness on
a validation workload before producing the final three AERO-Plus test runs.
