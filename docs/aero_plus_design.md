# AERO-Plus Design

This implementation is AERO-inspired rather than an exact reproduction of
Song et al., "AERO: Enhancing Sharding Blockchain via Deep Reinforcement
Learning for Account Migration" (WWW 2025).

## Paper-derived changes

### Section 4.1: temporal state

The environment retains the previous epoch's CSTX statistics and exposes
current throughput, CSTX ratio, load variance, shard source load, candidate
gain, and projected target load.

### Section 4.2: group migration and action history

Accounts are grouped by:

```
(first hexadecimal address digit, original shard)
```

Including the original shard makes a prefix group safe to migrate as one unit:
all accounts represented by one key start on the same shard. A migration
cooldown prevents rapid repeated moves, and a longer reversal cooldown blocks
direct moves back to the previous shard.

The PPO action selects migration intensity rather than an unstable candidate
index:

```
0 = no migration
1 = top 1 candidate
2 = top 2 candidates
3 = top 4 candidates
4 = top 8 candidates
```

Candidates and target shards are ranked by predicted CSTX reduction per unit
of migrated traffic and are rejected when they would overload execution or
source-injection capacity. The thesis configuration requires a predicted gain
of at least 0.5% of the current window and permits at most two pending
migrations at one safe batch boundary.

The boundary wait accepts either a full empty AERO epoch or the emulator's
existing threshold of 12 consecutive empty leader reports. This keeps mapping
changes behind a drained boundary without waiting for an unnecessarily long
full metrics epoch.

### Section 4.3: reward

`aero_plus` preserves the paper's CSTX and load-variance objective while
including throughput and operational costs:

```
0.30 * CSTX improvement
+ 0.15 * variance improvement
+ 0.15 * normalized TPS
- 0.45 * CSTX ratio
- 0.15 * normalized variance
- 0.08 * migration cost
- 0.12 * overload penalty
```

## Experimental rule

This action space and prefix representation are incompatible with older policy
checkpoints. Start the first AERO-Plus run without `--resume`. Subsequent
training runs may resume only from `supervisor/aero_plus_policy.pt`.

The offline evaluator can compare grouping and migration budgets before a PBFT
run:

```powershell
python .\supervisor\evaluate_aero_plus_offline.py `
  --dataset .\2000000to2999999_BlockTransaction_part6.csv `
  --transactions 300000 `
  --batch-size 12000 `
  --num-shards 4 `
  --prefix-lengths 1 `
  --migration-budgets 2 `
  --min-gain-fractions 0.005 `
  --json-output .\results\AERO\aero_plus_offline.json
```

The replay approximates AERO epoch cooldowns as batch cooldowns. Its CSTX and
source-load results are design evidence, not substitutes for measured PBFT TPS.

For the 300,000-transaction thesis workload, the offline replay estimates:

- fixed-shard CSTX: 75.11%;
- cumulative AERO-Plus CSTX: 70.69%;
- final-partition CSTX: 67.45%;
- migrations: 17.

These values select the configuration; the final thesis table must use measured
PBFT runs rather than replay values.

## Thesis comparison protocol

### Meaning of the controls

The AERO paper does use account migration. Its Figure 5 compares AERO, Spring,
and Monoxide over 1,000 blocks. AERO produces a stronger diagonal transaction
matrix because migration places frequently interacting accounts together.
Spring is less concentrated, and Monoxide has the most off-diagonal traffic
because it does not introduce account migration.

Our local controls are not implementations of all three paper algorithms:

- `Fixed partition` uses the emulator's normal Relay execution with no AERO
  batching or account migration.
- `Batched no-op` uses the same AERO batching and drain pipeline as AERO-Plus
  but forces the policy to produce no migrations.
- `AERO-Plus` enables our AERO-inspired prefix-group migration policy.

Therefore, our transaction-distribution heatmap is a local ablation inspired
by the paper's Figure 5. It must not be titled or described as an exact
reproduction of Figure 5, and the batched no-op control must not be called
Monoxide. The emulator records both relay stages for a CSTX; the plotting code
removes the destination-side Relay2 duplicate so the heatmap contains one
logical sender-to-receiver entry per transaction.

### Primary thesis comparison

The main claim must compare two implementations on the same emulator:

1. `Basic AERO-inspired`: the closest feasible reconstruction from the paper's
   published information, using prefix-group migration, PPO, and the paper-like
   CSTX/load-balance objective. It must be described as AERO-inspired, not an
   exact reproduction.
2. `AERO-Plus`: the proposed method, adding the constrained TPS/CSTX reward,
   migration-benefit filtering, migration budget, cooldown/reversal protection,
   source-load protection, and shorter safe drain detection.

This is the comparison used to support the thesis statement that AERO-Plus is
better than the implemented baseline.

### Secondary controls

Use four same-machine conditions with the same dataset, shard count, node
count, block size, injection rate, and network settings:

1. `Fixed partition`: `AEROModeEnabled=0`.
2. `Batched no-op ablation`: `AEROModeEnabled=1` and `AERO_NOOP_ONLY=1`.
3. `Basic AERO-inspired`: `AEROModeEnabled=1`, paper-like reward and baseline
   migration settings.
4. `AERO-Plus`: `AEROModeEnabled=1`, `AERO_NOOP_ONLY` unset, constrained reward,
   migration budget 2, and minimum gain fraction 0.005.

Run each condition with seeds 1, 2, and 3. Report mean and standard deviation
for TPS, latency, traffic-weighted CSTX, migration count, and total boundary
wait. The main result table and figures emphasize Basic AERO-inspired versus
AERO-Plus. The no-op ablation isolates migration-policy value from
batch-boundary overhead; the fixed partition shows end-to-end performance
against the normal emulator.

Do not combine the paper's TPS with this implementation's CSTX in one claimed
experimental result. The paper's TPS may appear only in a separate
"published reference" table because its hardware, shard count, node count,
workload, and implementation differ.

### Exact run procedure

Keep `AEROModeEnabled` set to `1` for both primary approaches. Run from the
repository root with `run_aero_profile.bat`, which selects all other
profile-specific settings and uses a separate checkpoint for each profile and
seed.

For the final comparison, start every run with `fresh`:

```powershell
.\run_aero_profile.bat baseline 1 fresh
.\run_aero_profile.bat plus 1 fresh
.\run_aero_profile.bat baseline 2 fresh
.\run_aero_profile.bat plus 2 fresh
.\run_aero_profile.bat baseline 3 fresh
.\run_aero_profile.bat plus 3 fresh
```

Run only one command at a time. Wait for `final_metrics.csv` to appear in the
new result directory, then close all PPO, supervisor, and shard windows before
starting the next command. Alternating baseline and plus for each seed reduces
the risk that machine-state changes favor one profile.

Profile definitions:

- `baseline`: reward mode `baseline`, migration budget 4, minimum migration
  gain 0.0025, and the full empty-AERO-epoch boundary.
- `plus`: reward mode `constrained`, migration budget 2, minimum migration gain
  0.005, and the faster consecutive-empty-block safe boundary.

Use `resume` only for an additional training execution from an existing policy
checkpoint. It starts a new emulator run and does not repair an incomplete
result directory. Do not compare a resumed run against a fresh run.
Checkpoints are stored as `supervisor/aero_baseline_seed_N.pt` and
`supervisor/aero_plus_seed_N.pt`.

## Integration evidence

A reduced integration run was completed in
`results/AERO/run-20260612-033309` using four shards, one node per shard, and
24,000 transactions. It verified:

- PPO state/action exchange;
- shard-safe group keys such as `4:2`;
- migration broadcast and application on every PBFT node;
- routing changes in the following transaction batch;
- completion without view changes or incorrect transactions.

The fixed-partition CSTX ratio for that 24,000-transaction slice was 79.65%.
The measured final AERO-Plus CSTX ratio was 72.56%, with a traffic-weighted
active-epoch ratio of 72.30%. This run used shorter blocks and fewer nodes, so
its TPS is not comparable to the 300,000-transaction thesis baseline.

The integration run exposed accumulation of migrations across active epochs.
It predates the configurable migration boundary cap described above; the cap is
covered by `TestSanitizeMigrationsRespectsPendingBoundaryLimit`.
