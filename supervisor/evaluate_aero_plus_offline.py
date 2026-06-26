import argparse
import csv
import json
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path


@dataclass
class ReplayResult:
    prefix_hex_length: int
    migration_budget: int
    min_gain_fraction: float
    baseline_cstx_ratio: float
    cumulative_cstx_ratio: float
    final_partition_cstx_ratio: float
    migrations: int
    unique_groups: int
    direct_reversals: int
    mean_max_source_share: float
    peak_max_source_share: float


def base_shard(address, num_shards):
    return int(address[-8:], 16) % num_shards


def group_key(address, num_shards, prefix_hex_length):
    home_shard = base_shard(address, num_shards)
    return f"{address[:prefix_hex_length]}:{home_shard}"


def load_transactions(path, limit):
    transactions = []
    with Path(path).open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        next(reader, None)
        for row in reader:
            if (
                len(row) <= 7
                or row[6] != "0"
                or row[7] != "0"
                or len(row[3]) <= 16
                or len(row[4]) <= 16
                or row[3] == row[4]
            ):
                continue
            sender = row[3].lower().removeprefix("0x")
            recipient = row[4].lower().removeprefix("0x")
            transactions.append((sender, recipient))
            if len(transactions) >= limit:
                break
    return transactions


def migration_preserves_source_capacity(source_loads, outgoing, target):
    mean = sum(source_loads) / max(len(source_loads), 1)
    allowed_max = max(max(source_loads), mean * 1.10, 1.0)
    return source_loads[target] + outgoing <= allowed_max


def replay(
    transactions,
    *,
    num_shards,
    batch_size,
    prefix_hex_length,
    migration_budget,
    min_gain_fraction=0.0025,
    max_target_load_factor=1.15,
    cooldown_batches=3,
    reversal_cooldown_batches=8,
):
    mappings = {}
    last_migration_batch = {}
    last_migration_from = {}
    cumulative_cross = 0
    migration_count = 0
    migrated_groups = set()
    direct_reversals = 0
    max_source_shares = []

    def route(address):
        key = group_key(address, num_shards, prefix_hex_length)
        return mappings.get(key, base_shard(address, num_shards))

    for batch_index, start in enumerate(range(0, len(transactions), batch_size)):
        batch = transactions[start : start + batch_size]
        stats = {}
        source_loads = [0.0] * num_shards
        execution_loads = [0.0] * num_shards

        for sender, recipient in batch:
            sender_shard = route(sender)
            recipient_shard = route(recipient)
            cumulative_cross += sender_shard != recipient_shard
            source_loads[sender_shard] += 1.0
            execution_loads[sender_shard] += 0.5
            execution_loads[recipient_shard] += 0.5

            endpoints = (
                (sender, sender_shard, recipient_shard, 1.0),
                (recipient, recipient_shard, sender_shard, 0.0),
            )
            for address, current_shard, other_shard, outgoing in endpoints:
                key = group_key(address, num_shards, prefix_hex_length)
                entry = stats.setdefault(
                    key,
                    {
                        "shard": current_shard,
                        "total": 0.0,
                        "outgoing": 0.0,
                        "targets": defaultdict(float),
                    },
                )
                entry["total"] += 1.0
                entry["outgoing"] += outgoing
                entry["targets"][other_shard] += 1.0

        total_source = max(sum(source_loads), 1.0)
        max_source_shares.append(max(source_loads) / total_source)
        mean_load = len(batch) / max(num_shards, 1)
        max_target_load = max(mean_load * max_target_load_factor, 1.0)
        min_gain = max(1.0, len(batch) * min_gain_fraction)

        candidates = []
        for key, entry in stats.items():
            if batch_index - last_migration_batch.get(key, -10_000) <= cooldown_batches:
                continue
            current_shard = entry["shard"]
            current_count = entry["targets"][current_shard]
            best = None
            for target in range(num_shards):
                if target == current_shard:
                    continue
                if (
                    target == last_migration_from.get(key)
                    and batch_index - last_migration_batch.get(key, -10_000)
                    <= reversal_cooldown_batches
                ):
                    continue
                moved_load = 0.5 * entry["total"]
                if execution_loads[target] + moved_load > max_target_load:
                    continue
                if not migration_preserves_source_capacity(
                    source_loads, entry["outgoing"], target
                ):
                    continue
                gain = entry["targets"][target] - current_count
                if gain < min_gain:
                    continue
                efficiency = gain / max(entry["total"], 1.0)
                candidate = (efficiency, gain, key, target, entry)
                if best is None or candidate[:2] > best[:2]:
                    best = candidate
            if best is not None:
                candidates.append(best)

        candidates.sort(key=lambda item: (item[0], item[1], -item[4]["total"]), reverse=True)
        accepted = 0
        for _, _, key, target, entry in candidates:
            if accepted >= migration_budget:
                break
            current_shard = entry["shard"]
            moved_load = 0.5 * entry["total"]
            if execution_loads[target] + moved_load > max_target_load:
                continue
            if not migration_preserves_source_capacity(
                source_loads, entry["outgoing"], target
            ):
                continue

            if target == last_migration_from.get(key):
                direct_reversals += 1
            last_migration_from[key] = current_shard
            last_migration_batch[key] = batch_index
            mappings[key] = target
            migrated_groups.add(key)
            migration_count += 1
            accepted += 1

            execution_loads[current_shard] = max(
                0.0, execution_loads[current_shard] - moved_load
            )
            execution_loads[target] += moved_load
            source_loads[current_shard] = max(
                0.0, source_loads[current_shard] - entry["outgoing"]
            )
            source_loads[target] += entry["outgoing"]

    baseline_cross = sum(
        base_shard(sender, num_shards) != base_shard(recipient, num_shards)
        for sender, recipient in transactions
    )
    final_cross = sum(
        route(sender) != route(recipient) for sender, recipient in transactions
    )
    total = max(len(transactions), 1)
    return ReplayResult(
        prefix_hex_length=prefix_hex_length,
        migration_budget=migration_budget,
        min_gain_fraction=min_gain_fraction,
        baseline_cstx_ratio=baseline_cross / total,
        cumulative_cstx_ratio=cumulative_cross / total,
        final_partition_cstx_ratio=final_cross / total,
        migrations=migration_count,
        unique_groups=len(migrated_groups),
        direct_reversals=direct_reversals,
        mean_max_source_share=sum(max_source_shares) / max(len(max_source_shares), 1),
        peak_max_source_share=max(max_source_shares, default=0.0),
    )


def print_results(results):
    header = (
        "prefix budget min_gain baseline cumulative final migrations unique reversals "
        "mean_max_source peak_source"
    )
    print(header)
    for result in results:
        print(
            f"{result.prefix_hex_length:>6} "
            f"{result.migration_budget:>6} "
            f"{result.min_gain_fraction:>8.4f} "
            f"{result.baseline_cstx_ratio:>8.4f} "
            f"{result.cumulative_cstx_ratio:>10.4f} "
            f"{result.final_partition_cstx_ratio:>7.4f} "
            f"{result.migrations:>10} "
            f"{result.unique_groups:>6} "
            f"{result.direct_reversals:>9} "
            f"{result.mean_max_source_share:>15.4f} "
            f"{result.peak_max_source_share:>11.4f}"
        )


def main():
    parser = argparse.ArgumentParser(
        description="Offline approximation of AERO-Plus migration behavior."
    )
    parser.add_argument(
        "--dataset",
        default="2000000to2999999_BlockTransaction_part6.csv",
    )
    parser.add_argument("--transactions", type=int, default=300_000)
    parser.add_argument("--batch-size", type=int, default=12_000)
    parser.add_argument("--num-shards", type=int, default=4)
    parser.add_argument("--prefix-lengths", type=int, nargs="+", default=[1, 2, 3, 4, 40])
    parser.add_argument("--migration-budgets", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--min-gain-fractions", type=float, nargs="+", default=[0.0025])
    parser.add_argument("--json-output", type=Path)
    args = parser.parse_args()

    transactions = load_transactions(args.dataset, args.transactions)
    if not transactions:
        raise ValueError("no eligible transactions were loaded")

    results = [
        replay(
            transactions,
            num_shards=args.num_shards,
            batch_size=args.batch_size,
            prefix_hex_length=prefix_length,
            migration_budget=budget,
            min_gain_fraction=min_gain_fraction,
        )
        for prefix_length in args.prefix_lengths
        for budget in args.migration_budgets
        for min_gain_fraction in args.min_gain_fractions
    ]
    print_results(results)

    if args.json_output:
        args.json_output.parent.mkdir(parents=True, exist_ok=True)
        args.json_output.write_text(
            json.dumps([asdict(result) for result in results], indent=2),
            encoding="utf-8",
        )
        print(f"Wrote {args.json_output}")


if __name__ == "__main__":
    main()
