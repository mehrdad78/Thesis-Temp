import argparse
import csv
import glob
import json
import os
import re

import pandas as pd


def latest_run(root):
    runs = sorted(glob.glob(os.path.join(root, "run-*")), key=os.path.getmtime)
    if not runs:
        raise FileNotFoundError(f"No run-* directories under {root}")
    return runs[-1]


def read_csv(path):
    if not os.path.exists(path):
        return None
    return pd.read_csv(path)


def read_json(path):
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def read_final_metrics_record(path):
    if not os.path.exists(path):
        return None
    with open(path, newline="", encoding="utf-8") as handle:
        for row in csv.reader(handle):
            if row and row[0] == "final_metrics" and len(row) >= 5:
                return {
                    "tps": float(row[1]),
                    "latency": float(row[2]),
                    "cstx_ratio": float(row[3]),
                    "tx_count": float(row[4]),
                }
    return None


def project_root():
    return os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


def summarize_pbft_logs(log_dir):
    if not os.path.isdir(log_dir):
        return None
    summary = {}
    for path in glob.glob(os.path.join(log_dir, "S*", "N*.log")):
        match = re.search(r"S(\d+)[\\/]+N(\d+)\.log$", path)
        if not match:
            continue
        shard = int(match.group(1))
        node = int(match.group(2))
        stats = summary.setdefault(shard, {
            "commit_quorum": 0,
            "block_reports": 0,
            "view_changes": 0,
            "proposals": 0,
            "incorrect_tx": 0,
            "migration_updates": 0,
            "nodes_seen": set(),
        })
        stats["nodes_seen"].add(node)
        with open(path, "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if "has received 2f + 1 commits" in line:
                    stats["commit_quorum"] += 1
                if "sended excuted txs" in line:
                    stats["block_reports"] += 1
                if "View change message is broadcasted" in line:
                    stats["view_changes"] += 1
                if "get sequenceLock locked, now trying to propose" in line:
                    stats["proposals"] += 1
                if "incorrect tx" in line:
                    stats["incorrect_tx"] += 1
                if "AERO migration prefix mappings" in line:
                    stats["migration_updates"] += 1
    for stats in summary.values():
        stats["nodes_seen"] = len(stats["nodes_seen"])
    return summary


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run_dir", default=None)
    parser.add_argument("--root", default=os.path.dirname(os.path.abspath(__file__)))
    parser.add_argument("--log_dir", default=os.path.join(project_root(), "expTest", "log"))
    args = parser.parse_args()

    run_dir = args.run_dir or latest_run(args.root)
    metrics = read_csv(os.path.join(run_dir, "metrics.csv"))
    shard_stats = read_csv(os.path.join(run_dir, "epoch_shard_stats.csv"))
    tx_matrix = read_csv(os.path.join(run_dir, "tx_matrix_epoch.csv"))
    final_metrics = read_csv(os.path.join(run_dir, "final_metrics.csv"))
    final_record = read_final_metrics_record(os.path.join(run_dir, "final_metrics.csv"))
    injection = read_csv(os.path.join(run_dir, "injection_assignment.csv"))
    migrations = read_csv(os.path.join(run_dir, "migrations.csv"))
    run_config = read_json(os.path.join(run_dir, "run_config.json"))
    pbft_summary = summarize_pbft_logs(args.log_dir)

    print(f"Run: {run_dir}")
    if run_config:
        print("run_config:")
        keys = [
            "shards",
            "nodes_per_shard",
            "block_size",
            "inject_speed",
            "total_data_size",
            "aero_blocks_per_shard_epoch",
            "dataset_file",
        ]
        print(" ".join(f"{k}={run_config.get(k)}" for k in keys))

        # Run identity metadata
        print("run identity:")
        identity_keys = [
            "experiment_profile", "git_commit", "git_dirty", "reward_mode",
            "ppo_seed", "checkpoint_path", "checkpoint_sha256", "noop_only",
            "aero_max_pending_migrations",
            "aero_min_migration_gain_fraction",
            "aero_fast_drain_enabled",
        ]
        for k in identity_keys:
            v = run_config.get(k)
            if v is not None:
                sha_preview = (v[:16] + "...") if k == "checkpoint_sha256" and len(str(v)) > 16 else v
                print(f"  {k}: {sha_preview}")
        go_args = run_config.get("go_launch_args")
        if go_args:
            print(f"  go_launch_args: {' '.join(str(a) for a in go_args)}")

    if metrics is not None and not metrics.empty:
        nonzero = metrics[metrics["total_tx"] > 0]
        workload = nonzero[nonzero["total_tx"] >= 500]
        metric_workload = workload
        if "phase" in nonzero.columns:
            phase = nonzero["phase"].astype(str).str.lower().str.strip()
            metric_workload = nonzero[(phase == "workload") & (nonzero["total_tx"] >= 500)]
        nonzero_spikes = nonzero[nonzero["u_t"] >= 0.999999]
        workload_spikes = workload[workload["u_t"] >= 0.999999]
        metric_workload_spikes = metric_workload[metric_workload["u_t"] >= 0.999999]
        print(f"metrics rows: {len(metrics)} ({len(nonzero)} nonzero)")
        print(f"u_t min/mean/max: {metrics['u_t'].min():.4f} / {metrics['u_t'].mean():.4f} / {metrics['u_t'].max():.4f}")
        print(
            f"u_t=1.0 spikes: {len(nonzero_spikes)} nonzero, "
            f"{len(workload_spikes)} workload-active(total_tx>=500), "
            f"{len(metric_workload_spikes)} metric-workload"
        )
        print(f"norm_var_t unique sample: {sorted(metrics['norm_var_t'].dropna().unique().tolist())[:8]}")
        print(f"migration_cost max: {metrics['migration_cost'].max():.4f}")

    assigned_shards = []
    if injection is not None and not injection.empty:
        assigned = injection.groupby("shard")["assigned_tx"].sum()
        assigned_shards = sorted(assigned[assigned > 0].index.astype(int).tolist())
        print(f"injection assigned source shards: {assigned_shards}")
        print("injection assigned tx by shard:")
        print(assigned.to_string())

    active_shards = []
    if shard_stats is not None and not shard_stats.empty:
        active = shard_stats[shard_stats["block_count"] > 0]
        active_shards = sorted(active["shard"].unique().tolist())
        print(f"active shards by block_count: {active_shards}")
        print("block reports by shard:")
        print(shard_stats.groupby("shard")["block_count"].sum().to_string())

    if tx_matrix is not None and not tx_matrix.empty:
        print(f"tx_matrix source shards: {sorted(tx_matrix['src'].unique().tolist())}")
        print(f"tx_matrix destination shards: {sorted(tx_matrix['dst'].unique().tolist())}")

    if final_metrics is not None:
        print("final_metrics:")
        print(final_metrics.to_string(index=False, header=False))
    if final_record is not None:
        print(f"completed transaction count: {final_record['tx_count']:.0f}")

    if migrations is not None:
        print(f"migrations rows: {len(migrations)}")

    healthy_pbft_shards = []
    incorrect_tx_count = 0
    if pbft_summary:
        print("pbft log summary by shard:")
        print("shard nodes proposals commit_quorum block_reports view_changes migration_updates incorrect_tx")
        for shard in sorted(pbft_summary):
            stats = pbft_summary[shard]
            if stats["block_reports"] > 0:
                healthy_pbft_shards.append(shard)
            incorrect_tx_count += stats["incorrect_tx"]
            print(
                f"{shard} {stats['nodes_seen']} {stats['proposals']} "
                f"{stats['commit_quorum']} {stats['block_reports']} {stats['view_changes']} "
                f"{stats['migration_updates']} {stats['incorrect_tx']}"
            )

    ok = True
    if metrics is None or len(metrics[metrics["total_tx"] > 0]) < 50:
        print("WARN: fewer than 50 nonzero AERO metric rows")
        ok = False
    if final_record is None:
        print("WARN: final_metrics row is missing")
        ok = False
    elif run_config and final_record["tx_count"] != float(run_config.get("total_data_size", 0)):
        print(
            "WARN: incomplete final_metrics row: "
            f"tx_count={final_record['tx_count']:.0f}, "
            f"expected={float(run_config.get('total_data_size', 0)):.0f}"
        )
        ok = False
    if shard_stats is None or len(active_shards) < 2:
        print("WARN: fewer than 2 active source shards in epoch_shard_stats")
        ok = False
    if injection is None or len(assigned_shards) < 2:
        print("WARN: fewer than 2 source shards received assigned transactions before injection")
        ok = False
    if assigned_shards and active_shards and set(active_shards) != set(assigned_shards):
        print(f"WARN: injection assigned shards {assigned_shards}, but committed block reports came from {active_shards}")
        ok = False
    if metrics is not None and metrics["migration_cost"].max() > 1.0:
        print("WARN: migration_cost exceeded 1.0")
        ok = False
    if metrics is not None and ((metrics["u_t"] < 0).any() or (metrics["u_t"] > 1).any()):
        print("WARN: u_t outside [0, 1]")
        ok = False
    if pbft_summary and run_config:
        expected = set(range(int(run_config.get("shards", 0))))
        if set(healthy_pbft_shards) != expected:
            print(f"WARN: PBFT block reports came from shards {healthy_pbft_shards}, expected {sorted(expected)}")
            ok = False
    if incorrect_tx_count > 0:
        print(f"WARN: PBFT logs contain {incorrect_tx_count} incorrect tx messages")
        ok = False

    if run_config:
        commit = run_config.get("git_commit", "")
        if not commit or commit == "unknown":
            print("WARN: git_commit missing or unknown in run_config.json — run was not captured from a known commit")
            ok = False
        if run_config.get("git_dirty") is True:
            print("WARN: git_dirty=true — working tree was modified at run time; results may not be reproducible")
            # This is a warning only, not a hard failure
    else:
        print("WARN: run_config.json missing — cannot verify run identity")
        ok = False

    print("status:", "OK for plotting" if ok else "NOT ready for thesis plots")


if __name__ == "__main__":
    main()
