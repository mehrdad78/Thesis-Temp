#!/usr/bin/env python3
import socket
import json
import threading
import random

HOST = "127.0.0.1"
PORT = 5000
ENC = "utf-8"

# Tunables for the simple heuristic policy
MIN_CSTX_GAP_FOR_MIGRATION = 1.0   # require at least this gap between max and min CSTX to migrate
DEFAULT_PREFIXES = ["0xAA", "0xBB", "0xCC", "0xDD"]  # placeholder until prefix stats are provided

def pick_migration(per_shard: dict) -> dict | None:
    """
    Decide a single migration based on CSTX imbalance.
    per_shard schema: { "<sid>": {"cstx": float, "istx": float}, ... }
    Returns {"prefix": str, "from": int, "to": int} or None.
    """
    if not per_shard:
        return None

    # Collect (sid, cstx)
    items = []
    for sid_str, stats in per_shard.items():
        try:
            sid = int(sid_str)
        except ValueError:
            # Be robust to keys like "0", 0, etc.
            try:
                sid = int(float(sid_str))
            except Exception:
                continue
        cstx = float(stats.get("cstx", 0.0))
        items.append((sid, cstx))

    if not items:
        return None

    # Find source (max CSTX) and target (min CSTX)
    source_sid, source_cstx = max(items, key=lambda x: x[1])
    target_sid, target_cstx = min(items, key=lambda x: x[1])

    # Only migrate if imbalance is meaningful
    if source_sid == target_sid or (source_cstx - target_cstx) < MIN_CSTX_GAP_FOR_MIGRATION:
        return None

    # choose a random prefix from small set to explore
    prefix = random.choice(DEFAULT_PREFIXES)
    return {"prefix": prefix, "from": int(source_sid), "to": int(target_sid)}

def handle(conn, addr):
    print(f"[agent] Connected by {addr}")
    try:
        with conn.makefile("rwb", buffering=0) as fp:
            while True:
                line = fp.readline()
                if not line:
                    print("[agent] Connection closed by peer")
                    break

                # Parse state
                try:
                    msg = json.loads(line.decode(ENC).strip())
                except json.JSONDecodeError as e:
                    print("[agent] bad JSON:", e, "line:", line[:120])
                    continue

                if msg.get("type") != "state":
                    print("[agent] unknown message type:", msg.get("type"))
                    continue

                epoch = int(msg.get("epoch", 0))
                per_shard = msg.get("per_shard", {}) or {}

                mig = pick_migration(per_shard)
                if mig:
                    migrations = [mig]
                    print(f"[agent] epoch={epoch} propose migration: {mig}")
                else:
                    migrations = []
                    print(f"[agent] epoch={epoch} no migration (balanced or insufficient info)")

                action = {
                    "type": "action",
                    "epoch": epoch,
                    "migrations": migrations
                }
                out = (json.dumps(action) + "\n").encode(ENC)
                fp.write(out)
                fp.flush()
    finally:
        conn.close()

def serve():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((HOST, PORT))
        s.listen()
        print(f"[agent] listening on {HOST}:{PORT}")
        while True:
            conn, addr = s.accept()
            threading.Thread(target=handle, args=(conn, addr), daemon=True).start()

if __name__ == "__main__":
    serve()
