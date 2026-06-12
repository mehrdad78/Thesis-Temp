import json
import os
import socket
import sys
import threading
import time

import gymnasium as gym
import numpy as np
from gymnasium import spaces

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from reward.apr_reward import APRReward, APRV2Reward


VALID_REWARD_MODES = {
    "apr",
    "apr_v2",
    "baseline",
    "thesis",
    "targeted",
    "cstx_strict",
    "balance",
    "conservative",
    "throughput",
    "cstx_guard",
    "cstx_minimize",
    "aero_plus",
    "constrained",  # thesis-objective reward: maximize TPS, penalize CSTX level
}


class AeroEnv(gym.Env):
    metadata = {"render_modes": []}

    def __init__(
        self,
        host="127.0.0.1",
        port=5000,
        num_shards=4,
        top_k_prefixes=16,
        max_epochs=1000,
        reward_mode="aero_plus",
    ):
        super().__init__()
        self.host = host
        self.port = port
        self.num_shards = num_shards
        self.top_k_prefixes = top_k_prefixes
        self.max_epochs = max_epochs
        self.reward_mode = reward_mode.lower().strip()
        if self.reward_mode not in VALID_REWARD_MODES:
            raise ValueError(f"unknown reward_mode={reward_mode!r}; expected one of {sorted(VALID_REWARD_MODES)}")

        # [u_t, norm_var_t, norm_tps, shard_load_share * S, prefix_features * K]
        # prefix_features = [present, current_shard_norm, cstx_share, istx_share,
        #                    total_share, prev_cstx_share, gain_share, gain_ratio,
        #                    best_target_norm, projected_target_load_share]
        self.prefix_feature_size = 10
        obs_size = 3 + num_shards + top_k_prefixes * self.prefix_feature_size
        self.observation_space = spaces.Box(low=0.0, high=1.0, shape=(obs_size,), dtype=np.float32)

        # Migration intensity: 0 = NOOP, then top 1, 2, 4, or 8 candidates.
        # Candidate ordering and target selection are validated by the Go supervisor.
        self.migration_budgets = (0, 1, 2, 4, 8)
        self.action_space = spaces.Discrete(len(self.migration_budgets))

        self.sock = None
        self.conn = None
        self.reader = None
        self.epoch = 0
        self.current_obs = np.zeros(obs_size, dtype=np.float32)
        self.current_state = None
        self.prev_u_t = None
        self.prev_norm_var_t = None
        self.max_tps_seen = 1.0
        self.apr_reward = APRReward()
        self.apr_v2_reward = APRV2Reward()
        self.apr_debug_info = self.apr_reward.get_debug_info()
        self.apr_v2_debug_info = self.apr_v2_reward.get_debug_info()

        self._ready = threading.Event()
        t = threading.Thread(target=self._start_server, daemon=True)
        t.start()
        print(f"[env] AERO environment listening on {self.host}:{self.port}")

    def _start_server(self):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        s.bind((self.host, self.port))
        s.listen(1)
        self.sock = s
        self.conn, _ = s.accept()
        self.reader = self.conn.makefile("rb")
        self._ready.set()
        print("[env] Supervisor connected")

    def _recv_state(self):
        if not self._ready.wait(timeout=120):
            print("[env] supervisor did not connect before timeout")
            return None
        if not self.reader:
            return None
        try:
            line = self.reader.readline()
            if not line:
                print("[env] connection closed by supervisor")
                return None
            msg = json.loads(line.decode("utf-8").strip())
            if msg.get("type") == "done":
                return None
            if msg.get("type") != "state":
                print(f"[env] unexpected message type: {msg.get('type')}")
                return None
            return msg
        except (ConnectionResetError, OSError) as e:
            print(f"[env] connection error: {e}")
            self.conn = None
            self.reader = None
            return None
        except json.JSONDecodeError as e:
            print(f"[env] bad JSON message: {e}")
            return None

    def _send_action(self, action_payload):
        if not self.conn:
            return
        payload = {"type": "action", "epoch": self.epoch, **action_payload}
        out = (json.dumps(payload) + "\n").encode("utf-8")
        self.conn.sendall(out)

    def _validate_state_shards(self, state):
        state_shards = state.get("num_shards")
        if state_shards is None:
            return
        state_shards = int(state_shards)
        if state_shards != self.num_shards:
            raise ValueError(
                f"AERO state reports num_shards={state_shards}, but AeroEnv was configured with "
                f"num_shards={self.num_shards}. Restart PPO with --num-shards {state_shards}."
            )

    def _state_to_obs(self, state):
        self._validate_state_shards(state)
        total_tx = max(float(state.get("total_tx", state.get("tps_t", 0.0))), 1.0)
        u_t = float(state.get("u_t", 0.0))
        norm_var_t = float(state.get("norm_var_t", 0.0))
        tps_t = float(state.get("tps_t", 0.0))
        self.max_tps_seen = max(self.max_tps_seen, tps_t)
        norm_tps = min(tps_t / max(self.max_tps_seen, 1.0), 1.0)

        obs = [np.clip(u_t, 0.0, 1.0), np.clip(norm_var_t, 0.0, 1.0), np.clip(norm_tps, 0.0, 1.0)]

        per = state.get("per_shard", {}) or {}
        shard_loads = []
        for sid in range(self.num_shards):
            shard = per.get(str(sid), {}) or {}
            shard_loads.append(float(shard.get("source_load", shard.get("load", 0.0))))
        load_total = max(sum(shard_loads), 1.0)
        obs.extend([np.clip(load / load_total, 0.0, 1.0) for load in shard_loads])

        prefixes = list(state.get("prefixes", []) or [])[: self.top_k_prefixes]
        for idx in range(self.top_k_prefixes):
            if idx >= len(prefixes):
                obs.extend([0.0] * self.prefix_feature_size)
                continue
            p = prefixes[idx]
            current_shard = float(p.get("current_shard", 0.0))
            best_target = float(p.get("best_target", current_shard))
            denom = max(self.num_shards - 1, 1)
            obs.extend(
                [
                    1.0,
                    np.clip(current_shard / denom, 0.0, 1.0),
                    np.clip(float(p.get("cstx", 0.0)) / total_tx, 0.0, 1.0),
                    np.clip(float(p.get("istx", 0.0)) / total_tx, 0.0, 1.0),
                    np.clip(float(p.get("total", 0.0)) / total_tx, 0.0, 1.0),
                    np.clip(float(p.get("prev_cstx", 0.0)) / total_tx, 0.0, 1.0),
                    np.clip(float(p.get("migration_gain", 0.0)) / total_tx, 0.0, 1.0),
                    np.clip(float(p.get("gain_ratio", 0.0)), 0.0, 1.0),
                    np.clip(best_target / denom, 0.0, 1.0),
                    np.clip(float(p.get("target_load", 0.0)), 0.0, 1.0),
                ]
            )
        return np.array(obs, dtype=np.float32)

    def _migration_limit(self):
        u_t = float((self.current_state or {}).get("u_t", 0.0))
        if u_t >= 0.70:
            return 8
        if u_t >= 0.60:
            return 4
        return 2

    def _migration_for_prefix(self, prefixes, prefix_index):
        prefix = prefixes[prefix_index]
        prefix_id = str(prefix.get("prefix", "")).strip()
        if not prefix_id:
            return None

        current_shard = int(prefix.get("current_shard", -1))
        target_shard = int(prefix.get("best_target", current_shard))
        if current_shard < 0 or not (0 <= target_shard < self.num_shards):
            return None
        if current_shard == target_shard:
            return None
        if float(prefix.get("migration_gain", 0.0)) <= 0.0:
            return None
        return {"prefix": prefix_id, "from": current_shard, "to": target_shard}

    def _action_to_payload(self, action):
        action = int(action)
        prefixes = list((self.current_state or {}).get("prefixes", []) or [])[: self.top_k_prefixes]
        if action <= 0 or action >= len(self.migration_budgets) or not prefixes:
            return {"action": {"kind": "noop"}}

        migration_limit = min(self.migration_budgets[action], self._migration_limit())

        migrations = []
        seen_prefixes = set()
        for prefix_index in range(len(prefixes)):
            migration = self._migration_for_prefix(prefixes, prefix_index)
            if migration is None or migration["prefix"] in seen_prefixes:
                continue
            migrations.append(migration)
            seen_prefixes.add(migration["prefix"])
            if len(migrations) >= migration_limit:
                break

        if not migrations:
            return {"action": {"kind": "noop"}}
        return {"migrations": migrations}

    def _reward_components(self, next_state):
        u_t = float(next_state.get("u_t", 0.0))
        norm_var_t = float(next_state.get("norm_var_t", 0.0))
        prev_u = u_t if self.prev_u_t is None else self.prev_u_t
        prev_var = norm_var_t if self.prev_norm_var_t is None else self.prev_norm_var_t
        tps_t = float(next_state.get("tps_t", 0.0))
        self.max_tps_seen = max(self.max_tps_seen, tps_t)
        norm_tps_t = float(np.clip(tps_t / max(self.max_tps_seen, 1.0), 0.0, 1.0))
        migration_cost_t = float(np.clip(float(next_state.get("migration_cost_t", 0.0)), 0.0, 1.0))

        per = next_state.get("per_shard", {}) or {}
        loads = [
            float(
                (per.get(str(i), {}) or {}).get(
                    "source_load",
                    (per.get(str(i), {}) or {}).get("load", 0.0),
                )
            )
            for i in range(self.num_shards)
        ]
        load_total = max(sum(loads), 1.0)
        max_share = max(loads) / load_total if loads else 0.0
        overload_penalty = max(0.0, max_share - (1.25 / max(self.num_shards, 1)))
        cstx_target_gap = max(0.0, u_t - 0.80)
        cstx_guard_gap = max(0.0, u_t - 0.65)
        cstx_spike_gap = max(0.0, u_t - 0.90)
        cstx_high_gap = max(0.0, u_t - 0.75)
        cstx_very_high_gap = max(0.0, u_t - 0.85)
        cstx_extreme_gap = max(0.0, u_t - 0.95)

        return {
            "u_t": u_t,
            "norm_var_t": norm_var_t,
            "delta_u": prev_u - u_t,
            "delta_var": prev_var - norm_var_t,
            "norm_tps_t": norm_tps_t,
            "migration_cost_t": migration_cost_t,
            "overload_penalty": overload_penalty,
            "cstx_target_bonus": 0.80 - u_t,
            "cstx_target_gap": cstx_target_gap,
            "cstx_guard_gap": cstx_guard_gap,
            "cstx_spike_gap": cstx_spike_gap,
            "cstx_high_gap": cstx_high_gap,
            "cstx_very_high_gap": cstx_very_high_gap,
            "cstx_extreme_gap": cstx_extreme_gap,
            "cstx_squared": u_t * u_t,
        }

    def _reward(self, next_state):
        c = self._reward_components(next_state)
        u_t = c["u_t"]
        norm_var_t = c["norm_var_t"]

        if self.reward_mode == "apr":
            reward = self.apr_reward.compute(u_t, c["migration_cost_t"], c["overload_penalty"])
            self.apr_debug_info = self.apr_reward.get_debug_info()
            return reward
        elif self.reward_mode == "apr_v2":
            reward = self.apr_v2_reward.compute(
                u_t,
                norm_var_t,
                c["norm_tps_t"],
                c["migration_cost_t"],
                c["overload_penalty"],
            )
            self.apr_v2_debug_info = self.apr_v2_reward.get_debug_info()
            return reward
        elif self.reward_mode == "baseline":
            reward = -(0.6 * u_t + 0.4 * norm_var_t)
        elif self.reward_mode == "thesis":
            reward = (
                0.45 * c["delta_u"]
                + 0.25 * c["delta_var"]
                + 0.15 * c["norm_tps_t"]
                - 0.10 * c["migration_cost_t"]
                - 0.05 * c["overload_penalty"]
            )
        elif self.reward_mode == "targeted":
            reward = (
                0.35 * c["delta_u"]
                + 0.30 * c["cstx_target_bonus"]
                + 0.20 * c["delta_var"]
                + 0.10 * c["norm_tps_t"]
                - 0.10 * c["migration_cost_t"]
                - 0.05 * c["overload_penalty"]
            )
        elif self.reward_mode == "cstx_strict":
            reward = (
                0.55 * c["delta_u"]
                - 0.30 * c["cstx_target_gap"]
                - 0.10 * norm_var_t
                - 0.05 * c["migration_cost_t"]
            )
        elif self.reward_mode == "balance":
            reward = (
                0.30 * c["delta_u"]
                + 0.35 * c["delta_var"]
                - 0.20 * norm_var_t
                + 0.10 * c["norm_tps_t"]
                - 0.10 * c["overload_penalty"]
                - 0.05 * c["migration_cost_t"]
            )
        elif self.reward_mode == "conservative":
            reward = (
                0.40 * c["delta_u"]
                + 0.25 * c["delta_var"]
                + 0.10 * c["norm_tps_t"]
                - 0.25 * c["migration_cost_t"]
                - 0.10 * c["overload_penalty"]
            )
        elif self.reward_mode == "throughput":
            reward = (
                0.30 * c["delta_u"]
                + 0.20 * c["delta_var"]
                + 0.30 * c["norm_tps_t"]
                - 0.15 * u_t
                - 0.10 * c["migration_cost_t"]
                - 0.05 * c["overload_penalty"]
            )
        elif self.reward_mode == "cstx_guard":
            reward = (
                0.30 * c["delta_u"]
                + 0.15 * c["delta_var"]
                + 0.10 * c["norm_tps_t"]
                - 0.35 * u_t
                - 0.35 * c["cstx_guard_gap"]
                - 0.25 * c["cstx_spike_gap"]
                - 0.10 * c["migration_cost_t"]
                - 0.05 * c["overload_penalty"]
            )
        elif self.reward_mode == "cstx_minimize":
            reward = (
                0.45 * c["delta_u"]
                + 0.15 * c["delta_var"]
                + 0.08 * c["norm_tps_t"]
                - 0.75 * u_t
                - 0.45 * c["cstx_squared"]
                - 0.80 * c["cstx_high_gap"]
                - 0.50 * c["cstx_very_high_gap"]
                - 0.25 * c["cstx_extreme_gap"]
                - 0.08 * norm_var_t
                - 0.03 * c["migration_cost_t"]
                - 0.05 * c["overload_penalty"]
            )
        elif self.reward_mode == "aero_plus":
            reward = (
                0.30 * c["delta_u"]
                + 0.15 * c["delta_var"]
                + 0.15 * c["norm_tps_t"]
                - 0.45 * u_t
                - 0.15 * norm_var_t
                - 0.08 * c["migration_cost_t"]
                - 0.12 * c["overload_penalty"]
            )
        elif self.reward_mode == "constrained":
            # Thesis-objective reward:
            #   Primary:   maximize TPS  (τ_t)
            #   Primary:   minimize absolute CSTX level  (u_t, u_t²)
            #   Barrier:   hard penalty above 75% CSTX
            #   Secondary: penalize migration cost ONLY when CSTX is already low
            #              (allow free migration when u_t is high)
            # No Δu term: avoids rewarding transient CSTX dips.
            cost_penalty = c["migration_cost_t"] if u_t < 0.65 else 0.0
            reward = (
                0.50 * c["norm_tps_t"]
                - 0.60 * u_t
                - 0.30 * c["cstx_squared"]
                - 0.40 * c["cstx_high_gap"]    # max(0, u_t - 0.75)
                - 0.10 * cost_penalty
                - 0.10 * c["overload_penalty"]
            )
        else:
            raise ValueError(f"unhandled reward_mode={self.reward_mode!r}")
        return float(np.clip(reward, -1.0, 1.0))

    def reset(self, *, seed=None, options=None):
        super().reset(seed=seed)
        self.epoch = 0
        self.prev_u_t = None
        self.prev_norm_var_t = None
        self.max_tps_seen = 1.0
        self.apr_reward.reset()
        self.apr_v2_reward.reset()
        self.apr_debug_info = self.apr_reward.get_debug_info()
        self.apr_v2_debug_info = self.apr_v2_reward.get_debug_info()
        self.current_obs = np.zeros(self.observation_space.shape, dtype=np.float32)
        state = self._recv_state()
        if state:
            self._validate_state_shards(state)
            self.current_state = state
            self.current_obs = self._state_to_obs(state)
            self.prev_u_t = float(state.get("u_t", 0.0))
            self.prev_norm_var_t = float(state.get("norm_var_t", 0.0))
        return self.current_obs, {}

    def step(self, action):
        self._send_action(self._action_to_payload(action))
        self.epoch += 1
        if self.epoch >= self.max_epochs:
            return self.current_obs, 0.0, True, False, {}

        next_state = self._recv_state()
        if not next_state:
            return self.current_obs, 0.0, True, True, {}

        self._validate_state_shards(next_state)
        reward = self._reward(next_state)
        self.current_state = next_state
        self.current_obs = self._state_to_obs(next_state)
        self.prev_u_t = float(next_state.get("u_t", 0.0))
        self.prev_norm_var_t = float(next_state.get("norm_var_t", 0.0))

        info = {
            "u_t": self.prev_u_t,
            "norm_var_t": self.prev_norm_var_t,
            "tps_t": float(next_state.get("tps_t", 0.0)),
            "reward": reward,
        }
        if self.reward_mode == "apr":
            for key, value in self.apr_debug_info.items():
                info[f"apr_{key}"] = value
        elif self.reward_mode == "apr_v2":
            for key, value in self.apr_v2_debug_info.items():
                info[f"apr_{key}"] = value
        return self.current_obs, reward, False, False, info

    def close(self):
        if self.reader:
            self.reader.close()
        if self.conn:
            self.conn.close()
        if self.sock:
            self.sock.close()
        time.sleep(0.05)
