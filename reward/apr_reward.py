from collections import deque

import numpy as np


class APRReward:
    def __init__(
        self,
        mean_window=30,
        target_window=50,
        min_target_samples=10,
        fallback_target=0.85,
        sigma_epsilon=0.01,
        alpha=2.0,
        beta=1.5,
        gamma=1.0,
        delta=0.1,
        epsilon=0.3,
        clip_low=-3.0,
        clip_high=3.0,
    ):
        self.mean_window = mean_window
        self.target_window = target_window
        self.min_target_samples = min_target_samples
        self.fallback_target = fallback_target
        self.sigma_epsilon = sigma_epsilon
        self.alpha = alpha
        self.beta = beta
        self.gamma = gamma
        self.delta = delta
        self.epsilon = epsilon
        self.clip_low = clip_low
        self.clip_high = clip_high
        self.mean_history = deque(maxlen=mean_window)
        self.target_history = deque(maxlen=target_window)
        self._debug_info = {
            "mu": None,
            "sigma": None,
            "target": None,
            "P_t": None,
            "g_t": None,
        }

    def reset(self):
        self.mean_history.clear()
        self.target_history.clear()
        self._debug_info = {
            "mu": None,
            "sigma": None,
            "target": None,
            "P_t": None,
            "g_t": None,
        }

    def compute(self, u_t, m, o):
        u_t = float(np.clip(u_t, 0.0, 1.0))
        m = float(np.clip(m, 0.0, 1.0))
        o = max(float(o), 0.0)

        if self.mean_history:
            mean_values = np.array(self.mean_history, dtype=np.float64)
            mu = float(np.mean(mean_values))
            sigma = float(np.std(mean_values))
            p_t = (mu - u_t) / (sigma + self.sigma_epsilon)
        else:
            mu = u_t
            sigma = 0.0
            p_t = 0.0

        if len(self.target_history) < self.min_target_samples:
            target = self.fallback_target
        else:
            target = float(np.percentile(np.array(self.target_history, dtype=np.float64), 25))

        g_t = max(0.0, u_t - target)
        reward = (
            self.alpha * p_t
            - self.beta * (u_t**2)
            - self.gamma * (g_t**2)
            - self.delta * m
            - self.epsilon * o
        )
        reward = float(np.clip(reward, self.clip_low, self.clip_high))

        self._debug_info = {
            "mu": mu,
            "sigma": sigma,
            "target": target,
            "P_t": p_t,
            "g_t": g_t,
        }
        self.mean_history.append(u_t)
        self.target_history.append(u_t)
        return reward

    def get_debug_info(self):
        return dict(self._debug_info)


class APRV2Reward:
    def __init__(
        self,
        delta_u_weight=0.50,
        u_weight=0.70,
        u_squared_weight=0.40,
        soft_gap_threshold=0.72,
        soft_gap_weight=0.80,
        hard_gap_threshold=0.85,
        hard_gap_weight=0.50,
        variance_weight=0.08,
        tps_weight=0.05,
        migration_weight=0.12,
        overload_weight=0.08,
        clip_low=-1.0,
        clip_high=1.0,
    ):
        self.delta_u_weight = delta_u_weight
        self.u_weight = u_weight
        self.u_squared_weight = u_squared_weight
        self.soft_gap_threshold = soft_gap_threshold
        self.soft_gap_weight = soft_gap_weight
        self.hard_gap_threshold = hard_gap_threshold
        self.hard_gap_weight = hard_gap_weight
        self.variance_weight = variance_weight
        self.tps_weight = tps_weight
        self.migration_weight = migration_weight
        self.overload_weight = overload_weight
        self.clip_low = clip_low
        self.clip_high = clip_high
        self.prev_u_t = None
        self._debug_info = self._empty_debug_info()

    def _empty_debug_info(self):
        return {
            "prev_u_t": None,
            "delta_u": None,
            "soft_gap": None,
            "hard_gap": None,
            "reward_unclipped": None,
        }

    def reset(self):
        self.prev_u_t = None
        self._debug_info = self._empty_debug_info()

    def compute(self, u_t, norm_var_t, norm_tps_t, m, o):
        u_t = float(np.clip(u_t, 0.0, 1.0))
        norm_var_t = float(np.clip(norm_var_t, 0.0, 1.0))
        norm_tps_t = float(np.clip(norm_tps_t, 0.0, 1.0))
        m = float(np.clip(m, 0.0, 1.0))
        o = max(float(o), 0.0)

        prev_u_t = self.prev_u_t
        delta_u = 0.0 if prev_u_t is None else float(prev_u_t - u_t)
        soft_gap = max(0.0, u_t - self.soft_gap_threshold)
        hard_gap = max(0.0, u_t - self.hard_gap_threshold)
        reward_unclipped = (
            self.delta_u_weight * delta_u
            - self.u_weight * u_t
            - self.u_squared_weight * (u_t**2)
            - self.soft_gap_weight * soft_gap
            - self.hard_gap_weight * hard_gap
            - self.variance_weight * norm_var_t
            + self.tps_weight * norm_tps_t
            - self.migration_weight * m
            - self.overload_weight * o
        )
        reward = float(np.clip(reward_unclipped, self.clip_low, self.clip_high))

        self._debug_info = {
            "prev_u_t": prev_u_t,
            "delta_u": delta_u,
            "soft_gap": soft_gap,
            "hard_gap": hard_gap,
            "reward_unclipped": reward_unclipped,
        }
        self.prev_u_t = u_t
        return reward

    def get_debug_info(self):
        return dict(self._debug_info)
