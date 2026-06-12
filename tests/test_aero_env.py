import unittest

from supervisor.aero_env import AeroEnv


class AeroEnvActionTests(unittest.TestCase):
    def make_env(self, state):
        env = AeroEnv.__new__(AeroEnv)
        env.num_shards = 4
        env.top_k_prefixes = 16
        env.migration_budgets = (0, 1, 2, 4, 8)
        env.current_state = state
        return env

    def test_high_cstx_action_selects_ranked_migration_budget(self):
        prefixes = [
            {
                "prefix": f"{index:x}:0",
                "current_shard": index % 4,
                "best_target": (index + 1) % 4,
                "migration_gain": 10 - index,
            }
            for index in range(10)
        ]
        env = self.make_env({"u_t": 0.75, "prefixes": prefixes})

        payload = env._action_to_payload(4)

        self.assertEqual(len(payload["migrations"]), 8)
        self.assertEqual(payload["migrations"][0]["prefix"], prefixes[0]["prefix"])

    def test_moderate_action_limits_migrations_to_two(self):
        prefixes = [
            {
                "prefix": f"{index:x}:0",
                "current_shard": 0,
                "best_target": 1,
                "migration_gain": 10,
            }
            for index in range(5)
        ]
        env = self.make_env({"u_t": 0.75, "prefixes": prefixes})

        self.assertEqual(len(env._action_to_payload(2)["migrations"]), 2)

    def test_non_positive_gain_is_never_migrated(self):
        env = self.make_env(
            {
                "u_t": 0.75,
                "prefixes": [
                    {
                        "prefix": "1:0",
                        "current_shard": 0,
                        "best_target": 1,
                        "migration_gain": 0,
                    }
                ],
            }
        )

        self.assertEqual(env._action_to_payload(1), {"action": {"kind": "noop"}})

    def test_aero_plus_keeps_cstx_primary_and_rewards_tps(self):
        env = AeroEnv.__new__(AeroEnv)
        env.reward_mode = "aero_plus"
        env._reward_components = lambda _: {
            "u_t": 0.70,
            "norm_var_t": 0.20,
            "delta_u": 0.05,
            "delta_var": 0.03,
            "norm_tps_t": 0.80,
            "migration_cost_t": 0.10,
            "overload_penalty": 0.02,
        }

        reward = env._reward({})
        expected = (
            0.30 * 0.05
            + 0.15 * 0.03
            + 0.15 * 0.80
            - 0.45 * 0.70
            - 0.15 * 0.20
            - 0.08 * 0.10
            - 0.12 * 0.02
        )
        self.assertAlmostEqual(reward, expected)


if __name__ == "__main__":
    unittest.main()
