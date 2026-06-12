import unittest

from reward.apr_reward import APRV2Reward


class APRV2RewardTests(unittest.TestCase):
    def test_lower_cstx_gives_higher_reward_from_same_previous_state(self):
        lower_reward = APRV2Reward()
        higher_reward = APRV2Reward()
        lower_reward.compute(0.80, 0.1, 0.8, 0.0, 0.0)
        higher_reward.compute(0.80, 0.1, 0.8, 0.0, 0.0)

        lower = lower_reward.compute(0.70, 0.1, 0.8, 0.0, 0.0)
        higher = higher_reward.compute(0.78, 0.1, 0.8, 0.0, 0.0)

        self.assertGreater(lower, higher)

    def test_high_cstx_activates_threshold_penalties(self):
        reward = APRV2Reward()

        value = reward.compute(0.90, 0.1, 1.0, 0.0, 0.0)
        debug = reward.get_debug_info()

        self.assertAlmostEqual(debug["soft_gap"], 0.18)
        self.assertAlmostEqual(debug["hard_gap"], 0.05)
        self.assertEqual(value, -1.0)

    def test_migration_cost_reduces_reward(self):
        no_migration = APRV2Reward()
        costly_migration = APRV2Reward()

        without_cost = no_migration.compute(0.65, 0.1, 0.8, 0.0, 0.0)
        with_cost = costly_migration.compute(0.65, 0.1, 0.8, 0.5, 0.0)

        self.assertGreater(without_cost, with_cost)

    def test_overload_reduces_reward(self):
        balanced = APRV2Reward()
        overloaded = APRV2Reward()

        without_overload = balanced.compute(0.65, 0.1, 0.8, 0.0, 0.0)
        with_overload = overloaded.compute(0.65, 0.1, 0.8, 0.0, 0.25)

        self.assertGreater(without_overload, with_overload)

    def test_reset_clears_previous_cstx(self):
        reward = APRV2Reward()
        reward.compute(0.80, 0.1, 0.8, 0.0, 0.0)
        reward.compute(0.70, 0.1, 0.8, 0.0, 0.0)
        self.assertAlmostEqual(reward.get_debug_info()["delta_u"], 0.10)

        reward.reset()
        self.assertIsNone(reward.get_debug_info()["prev_u_t"])
        reward.compute(0.60, 0.1, 0.8, 0.0, 0.0)

        self.assertEqual(reward.get_debug_info()["delta_u"], 0.0)

    def test_reward_matches_configured_formula(self):
        reward = APRV2Reward()

        value = reward.compute(0.50, 0.20, 0.80, 0.10, 0.05)

        expected = (
            -0.70 * 0.50
            - 0.40 * (0.50**2)
            - 0.08 * 0.20
            + 0.05 * 0.80
            - 0.12 * 0.10
            - 0.08 * 0.05
        )
        self.assertAlmostEqual(value, expected)

    def test_reward_is_clipped_to_unit_range(self):
        reward = APRV2Reward()

        low = reward.compute(1.0, 1.0, 0.0, 1.0, 1.0)
        reward.prev_u_t = 0.0
        high = reward.compute(0.0, 0.0, 1.0, 0.0, 0.0)

        self.assertGreaterEqual(low, -1.0)
        self.assertLessEqual(low, 1.0)
        self.assertGreaterEqual(high, -1.0)
        self.assertLessEqual(high, 1.0)


if __name__ == "__main__":
    unittest.main()
