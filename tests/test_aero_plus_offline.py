import unittest

from supervisor.evaluate_aero_plus_offline import (
    base_shard,
    group_key,
    replay,
)


class AeroPlusOfflineTests(unittest.TestCase):
    def test_group_key_separates_home_shards(self):
        shard_zero = "a000000000000000000000000000000000000000"
        shard_one = "a000000000000000000000000000000000000001"

        self.assertEqual(base_shard(shard_zero, 4), 0)
        self.assertEqual(base_shard(shard_one, 4), 1)
        self.assertEqual(group_key(shard_zero, 4, 1), "a:0")
        self.assertEqual(group_key(shard_one, 4, 1), "a:1")

    def test_replay_reduces_cstx_for_repeated_group_interactions(self):
        def address(prefix, shard, sequence):
            suffix = shard + 4 * sequence
            return f"{prefix}{'0' * 31}{suffix:08x}"

        transactions = []
        for batch in range(5):
            transactions.extend(
                (address("a", 0, batch * 4 + index), address("b", 1, index))
                for index in range(4)
            )
            for shard, count, prefix in (
                (0, 30, "c"),
                (1, 20, "d"),
                (2, 25, "e"),
                (3, 25, "f"),
            ):
                transactions.extend(
                    (
                        address(prefix, shard, batch * count + index),
                        address(prefix, shard, batch * count + index + 1),
                    )
                    for index in range(count)
                )

        result = replay(
            transactions,
            num_shards=4,
            batch_size=104,
            prefix_hex_length=1,
            migration_budget=1,
            min_gain_fraction=0.0,
            cooldown_batches=0,
            reversal_cooldown_batches=2,
        )

        self.assertLess(result.final_partition_cstx_ratio, result.baseline_cstx_ratio)
        self.assertGreater(result.migrations, 0)


if __name__ == "__main__":
    unittest.main()
