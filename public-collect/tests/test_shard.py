import unittest

from public_collect.shard import belongs_to_shard, item_shard


class ShardTests(unittest.TestCase):
    def test_stable(self):
        a = item_shard("elon-musk-of-tweets", 17)
        b = item_shard("elon-musk-of-tweets", 17)
        self.assertEqual(a, b)
        self.assertTrue(0 <= a < 17)

    def test_partition_covers(self):
        ids = [f"event-{i}" for i in range(200)]
        count = 7
        buckets = {i: 0 for i in range(count)}
        for item_id in ids:
            buckets[item_shard(item_id, count)] += 1
        self.assertEqual(sum(buckets.values()), 200)
        self.assertTrue(all(v > 0 for v in buckets.values()))

    def test_belongs(self):
        self.assertTrue(
            belongs_to_shard("abc", shard_index=item_shard("abc", 5), shard_count=5)
        )
        self.assertFalse(belongs_to_shard("abc", shard_index=(item_shard("abc", 5) + 1) % 5, shard_count=5))


if __name__ == "__main__":
    unittest.main()
