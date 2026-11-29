"""Load test verification across 10, 100, 500, and 1000 synthetic sessions."""

from __future__ import annotations

import unittest

from harness.load_test import run_tier


class TestLoadTiers(unittest.TestCase):
    def test_load_tiers_10_to_1000(self) -> None:
        for n in (10, 100, 500, 1000):
            res = run_tier(n, duration_s=10.0)
            self.assertEqual(res.duplicate_outcomes, 0)
            self.assertEqual(res.errors, 0)
            self.assertGreater(res.correlated_events, 0)
            self.assertGreater(res.assurance_events, 0)


if __name__ == "__main__":
    unittest.main()
