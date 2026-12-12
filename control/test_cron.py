import sys
import unittest
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cron import next_after


class TestCronNextAfter(unittest.TestCase):
    BASE = datetime(2026, 12, 5, 10, 7, 30, tzinfo=UTC)

    def test_valid_schedules(self) -> None:
        cases = {
            "* * * * *": datetime(2026, 12, 5, 10, 8),
            "*/15 * * * *": datetime(2026, 12, 5, 10, 15),
            "0 2 * * *": datetime(2026, 12, 6, 2, 0),
            "30 9 * * 1-5": datetime(2026, 12, 7, 9, 30),  # 2026-12-05 is a Saturday
            "0 0 1 1 *": datetime(2027, 1, 1, 0, 0),
            "0 0 29 2 *": datetime(2028, 2, 29, 0, 0),
            "0 12 15 * 0": datetime(2026, 12, 6, 12, 0),  # Sunday matches before the 15th
            "5/20 10 * * 7": datetime(2026, 12, 6, 10, 5),
        }
        for expr, expected in cases.items():
            with self.subTest(expr=expr):
                self.assertEqual(next_after(expr, self.BASE), expected.replace(tzinfo=UTC))

    def test_invalid_schedules(self) -> None:
        bad_exprs = [
            "* * * *",
            "60 * * * *",
            "a * * * *",
            "*/0 * * * *",
            "0 0 31 2 *",
            "5-1 * * * *",
        ]
        for expr in bad_exprs:
            with self.subTest(expr=expr), self.assertRaises(ValueError):
                next_after(expr, self.BASE)


if __name__ == "__main__":
    unittest.main()
