import runpy
import unittest
from pathlib import Path

read = runpy.run_path(str(Path(__file__).with_name("pressure_affinity.py")))["counters"]


class SchedulerTests(unittest.TestCase):
    def test_range(self):
        self.assertEqual(read("GUEST 0-2,5 7 8 9 0-2,5 13 10 12", {0, 1, 2, 5}),
                         {"run_ns": 6, "wait_ns": 2, "slices": 3})

    def test_changed_affinity(self):
        with self.assertRaises(ValueError):
            read("GUEST 4 0 0 0 20 1 2 3", {4})

    def test_decreasing_counter(self):
        with self.assertRaises(ValueError):
            read("GUEST 4 1 5 0 4 7 4 8", {4})
