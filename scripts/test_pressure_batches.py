import runpy
import unittest
from pathlib import Path

validate = runpy.run_path(str(Path(__file__).with_name("pressure_batches.py")))["validate"]


class Batches(unittest.TestCase):
    def setUp(self):
        self.row = ["in8", 131136, 1, [8, 1], [16]*3, [16392, 131136, 131136],
                    [[0]*5 for _ in range(4)], [[10]*5 for _ in range(9)]]

    def test_transfers(self):
        validate(self.row, "in8")
        self.row[5][0] += 1
        with self.assertRaises(ValueError):
            validate(self.row, "in8")

    def test_budget(self):
        self.row[4][0] = 128
        with self.assertRaises(ValueError):
            validate(self.row, "in8")

    def test_completion(self):
        self.row[7][8] = [9]*5
        with self.assertRaises(ValueError):
            validate(self.row, "in8")
