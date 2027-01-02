import runpy
import unittest
from pathlib import Path

validate = runpy.run_path(str(Path(__file__).with_name("pressure_dispatch.py")))["validate"]


class Dispatch(unittest.TestCase):
    def setUp(self):
        self.case = ("alt", 16, 0)
        self.row = [*self.case, 131136, 10, 8196, 4098, [0, 0],
                    [[0]*5 for _ in range(4)], [[1]*5 for _ in range(6)]]

    def test_first(self):
        validate(self.row, self.case)
        self.row[6] += 1
        with self.assertRaises(ValueError):
            validate(self.row, self.case)

    def test_poll(self):
        self.row[7][1] = 1
        with self.assertRaises(ValueError):
            validate(self.row, self.case)

    def test_clock(self):
        self.row[9][0][-1] = 2
        with self.assertRaises(ValueError):
            validate(self.row, self.case)
