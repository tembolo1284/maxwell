import json
import unittest
from pressure_ring import compare, parse


def sample(wall=100, a=40, b=50):
    times = [[1, 2, 3, t, 100] for t in (4, 4, a, b, 4, 4)]
    return ["ab", 8, 0, 131136, wall, 16392, 16392, [0, 0], [[1]*5]*4, times]


class RingTests(unittest.TestCase):
    def test_placement(self):
        log = "RING_SLOTS [0, 2, 2]\nDISPATCH " + json.dumps(sample())
        self.assertEqual(parse(log, "readers", "ab", 8)[1], sample())
        for mode in ("all", "input", "std"):
            with self.assertRaises(ValueError):
                parse(log, mode, "ab", 8)

    def test_duplicate(self):
        log = "RING_SLOTS [0, 0, 0]\nDISPATCH " + json.dumps(sample()) + "\n"
        with self.assertRaises(ValueError):
            parse(log + log, "std", "ab", 8)

    def test_joint_win(self):
        self.assertEqual(compare(sample(80, 45, 30), sample()), (1.25, 45, True))
        self.assertFalse(compare(sample(80, 51, 30), sample())[2])
        self.assertFalse(compare(sample(100, 40, 30), sample())[2])
        with self.assertRaises(ValueError):
            compare(["alt", *sample()[1:]], sample())
