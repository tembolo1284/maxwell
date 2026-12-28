"""Offline checks. No sockets or host commands."""
import runpy
import unittest
from pathlib import Path

p = runpy.run_path(str(Path(__file__).with_name("clock_probe.py")))
bounds, verdict, parse, reply = [p[k] for k in ("bounds", "verdict", "parse_time", "ntp_reply")]
MS = p["MS"]
BODY = b'{"iso":"2026-12-27T23:49:16Z","epochSeconds":"1798415356","epochMillis":"1798415356344"}'


class ClockTests(unittest.TestCase):
    def test_sign_and_processing(self):
        x = bounds(0, 20*MS, 20*MS, 632*MS, 635*MS, MS)
        self.assertEqual(x, (-633*MS, -614*MS))
        self.assertEqual(verdict(*x), "behind")
        self.assertEqual(verdict(377*MS, 400*MS), "ahead")

    def test_uncertainty(self):
        self.assertEqual(verdict(-MS, MS), "near")
        self.assertEqual(verdict(-70*MS, 5*MS), "uncertain")
        self.assertEqual(verdict(1, 0), "conflict")

    def test_steps_and_impossible_intervals(self):
        for args in [(2,1,3,1,2), (0,20*MS,10*MS,1,1), (0,5,5,8,7), (0,5,5,0,6)]:
            with self.assertRaises(ValueError):
                bounds(*args, 0)

    def test_rest_consistency(self):
        self.assertEqual(parse(BODY, "0", "DYNAMIC"), 1798415356344000000)
        for body in [BODY.replace(b"344", b"X44"), BODY.replace(b"16Z", b"17Z"), BODY + bytes(4096)]:
            with self.assertRaises(ValueError):
                parse(body, "0", "")

    def test_cache(self):
        for age, cache in [("1", ""), ("0", "HIT"), ("0", "STALE")]:
            with self.assertRaises(ValueError):
                parse(BODY, age, cache)

    def test_ntp_era_and_validation(self):
        origin = (2**64-2**31).to_bytes(8, "big")
        pkt = bytearray(48)
        pkt[:2] = bytes([36, 2])
        pkt[24:32] = origin
        pkt[32:] = (2**30).to_bytes(8, "big")*2
        self.assertEqual(reply(pkt, origin, 1), (750000001, 750000001))
        for i, v in [(0,228), (0,35), (1,0), (1,16), (24,0), (36,0), (44,0)]:
            bad = pkt.copy()
            bad[i] = v
            with self.assertRaises(ValueError):
                reply(bad, origin, 1)
        with self.assertRaises(ValueError):
            reply(pkt[:-1], origin, 1)


if __name__ == "__main__":
    unittest.main()
