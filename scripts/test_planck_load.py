import runpy
import unittest
from pathlib import Path

m = runpy.run_path(str(Path(__file__).with_name("planck_load.py")))
Relay, header, tcp, udp, total = (m[k] for k in ("Relay", "HEADER", "TCP", "UDP", "TOTAL"))
source = ("127.0.0.1", 9000)


def packet(seq, epoch=4):
    return header.pack(seq, 1, 0, 5, 0, 1, 2, 1, epoch)


class LoadTests(unittest.TestCase):
    def setUp(self):
        identity = dict(history=f"{1:016x}{2:016x}", epoch="4")
        self.r = Relay(None, "127.0.0.1:9001", "127.0.0.1:9002", identity)

    def test_identity_and_sequence(self):
        self.assertRaises(ValueError, self.r.route, packet(1, 5), source)
        self.assertRaises(ValueError, self.r.route, packet(2), source)
        self.assertEqual(self.r.route(packet(1), source), self.r.feed)
        self.assertRaises(ValueError, self.r.route, packet(1), source)

    def test_selective_loss(self):
        r = self.r
        r.next = tcp
        self.assertIsNone(r.route(packet(tcp) + b"A", source))
        self.assertEqual(r.route(packet(tcp + 1) + b"B", source), r.feed)
        self.assertIsNone(r.route(packet(tcp), r.feed))
        self.assertEqual(r.denied, [tcp + 2])
        self.assertRaises(ValueError, r.route, packet(tcp + 1), r.feed)

    def test_exact_reply(self):
        r = self.r
        r.next = udp
        data = packet(udp) + b"A"
        self.assertIsNone(r.route(data, source))
        self.assertRaises(ValueError, r.route, data, r.repair)
        self.assertEqual(r.route(packet(udp), r.feed), r.repair)
        self.assertRaises(ValueError, r.route, packet(udp) + b"B", r.repair)
        self.assertEqual(r.route(data, r.repair), r.feed)

    def test_recovery_requires_live_progress(self):
        r = self.r
        r.lost = {tcp: b"A", udp: b"B"}
        r.denied = [tcp + 2, tcp + 3, tcp + 4]
        r.requested = r.repaired = 1
        last = dict(session="1", generation="1", synchronized="true", transitions="0",
                    venue_refusal="None", rejected="0", resyncs="3", retransmit_requests="4",
                    next_expected=str(total + 1), events=str(total - 1), duplicates="0")
        history = [
            dict(last, synchronized="false", next_expected=str(tcp), events=str(tcp + 2),
                 retransmit_requests="1", resyncs="1"),
            dict(last, next_expected=str(tcp + 50), events=str(tcp + 48),
                 retransmit_requests="3", resyncs="2"),
            dict(last, next_expected=str(udp + 50), events=str(udp + 48)),
            last,
        ]
        self.assertEqual(m["recovery"](history, r), 3)
        for i in range(4):
            self.assertRaises(ValueError, m["recovery"], history[:i] + history[i + 1:], r)
        bad = dict(history[0], synchronized="true")
        self.assertRaises(ValueError, m["recovery"], [bad] + history, r)
        r.repaired = 0
        self.assertRaises(ValueError, m["recovery"], history, r)
