import runpy
import unittest
from pathlib import Path

mod=runpy.run_path(str(Path(__file__).with_name("coinbase_soak.py")))
event=mod["check_event"]
dist=mod["check_dist"]
sample="SPOT1 n=1 price_dp=8 size_dp=8 receive_ns=10 exchange_ns=9 "
quote=sample+"state=quote bid_e8=1000000 ask_e8=2000000 bid_size_e8=1 ask_size_e8=2 ttl_ns=1 book_age_ns=2999999999"


class AuditTests(unittest.TestCase):
    def test_event_gaps_and_duplicate_keys(self):
        self.assertEqual(event(quote,1)["state"],"quote")
        self.assertRaises(AssertionError,event,quote,2)
        self.assertRaises(AssertionError,event,quote+" n=1",1)

    def test_unavailable_cannot_carry_prices(self):
        line=sample+"state=invalid reason=Unavailable"
        event(line,1)
        self.assertRaises(AssertionError,event,line+" bid_e8=1",1)

    def test_expired_or_crossed(self):
        for a,b in [("ttl_ns=1","ttl_ns=0"),("ttl_ns=1","ttl_ns=2"),("2000000","1000000")]:
            self.assertRaises(AssertionError,event,quote.replace(a,b),1)

    def test_invalid_histograms(self):
        r=dict(n=20,min=1,p50_le=2,p95_le=4,p99_le=5,p999_le=7,max=10,overflow=0)
        self.assertEqual(dist(r,20)["maximum"],10)
        for changes in [dict(n=19),dict(p99_le=9),dict(overflow=1)]:
            self.assertRaises(AssertionError,dist,r|changes,20)


if __name__=="__main__":
    unittest.main()
