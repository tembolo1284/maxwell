import io
import runpy
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

mod = runpy.run_path(str(Path(__file__).with_name("planck_books.py")))
HEADER = "instrument_id,order_id,side,price_ticks,remaining_quantity\n"
A = "1,17,BUY,50,7\n"
B = "1,18,BUY,50,8\n"


class BookTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "book.csv"
        self.expected = {17: (1, "BUY", 50, 7), 18: (1, "BUY", 50, 8)}

    def test_row_order_and_levels(self):
        self.path.write_text(HEADER + B + A)
        book = mod["read_book"](self.path)
        self.assertEqual(book, self.expected)
        self.assertEqual(mod["levels"](book), {(1, "BUY", 50): 15})

    def test_duplicate_or_malformed(self):
        for data in [A, HEADER + A + A, HEADER + A + "2,17,SELL,52,1\n",
                     HEADER + "1,17,BUY,50,0\n", HEADER + "1,17,BUY,50\n"]:
            self.path.write_text(data)
            self.assertRaises(ValueError, mod["read_book"], self.path)

    def test_equal_depth_different_orders(self):
        for row in [A.replace("17", "19") + B, A.replace(",7", ",6") + B.replace(",8", ",9")]:
            self.path.write_text(HEADER + row)
            self.assertRaises(ValueError, mod["compare"], self.path.parent, self.expected, "book")

    def test_missing_or_changed(self):
        for row in ["", A, B + A.replace("BUY", "SELL"), B + A.replace("50", "51"),
                    B + "2" + A[1:], B + A.replace(",7", ",6")]:
            self.path.write_text(HEADER + row)
            self.assertRaises(ValueError, mod["compare"], self.path.parent, self.expected, "book")

    def test_stale_status(self):
        for gen, state, cursor in [(1, "true", 18), (2, "false", 18), (2, "true", 17)]:
            line = f"status generation={gen} synchronized={state} next_expected={cursor}\n"
            s = SimpleNamespace(stdout=io.StringIO(line))
            self.assertRaises(RuntimeError, mod["sync"], s, 2, 4, 18, 17, 1)
