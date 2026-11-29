import unittest
from monitor import classify
class TestStock(unittest.TestCase):
    def test_sold(self):
        self.assertEqual(classify("JPIIJ-Lite 售罄", []), "sold_out")
    def test_available(self):
        self.assertEqual(classify("JPIIJ-Lite", [("立即购买", False)]), "in_stock")
    def test_unknown(self):
        with self.assertRaises(RuntimeError):
            classify("JPIIJ-Lite", [("立即购买", True)])
if __name__ == "__main__":
    unittest.main()
