import unittest

from sniperbot.backtest import _safe_identifier
from sniperbot.deploy_parser import b58decode, borsh_strings
from sniperbot.model import FEATURE_COLUMNS, assert_feature_contract


class CoreTests(unittest.TestCase):
    def test_base58_known_values(self):
        self.assertEqual(b58decode("1"), b"\x00")
        self.assertEqual(b58decode("2"), b"\x01")

    def test_borsh_metadata_strings(self):
        values = ["Token Name", "TKN", "https://example.test/meta.json"]
        payload = b"12345678"
        for value in values:
            encoded = value.encode()
            payload += len(encoded).to_bytes(4, "little") + encoded
        self.assertEqual(borsh_strings(payload), tuple(values))

    def test_feature_contract(self):
        assert_feature_contract(set(FEATURE_COLUMNS))
        with self.assertRaises(ValueError):
            assert_feature_contract(set(FEATURE_COLUMNS) - {FEATURE_COLUMNS[0]})
        with self.assertRaises(ValueError):
            assert_feature_contract(set(FEATURE_COLUMNS) | {"future_mcap"})

    def test_sql_identifier_guard(self):
        self.assertEqual(_safe_identifier("block_slot"), "block_slot")
        with self.assertRaises(ValueError):
            _safe_identifier("block_slot; drop table")


if __name__ == "__main__":
    unittest.main()

