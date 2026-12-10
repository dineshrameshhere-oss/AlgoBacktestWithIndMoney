import json
import tempfile
import unittest
from datetime import date
from pathlib import Path
from unittest import mock

import oi_collector as oc

CHAIN = {
    "status": "success",
    "data": {
        "underlying_ltp": 24471.7,
        "expiry": "2026-12-15",
        "strikes": {"24450": {"ce": {"oi": 1, "previous_oi": 1}, "pe": {"oi": 2, "previous_oi": 2}}},
    },
}


class OiCollectorTests(unittest.TestCase):
    def test_nearest_expiry_includes_today_and_skips_past(self):
        expiries = ["2026-12-08", "2026-12-15", "2026-12-22"]
        self.assertEqual(oc.nearest_expiry(expiries, date(2026, 12, 15)), "2026-12-15")
        self.assertEqual(oc.nearest_expiry(expiries, date(2026, 12, 9)), "2026-12-15")
        self.assertIsNone(oc.nearest_expiry(expiries, date(2026, 12, 23)))

    def test_snapshot_keeps_raw_chain_and_append_writes_one_line(self):
        with mock.patch.object(oc, "get", return_value=CHAIN):
            record = oc.snapshot("tok", "2026-12-15", 10)
        self.assertEqual(record["underlying_ltp"], 24471.7)
        self.assertEqual(record["strikes"], CHAIN["data"]["strikes"])
        with tempfile.TemporaryDirectory() as tmp:
            oc.append(Path(tmp), record)
            oc.append(Path(tmp), record)
            files = list(Path(tmp).glob("*.jsonl"))
            self.assertEqual(len(files), 1)
            lines = files[0].read_text().splitlines()
            self.assertEqual(len(lines), 2)
            self.assertEqual(json.loads(lines[0])["expiry"], "2026-12-15")

    def test_token_never_in_snapshot_record(self):
        with mock.patch.object(oc, "get", return_value=CHAIN):
            record = oc.snapshot("SECRET-TOKEN", "2026-12-15", 10)
        self.assertNotIn("SECRET-TOKEN", json.dumps(record))

    def test_missing_token_exits_2(self):
        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertEqual(oc.main(["--once"]), 2)

    def test_auth_error_stops_with_2(self):
        with mock.patch.dict("os.environ", {"INDSTOCKS_TOKEN": "x"}), \
             mock.patch.object(oc, "list_expiries", side_effect=oc.AuthError("bad")):
            self.assertEqual(oc.main(["--once"]), 2)

    def test_once_writes_a_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp, \
             mock.patch.dict("os.environ", {"INDSTOCKS_TOKEN": "x"}), \
             mock.patch.object(oc, "list_expiries", return_value=["2099-01-01"]), \
             mock.patch.object(oc, "get", return_value=CHAIN):
            self.assertEqual(oc.main(["--once", "--out", tmp]), 0)
            self.assertEqual(len(list(Path(tmp).glob("*.jsonl"))), 1)


if __name__ == "__main__":
    unittest.main()
