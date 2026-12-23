import base64
from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import wrapped_2026 as wrapped


class WrappedTests(unittest.TestCase):
    def test_time_and_reconciliation(self):
        rows = [
            ("2026-12-20T09:00:00-08:00", None),
            ("2026-12-25T10:00:00-08:00", None),
            ("2026-12-25T10:05:00-08:00", None),
            ("2026-12-25T10:07:00-08:00", "backdated_from_message:x"),
            ("2026-12-31T23:59:59-08:00", None),
            ("2027-01-01T00:00:00-08:00", None),
        ]
        s = wrapped.summarize(rows, wrapped.END)
        self.assertEqual((s["span"], s["gaps"], s["extras"], s["credit"]), (12, 9, 1, 1))
        self.assertEqual(sum(s["months"]), 5)
        self.assertEqual(s["missed"], 11)
        self.assertEqual(s["best"][1], 2)

    def test_no_logs_outside_recipient_or_after_undo(self):
        with closing(sqlite3.connect(":memory:")) as db:
            db.execute("CREATE TABLE events(user_id,event_type,event_id,target_event_id,"
                       "timestamp_local,timestamp_utc,note)")
            db.executemany("INSERT INTO events VALUES (?,?,?,?,?,?,?)", [
                (1, "POOP", 1, None, "good", 0, None),
                (2, "POOP", 2, None, "other", 1, None),
                (1, "POOP", 3, None, "removed", 2, None),
                (1, "UNDO", 4, 3, "undo", 3, None),
            ])
            self.assertEqual(list(wrapped.events(db, 1)), [("good", None)])

    def test_private_link(self):
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError:
            self.skipTest("Generation uses the Pi system Python")
        person = dict(path="/r/example", key="A" * 43)
        stats = {"months": [75] * 12, "days": 300}
        link = wrapped.encode_link(person, stats)
        packed = base64.urlsafe_b64decode(link.split(".")[-1] + "===")
        data = AESGCM(bytes(32)).decrypt(packed[:12], packed[12:], b"wrapped-2026")
        self.assertEqual(json.loads(data), stats)
        self.assertLessEqual(len(link), 512)

    def test_pacific_time(self):
        self.assertEqual(wrapped.DELIVERY.utcoffset(), timedelta(hours=-8))
        self.assertEqual(wrapped.DELIVERY.hour, 9)


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_recipient_guard_and_retry(self):
        dm = SimpleNamespace(recipient=SimpleNamespace(id=4), send=AsyncMock())

        async def history(**kwargs):
            yield SimpleNamespace(author=SimpleNamespace(id=1), id=100,
                                  components=[SimpleNamespace(children=[SimpleNamespace(url="own")])])
        dm.history = history
        with tempfile.TemporaryDirectory() as d, patch.object(wrapped, "HOME", Path(d)):
            with self.assertRaises(RuntimeError):
                await wrapped.deliver_one(dm, 1, 5, "own", None)
            await wrapped.deliver_one(dm, 1, 4, "own", None)
            await wrapped.deliver_one(dm, 1, 4, "own", None)
            dm.send.assert_not_awaited()
            self.assertTrue((Path(d) / "sent-4.json").exists())
