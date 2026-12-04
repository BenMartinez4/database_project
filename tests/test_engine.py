# Unit and integration tests for KVEngine persistence and CLI behavior
# bm0842

import tempfile
import time
import unittest
from io import StringIO
from pathlib import Path

from kvstore.cli import run_cli
from kvstore.engine import KVEngine


class TestKVEngine(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp_dir = tempfile.TemporaryDirectory()
        self.db_file = Path(self._tmp_dir.name) / "data.db"

    def tearDown(self) -> None:
        self._tmp_dir.cleanup()

    def test_strings_counters_and_persistence(self) -> None:
        engine = KVEngine(str(self.db_file))

        self.assertEqual(engine.execute(["PING"]), "PONG")
        self.assertEqual(engine.execute(["SET", "greeting", "hello"]), "OK")
        self.assertEqual(engine.execute(["GET", "greeting"]), "hello")
        self.assertEqual(engine.execute(["GET", "missing_key"]), "")
        self.assertEqual(engine.execute(["EXISTS", "greeting"]), "1")

        self.assertEqual(engine.execute(["INCR", "visits"]), "1")
        self.assertEqual(engine.execute(["INCR", "visits"]), "2")
        self.assertEqual(engine.execute(["DECR", "visits"]), "1")
        self.assertEqual(engine.execute(["GET", "visits"]), "1")

        reloaded = KVEngine(str(self.db_file))
        self.assertEqual(reloaded.execute(["GET", "greeting"]), "hello")
        self.assertEqual(reloaded.execute(["GET", "visits"]), "1")
        self.assertEqual(reloaded.execute(["DEL", "greeting", "visits"]), "2")
        self.assertEqual(reloaded.execute(["EXISTS", "greeting"]), "0")

    def test_mset_mget_and_flushdb(self) -> None:
        engine = KVEngine(str(self.db_file))

        self.assertEqual(engine.execute(["MSET", "a", "1", "b", "2"]), "OK")
        self.assertEqual(engine.execute(["MGET", "a", "missing", "b"]), "1\n\n2")

        self.assertEqual(engine.execute(["FLUSHDB"]), "OK")
        self.assertEqual(engine.execute(["GET", "a"]), "")
        self.assertEqual(engine.execute(["EXISTS", "a"]), "0")
        self.assertEqual(engine.execute(["EXISTS", "b"]), "0")

        reloaded = KVEngine(str(self.db_file))
        self.assertEqual(reloaded.execute(["GET", "a"]), "")
        self.assertEqual(reloaded.execute(["EXISTS", "a"]), "0")

    def test_ttl_expiration(self) -> None:
        engine = KVEngine(str(self.db_file))

        self.assertEqual(engine.execute(["SET", "temp", "val", "EX", "1"]), "OK")
        self.assertIn(engine.execute(["TTL", "temp"]), ("0", "1"))
        time.sleep(1.1)
        self.assertEqual(engine.execute(["GET", "temp"]), "")
        self.assertEqual(engine.execute(["TTL", "temp"]), "-2")

    def test_hashes_lists_and_range(self) -> None:
        engine = KVEngine(str(self.db_file))

        self.assertEqual(engine.execute(["HSET", "user:1", "name", "Ben"]), "1")
        self.assertEqual(engine.execute(["HSET", "user:1", "name", "Benjamin"]), "0")
        self.assertEqual(engine.execute(["HGET", "user:1", "name"]), "Benjamin")
        self.assertEqual(engine.execute(["HDEL", "user:1", "name"]), "1")
        self.assertEqual(engine.execute(["HGET", "user:1", "name"]), "")

        self.assertEqual(engine.execute(["RPUSH", "jobs", "a"]), "1")
        self.assertEqual(engine.execute(["RPUSH", "jobs", "b"]), "2")
        self.assertEqual(engine.execute(["LPUSH", "jobs", "start"]), "3")
        self.assertEqual(engine.execute(["LRANGE", "jobs", "0", "-1"]), "start\na\nb")
        self.assertEqual(engine.execute(["LPOP", "jobs"]), "start")
        self.assertEqual(engine.execute(["RPOP", "jobs"]), "b")

        engine.execute(["SET", "b", "1"])
        engine.execute(["SET", "c", "2"])
        engine.execute(["SET", "d", "3"])
        self.assertEqual(engine.execute(["RANGE", "b", "d"]), "[b c d END]")

    def test_transactions_and_cli_io(self) -> None:
        engine = KVEngine(str(self.db_file))

        self.assertEqual(engine.execute(["BEGIN"]), "OK")
        self.assertEqual(engine.execute(["SET", "tx_key", "draft"]), "QUEUED")
        self.assertEqual(engine.execute(["ABORT"]), "OK")
        self.assertEqual(engine.execute(["GET", "tx_key"]), "")

        self.assertEqual(engine.execute(["BEGIN"]), "OK")
        self.assertEqual(engine.execute(["SET", "tx_key", "committed"]), "QUEUED")
        self.assertEqual(engine.execute(["COMMIT"]), "OK")
        self.assertEqual(engine.execute(["GET", "tx_key"]), "committed")

        stdin = StringIO('SET msg "hello world"\nGET msg\nEXIT\n')
        stdout = StringIO()
        rc = run_cli(engine=KVEngine(str(self.db_file)), stdin=stdin, stdout=stdout)
        self.assertEqual(rc, 0)
        assert stdout.getvalue() == "OK\nhello world\nOK\n"


if __name__ == "__main__":
    unittest.main()
