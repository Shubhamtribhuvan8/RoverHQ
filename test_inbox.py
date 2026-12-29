import multiprocessing
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from inbox import connect, init, ingest, process


class Recovery(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = tmp.name + "/events.db"
        init(self.path)
        self.args = self.path, "acme", "iam", "42", b"login"

    def state(self):
        with closing(connect(self.path)) as db:
            return db.execute("""SELECT count(*),coalesce(sum(done),0),
                (SELECT count(*) FROM effects),
                (SELECT coalesce(sum(count),0) FROM totals) FROM inbox""").fetchone()

    def kill_at_boundary(self, fn, args, code):
        child = multiprocessing.get_context("spawn").Process(
            target=fn, args=args, kwargs={"crash": True})
        child.start()
        child.join(15)
        if child.is_alive():
            child.kill()
            child.join()
        self.assertEqual(child.exitcode, code)

    def test_lost_ack(self):
        self.kill_at_boundary(ingest, self.args, 17)
        self.assertEqual(ingest(*self.args), 200)
        self.assertEqual(self.state(), (1, 0, 0, 0))

    def test_worker_death_and_replay(self):
        ingest(*self.args)
        self.kill_at_boundary(process, (self.path,), 18)
        self.assertEqual(self.state(), (1, 0, 0, 0))
        self.assertTrue(process(self.path))
        self.assertTrue(process(self.path, replay=1))
        self.assertEqual(self.state(), (1, 1, 1, 1))

    def test_retry_storm(self):
        with ThreadPoolExecutor(12) as pool:
            codes = list(pool.map(lambda _: ingest(*self.args), range(100)))
        self.assertEqual(codes.count(202), 1)
        self.assertEqual(codes.count(200), 99)

    def test_scope_conflict_and_limits(self):
        ingest(*self.args)
        self.assertEqual(ingest(*self.args[:-1], b"changed"), 409)
        self.assertEqual(ingest(*self.args[:-1], bytes(1048577)), 413)
        self.assertEqual(ingest(self.path,"other","iam","42",b"x"), 202)
        self.assertEqual(ingest(self.path,"acme","db","42",b"x"), 202)
        with closing(connect(self.path)) as db:
            self.assertEqual(db.execute("SELECT body FROM inbox WHERE id=1").fetchone()[0], b"login")
        self.assertEqual(self.state()[0], 3)

    def test_outage_and_concurrent_drain(self):
        for i in range(100):
            ingest(self.path,"acme","iam",str(i),b"x")
        self.assertEqual(self.state(), (100, 0, 0, 0))
        with ThreadPoolExecutor(6) as pool:
            self.assertEqual(sum(pool.map(process, [self.path]*110)), 100)
        self.assertEqual(self.state(), (100, 100, 100, 100))
