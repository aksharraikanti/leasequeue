import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from leasequeue.storage import DurabilityError, Queue


class CompactionFailureTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "queue"
        self.journal = self.path / "journal.jsonl"
        with Queue(self.path) as q:
            q.enqueue("saved", {"n": 1})
            job = q.claim(10, 5)
            q.ack("saved", job["token"], 11)
            q.enqueue("pending", {})
            self.expected = q.jobs(details=True)
            self.sequence = q.sequence
        self.original = self.journal.read_bytes()

    def check_recovery(self):
        with Queue(self.path) as q:
            self.assertEqual(q.jobs(details=True), self.expected)
            self.assertEqual((q.sequence, q.clock), (self.sequence, 11))
            self.assertFalse(q.enqueue("saved", {"n": 1}))
            lease = q.claim(12, 2)
            self.assertEqual(lease["token"], "lease:" + str(self.sequence + 1))
            q.ack("pending", lease["token"], 13)
        with Queue(self.path) as q:
            self.assertEqual([j["state"] for j in q.jobs()], ["done", "done"])

    def test_injected_creation_write_fsync_replace_directory_and_close_failures(self):
        for stage in ("create", "write", "zero", "partial", "file_fsync", "replace",
                      "after_replace", "directory_fsync"):
            self.journal.write_bytes(self.original)
            with self.subTest(stage=stage), Queue(self.path) as q:
                write = os.write
                fsync = os.fsync
                replace = os.replace
                calls = []
                def fail_write(fd, data):
                    calls.append(1)
                    if stage == "zero":
                        return 0
                    if stage == "partial" and len(calls) == 1:
                        return write(fd, data[:3])
                    raise OSError("write")
                def fail_fsync(fd):
                    calls.append(1)
                    if len(calls) == (1 if stage == "file_fsync" else 2):
                        raise OSError("fsync")
                    return fsync(fd)
                def fail_replace(src, dst):
                    if stage == "after_replace":
                        replace(src, dst)
                    raise OSError("replace")
                target, side = {
                    "create": ("tempfile.mkstemp", OSError("create")),
                    "write": ("os.write", fail_write),
                    "zero": ("os.write", fail_write),
                    "partial": ("os.write", fail_write),
                    "file_fsync": ("os.fsync", fail_fsync),
                    "replace": ("os.replace", fail_replace),
                    "after_replace": ("os.replace", fail_replace),
                    "directory_fsync": ("os.fsync", fail_fsync),
                }[stage]
                with mock.patch("leasequeue.storage." + target, side_effect=side):
                    with self.assertRaises(DurabilityError):
                        q.compact()
                for call in (q.jobs, q.compact, lambda: q.enqueue("forbidden", {})):
                    with self.assertRaises(DurabilityError):
                        call()
                if stage not in ("after_replace", "directory_fsync"):
                    self.assertEqual(self.journal.read_bytes(), self.original)
                self.assertEqual(list(self.path.glob(".compact-*")), [])
            self.check_recovery()

    def test_short_writes_complete_and_success_uses_replacement_inode(self):
        write = os.write
        with Queue(self.path) as q:
            old_inode = self.journal.stat().st_ino
            with mock.patch("leasequeue.storage.os.write",
                            side_effect=lambda fd, data: write(fd, data[:7])) as writer:
                q.compact()
                self.assertGreater(writer.call_count, 10)
            self.assertNotEqual(self.journal.stat().st_ino, old_inode)
            self.assertEqual(os.fstat(q._file.fileno()).st_ino, self.journal.stat().st_ino)
        self.check_recovery()

    def test_subprocess_crash_at_every_replacement_boundary(self):
        program = '''
import os, sys
from unittest import mock
from leasequeue.storage import Queue
path, stage = sys.argv[1:]
q = Queue(path)
real_write, real_fsync, real_replace = os.write, os.fsync, os.replace
calls = []
def write(fd, data):
    if stage == "partial":
        real_write(fd, data[:7])
        os._exit(29)
    return real_write(fd, data)
def fsync(fd):
    real_fsync(fd)
    calls.append(1)
    if stage == "file_synced" and len(calls) == 1:
        os._exit(29)
    if stage == "directory_synced" and len(calls) == 2:
        os._exit(29)
def replace(src, dst):
    if stage == "before_replace":
        os._exit(29)
    real_replace(src, dst)
    if stage == "after_replace":
        os._exit(29)
with mock.patch("leasequeue.storage.os.write", side_effect=write), \\
     mock.patch("leasequeue.storage.os.fsync", side_effect=fsync), \\
     mock.patch("leasequeue.storage.os.replace", side_effect=replace):
    q.compact()
os._exit(29)
'''
        for stage in ("partial", "file_synced", "before_replace", "after_replace",
                      "directory_synced", "success"):
            self.journal.write_bytes(self.original)
            result = subprocess.run([sys.executable, "-B", "-c", program, str(self.path), stage],
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 29, result.stderr)
            if stage in ("partial", "file_synced", "before_replace"):
                self.assertEqual(self.journal.read_bytes(), self.original)
            self.check_recovery()
