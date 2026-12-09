# -*- coding: utf-8 -*-
"""WAL 帧编码/解码与撕裂尾截断测试。"""

import os
import tempfile
import unittest

from app import wal


class FrameCodecTest(unittest.TestCase):
    def test_roundtrip_all_types(self):
        cases = [
            (wal.TYPE_UPLOAD, {"id": "a", "batch": "B1", "revision": "v1",
                               "sha256": "x" * 64, "size": 5}, b"hello"),
            (wal.TYPE_RECEIPT, {"batch": "B1", "revision": "v1",
                                "sha256": "y" * 64}, b""),
            (wal.TYPE_TOMBSTONE, {"entry_id": "a", "tombstoned_at": "t"}, b""),
            (wal.TYPE_EVENT, {"type": "reclaim-start"}, b""),
        ]
        frames = [wal.encode_frame(t, h, b) for t, h, b in cases]
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.log")
            with open(p, "wb") as f:
                for fr in frames:
                    f.write(fr)
            got = []
            valid, torn = wal.read_frames(p,
                lambda t, h, b, off, ln: got.append((t, h, b, off, ln)))
            self.assertFalse(torn)
            self.assertEqual(len(got), len(cases))
            for (t, h, b), (gt, gh, gb, off, ln) in zip(cases, got):
                self.assertEqual(t, gt)
                self.assertEqual(h, gh)
                self.assertEqual(b, gb)
                self.assertEqual(ln, len(wal.encode_frame(t, h, b)))
            self.assertEqual(valid, sum(len(f) for f in frames))

    def test_torn_tail_is_detected_and_truncated(self):
        good = wal.encode_frame(wal.TYPE_RECEIPT, {"batch": "b"}, b"")
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.log")
            with open(p, "wb") as f:
                f.write(good)
                f.write(b"WL\x02\x00\x00\x00\x10{broken")  # 不完整尾帧
            seen = []
            valid, torn = wal.read_frames(
                p, lambda *a: seen.append(a))
            self.assertTrue(torn)
            self.assertEqual(len(seen), 1)
            self.assertEqual(valid, len(good))
            wal.truncate_torn(p, valid)
            self.assertEqual(os.path.getsize(p), len(good))
            _, torn2 = wal.read_frames(p, lambda *a: None)
            self.assertFalse(torn2)

    def test_corrupt_crc_detected(self):
        good = bytearray(wal.encode_frame(wal.TYPE_RECEIPT, {"batch": "b"}, b""))
        good[-1] ^= 0xFF  # 破坏 CRC
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.log")
            with open(p, "wb") as f:
                f.write(good)
            seen = []
            _, torn = wal.read_frames(p, lambda *a: seen.append(a))
            self.assertTrue(torn)
            self.assertEqual(seen, [])

    def test_walwriter_append_offsets(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "x.log")
            w = wal.WalWriter(p)
            f1 = wal.encode_frame(wal.TYPE_EVENT, {"n": 1})
            f2 = wal.encode_frame(wal.TYPE_EVENT, {"n": 2})
            off1 = w.append(f1)
            off2 = w.append(f2)
            self.assertEqual((off1, off2), (0, len(f1)))
            w.close()
            self.assertEqual(os.path.getsize(p), len(f1) + len(f2))


if __name__ == "__main__":
    unittest.main()
