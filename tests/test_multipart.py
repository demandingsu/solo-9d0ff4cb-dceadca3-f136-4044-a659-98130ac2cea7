# -*- coding: utf-8 -*-
"""multipart 解析器单测：二进制正文含 CRLF、边界样式字节、空字段等边界。"""

import io
import unittest

from app.server import MultipartError, parse_multipart


def build(body_fields: dict, boundary: str) -> bytes:
    out = bytearray()
    for name, value in body_fields.items():
        out += b"--" + boundary.encode() + b"\r\n"
        if isinstance(value, tuple):  # (filename, data)
            filename, data = value
            out += ('Content-Disposition: form-data; name="%s"; filename="%s"\r\n'
                    % (name, filename)).encode()
            out += b"Content-Type: application/octet-stream\r\n\r\n"
            out += data + b"\r\n"
        else:
            out += ('Content-Disposition: form-data; name="%s"\r\n\r\n' % name).encode()
            out += value.encode() + b"\r\n"
    out += b"--" + boundary.encode() + b"--\r\n"
    return bytes(out)


class MultipartTest(unittest.TestCase):
    def test_text_and_binary_fields(self):
        boundary = "----bnd1"
        payload = build({
            "batch": "B1",
            "revision": "v1",
            "file": ("w.bin", bytes(range(256)) + b"\r\n\r\n--not-a-boundary"),
        }, boundary)
        fields = parse_multipart(io.BytesIO(payload), len(payload), boundary, 1 << 20)
        self.assertEqual(fields["batch"], "B1")
        self.assertEqual(fields["revision"], "v1")
        part = fields["file"]
        self.assertEqual(part["filename"], "w.bin")
        self.assertEqual(part["data"], bytes(range(256)) + b"\r\n\r\n--not-a-boundary")

    def test_empty_text_field(self):
        boundary = "b"
        payload = build({"batch": "", "file": ("f", b"abc")}, boundary)
        fields = parse_multipart(io.BytesIO(payload), len(payload), boundary, 1024)
        self.assertEqual(fields["batch"], "")
        self.assertEqual(fields["file"]["data"], b"abc")

    def test_body_with_crlf_everywhere(self):
        boundary = "xyz"
        data = b"\r\n" * 10 + b"payload\r\n"
        payload = build({"file": ("crlf.bin", data)}, boundary)
        fields = parse_multipart(io.BytesIO(payload), len(payload), boundary, 1024)
        self.assertEqual(fields["file"]["data"], data)

    def test_truncated_body_rejected(self):
        boundary = "b"
        payload = build({"file": ("f", b"hello")}, boundary)
        with self.assertRaises(MultipartError):
            parse_multipart(io.BytesIO(payload[:-3]), len(payload), boundary, 1024)

    def test_missing_closing_boundary_rejected(self):
        boundary = "b"
        payload = build({"file": ("f", b"hello")}, boundary)[:-8]
        with self.assertRaises(MultipartError):
            parse_multipart(io.BytesIO(payload), len(payload), boundary, 1024)

    def test_oversize_rejected(self):
        boundary = "b"
        payload = build({"file": ("f", b"x" * 100)}, boundary)
        with self.assertRaises(MultipartError):
            parse_multipart(io.BytesIO(payload), len(payload), boundary, 50)


if __name__ == "__main__":
    unittest.main()
