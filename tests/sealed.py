"""An edge API that opens what it receives, to check what a sealed item holds. ember-receiver (sensor.py) checks the
signatures. Everything here is synthetic and lives only in memory, besides the connection key file."""

import base64
import gzip
import os
import shutil
import threading
import uuid
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from cryptography.hazmat.primitives.kdf.hkdf import HKDF


def field(number, value):
    """An encoded protobuf field: an integer or bytes."""
    def varint(n):
        out = b""
        while n > 0x7f:
            out += bytes([n & 0x7f | 0x80])
            n >>= 7
        return out + bytes([n])

    if isinstance(value, int):
        return varint(number << 3) + varint(value)
    return varint(number << 3 | 2) + varint(len(value)) + value


def fields(data):
    """Every field of an encoded protobuf message: number -> its values, in order."""
    out, i = {}, 0

    def varint():
        nonlocal i
        n = shift = 0
        while True:
            b = data[i]
            i += 1
            n |= (b & 0x7f) << shift
            shift += 7
            if b < 0x80:
                return n

    while i < len(data):
        tag = varint()
        if tag & 7 == 0:
            value = varint()
        else:
            size = {1: 8, 5: 4}.get(tag & 7) or varint()
            value = data[i:i + size]
            i += size
        out.setdefault(tag >> 3, []).append(value)
    return out


def event(data):
    """The fields of an encoded Event the tests compare."""
    ev = fields(data)
    text = lambda n: ev.get(n, [b""])[0].decode()
    out = {"source": text(6), "client_address": text(10), "principal": text(11)}
    for part in map(fields, ev.get(9, [])):
        name = part[1][0].decode()
        pairs = [fields(p) for p in part.get(4, [])]
        out[name] = {p[1][0].decode(): p[2][0].decode() for p in pairs} if pairs else part.get(5, [b""])[0].decode()
    return out


def operation(observation):
    """The operation the runtime read from an event, as the platform receives it: `Observation.operation`."""
    return {p[1][0].decode(): p[2][0].decode() for p in map(fields, fields(observation).get(20, []))}


class Receiver:
    def __init__(self):
        self.key = rsa.generate_private_key(65537, 3072)
        self.node = uuid.uuid4()
        self.registered = 0
        self.wire = []
        self.events = []
        self.operations = []
        self.errors = []
        receiver = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                body = self.rfile.read(int(self.headers["content-length"]))
                if self.headers.get("content-encoding") == "gzip":
                    body = gzip.decompress(body)
                try:
                    status, answer = receiver.answer(self.path, body)
                except Exception as e:
                    receiver.errors.append(repr(e))
                    status, answer = 400, b""
                self.send_response(status)
                if status != 204:
                    self.send_header("content-type", "application/x-protobuf")
                    self.send_header("content-length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            def log_message(self, *args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()

    def write_key(self, path, owner):
        """A connection key that enrolls here."""
        msg = field(1, f"http://127.0.0.1:{self.server.server_port}".encode()) + field(2, uuid.uuid4().bytes)
        msg += field(3, os.urandom(32))
        text = base64.urlsafe_b64encode(msg + zlib.crc32(msg).to_bytes(4, "big")).decode().rstrip("=")
        write_secret(path, "emberkey1_" + text, owner)

    def answer(self, path, body):
        if path == "/v1/instances":
            self.registered += 1
            pem = self.key.public_key().public_bytes(serialization.Encoding.PEM,
                                                     serialization.PublicFormat.SubjectPublicKeyInfo)
            return 201, (field(1, str(uuid.uuid4()).encode()) + field(2, str(self.node).encode())
                         + field(3, os.urandom(32)) + field(4, pem) + field(5, 1))
        if path != "/v1/capture":
            return 404, b""
        batch = fields(body)
        self.wire.append(body)
        if 11 in batch:
            sha = hashes.SHA256()
            data_key = self.key.decrypt(batch[10][0], padding.OAEP(padding.MGF1(sha), sha, None))
            for item in map(fields, batch[11]):
                ordinal = item.get(1, [0])[0].to_bytes(4, "big")
                key = HKDF(sha, 32, None, b"ember/v1/seal/item" + ordinal).derive(data_key)
                sealed = AESGCM(key).decrypt(bytes(12), item[4][0], batch[3][0] + batch[8][0] + ordinal)
                self.events.append((sealed, event(sealed)))
                self.operations.append(operation(item[2][0]))
        return 204, b""


def write_secret(path, text, owner):
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as f:
        f.write(text)
    shutil.chown(path, owner, owner)
