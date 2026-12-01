"""Shared-handle transport; all RPC, workflow and numerical behavior lives in Rust."""

from __future__ import annotations
import asyncio
import json
import time
from . import _native

API_VERSION = 1
if _native.version() >> 16 != API_VERSION:
    raise ImportError("incompatible MeshCompute native ABI major")


class MeshError(RuntimeError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class AuthenticationError(MeshError):
    pass


class ProtocolError(MeshError):
    pass


class ConnectionError(MeshError):
    pass


class RequestCancelled(MeshError):
    pass


class GroupFailed(MeshError):
    pass


def _call(function, *args):
    try:
        return function(*args)
    except RuntimeError as error:
        code, separator, message = str(error).partition(":")
        if not separator or not code.isdecimal():
            raise MeshError(10, str(error)) from error
        code = int(code)
        if code == 6:
            raise TimeoutError(message) from error
        cls = {
            2: ProtocolError,
            3: ProtocolError,
            4: ConnectionError,
            5: AuthenticationError,
            7: RequestCancelled,
            9: ProtocolError,
            11: GroupFailed,
        }.get(code, MeshError)
        raise cls(code, message) from error


def encode(value):
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
    ).encode("utf-8")


class Handle:
    def __init__(self, handle):
        self._handle = handle

    @property
    def handle(self):
        if not self._handle:
            raise ProtocolError(3, "handle has been closed")
        return self._handle

    def close(self):
        if self._handle:
            handle, self._handle = self._handle, 0
            _call(_native.release, handle)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass


class Request(Handle):
    """A local asynchronous operation. Timeout leaves it active; close detaches it."""

    def __init__(self, owner, operation, data=b"", **fields):
        self._handle = 0
        self._value = None
        self._complete = False
        self._handle = _call(
            _native.start,
            owner,
            encode({"api_version": 1, "op": operation, **fields}),
            bytes(data),
        )

    def _poll(self, wait_ms=0):
        if self._complete:
            return self._value
        result = _call(_native.poll, self.handle, wait_ms)
        if result is None:
            return None
        metadata, data = result
        self._value = json.loads(metadata), data
        self._complete = True
        return self._value

    def done(self):
        return self._poll() is not None

    def result(self, timeout=None):
        end = None if timeout is None else time.monotonic() + timeout
        while True:
            value = self._poll(25)
            if value is not None:
                return value
            if end is not None and time.monotonic() >= end:
                raise TimeoutError(
                    "local result wait timed out; request remains active"
                )

    async def wait(self):
        try:
            while True:
                value = self._poll()
                if value is not None:
                    return value
                await asyncio.sleep(0.005)
        except asyncio.CancelledError:
            self.cancel()
            raise

    def __await__(self):
        return self.wait().__await__()

    def cancel(self):
        return _call(_native.cancel, self.handle)


def invoke(owner, operation, data=b"", **fields):
    with Request(owner, operation, data, **fields) as request:
        return request.result()
