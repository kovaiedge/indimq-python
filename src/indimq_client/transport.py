"""Byte-stream transports: TCP, TLS, WebSocket, Unix socket."""

from __future__ import annotations

import asyncio
import ssl
from dataclasses import dataclass
from typing import Any, Dict, Optional, Union
from urllib.parse import urlsplit

from .errors import MqttError, NotSupported


class InvalidUrl(MqttError, ValueError):
    """The broker URL could not be understood."""


@dataclass(frozen=True)
class Endpoint:
    scheme: str  # tcp, tls, ws, wss, unix
    host: str = ""
    port: int = 0
    path: str = ""

    @staticmethod
    def parse(url: str) -> Endpoint:
        """`mqtt://host:1883`, `mqtts://host:8883`, `ws://host:8083/mqtt`,
        `wss://host:8084/mqtt`, `unix:///run/indimq.sock`, or a bare `host:port`."""
        if "://" not in url:
            url = "mqtt://" + url
        scheme, rest = url.split("://", 1)
        scheme = scheme.lower()
        if scheme == "unix":
            if not rest:
                raise InvalidUrl(url)
            return Endpoint("unix", path=rest)
        try:
            u = urlsplit(url)
            host, port = u.hostname, u.port
        except ValueError as e:
            raise InvalidUrl(url) from e
        if not host:
            raise InvalidUrl(url)
        path = u.path or "/mqtt"
        if scheme in ("mqtt", "tcp"):
            return Endpoint("tcp", host, port or 1883)
        if scheme in ("mqtts", "ssl", "tls"):
            return Endpoint("tls", host, port or 8883)
        if scheme == "ws":
            return Endpoint("ws", host, port or 8083, path)
        if scheme == "wss":
            return Endpoint("wss", host, port or 8084, path)
        if scheme == "quic":
            raise NotSupported("quic:// is not supported by the Python client; use mqtts:// or the Rust client")
        raise InvalidUrl(f"{url} (unknown scheme '{scheme}')")


KEY_EXCHANGES = ("classic", "hybrid", "pq_only")


@dataclass
class TlsOptions:
    """TLS settings. The defaults trust the system's root certificates and
    check the server name against the URL host.

    `key_exchange`:
      * None: OpenSSL's default. OpenSSL 3.5 and later offer the post-quantum
        X25519MLKEM768 first, so this is already hybrid there.
      * "classic": X25519 only.
      * "hybrid": X25519MLKEM768 first, classic groups as fallback (needs
        OpenSSL 3.5+).
      * "pq_only": ML-KEM groups only, TLS 1.3 (needs a Python whose ssl module
        has `SSLContext.set_groups`).
    """

    ca_file: Optional[str] = None
    ca_data: Optional[str] = None
    cert_file: Optional[str] = None
    key_file: Optional[str] = None
    server_hostname: Optional[str] = None
    key_exchange: Optional[str] = None

    def context(self) -> ssl.SSLContext:
        ctx = ssl.create_default_context(cafile=self.ca_file, cadata=self.ca_data)
        if self.cert_file:
            ctx.load_cert_chain(self.cert_file, self.key_file)
        apply_key_exchange(ctx, self.key_exchange)
        return ctx


def pq_available() -> bool:
    """Whether this Python's OpenSSL can do post-quantum (ML-KEM) key exchange."""
    return ssl.OPENSSL_VERSION_INFO >= (3, 5)


def apply_key_exchange(ctx: ssl.SSLContext, mode: Optional[str]) -> None:
    if mode is None:
        return
    if mode not in KEY_EXCHANGES:
        raise ValueError(f"key_exchange must be one of {KEY_EXCHANGES}")
    set_groups = getattr(ctx, "set_groups", None)
    if mode == "classic":
        if set_groups:
            set_groups("X25519:secp256r1:secp384r1")
        else:
            ctx.set_ecdh_curve("X25519")
    elif mode == "hybrid":
        if not pq_available():
            raise NotSupported(f"hybrid post-quantum key exchange needs OpenSSL 3.5+ (this Python has {ssl.OPENSSL_VERSION})")
        if set_groups:
            set_groups("X25519MLKEM768:X25519:secp256r1:secp384r1")
    else:
        if not set_groups or not pq_available():
            raise NotSupported("pq_only needs OpenSSL 3.5+ and SSLContext.set_groups (newer Python); use 'hybrid'")
        set_groups("X25519MLKEM768:SecP256r1MLKEM768:MLKEM768")
        ctx.minimum_version = ssl.TLSVersion.TLSv1_3


class Transport:
    async def read(self) -> bytes:  # b"" at end of stream
        raise NotImplementedError

    def write(self, data: bytes) -> None:
        raise NotImplementedError

    async def drain(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError


class _Stream(Transport):
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.r, self.w = reader, writer

    async def read(self) -> bytes:
        return await self.r.read(65536)

    def write(self, data: bytes) -> None:
        self.w.write(data)

    async def drain(self) -> None:
        await self.w.drain()

    def close(self) -> None:
        try:
            self.w.close()
        except Exception:
            pass


class _Ws(Transport):
    """MQTT bytes carried in binary WebSocket frames (subprotocol "mqtt")."""

    def __init__(self, ws):
        self.ws = ws
        self.out: asyncio.Queue[Optional[bytes]] = asyncio.Queue()
        self.sender = asyncio.ensure_future(self._send())
        self.error: Optional[BaseException] = None

    async def _send(self) -> None:
        try:
            while True:
                b = await self.out.get()
                if b is None:
                    self.out.task_done()
                    return
                await self.ws.send(b)
                self.out.task_done()
        except Exception as e:  # connection gone; reads will notice
            self.error = e
            while not self.out.empty():
                self.out.get_nowait()
                self.out.task_done()

    async def read(self) -> bytes:
        try:
            m = await self.ws.recv()
        except Exception:
            return b""
        return m if isinstance(m, bytes) else m.encode()

    def write(self, data: bytes) -> None:
        if self.error is None:
            self.out.put_nowait(bytes(data))

    async def drain(self) -> None:
        await self.out.join()
        if self.error:
            raise ConnectionError(str(self.error))

    def close(self) -> None:
        self.sender.cancel()
        asyncio.ensure_future(self._close())

    async def _close(self) -> None:
        try:
            await self.ws.close()
        except Exception:
            pass


SslArg = Union[None, bool, ssl.SSLContext, TlsOptions]


def _ssl_context(tls: SslArg) -> ssl.SSLContext:
    if isinstance(tls, ssl.SSLContext):
        return tls
    if isinstance(tls, TlsOptions):
        return tls.context()
    return ssl.create_default_context()


async def open_transport(ep: Endpoint, tls: SslArg, max_packet: int) -> Transport:
    hostname = tls.server_hostname if isinstance(tls, TlsOptions) and tls.server_hostname else None
    if ep.scheme == "tcp":
        r, w = await asyncio.open_connection(ep.host, ep.port)
        _nodelay(w)
        return _Stream(r, w)
    if ep.scheme == "tls":
        r, w = await asyncio.open_connection(ep.host, ep.port, ssl=_ssl_context(tls), server_hostname=hostname or ep.host)
        _nodelay(w)
        return _Stream(r, w)
    if ep.scheme == "unix":
        r, w = await asyncio.open_unix_connection(ep.path)
        return _Stream(r, w)
    try:
        from websockets.asyncio.client import connect as ws_connect
    except ImportError as e:
        raise NotSupported("ws:// and wss:// need the 'websockets' package: pip install indimq-client[ws]") from e
    scheme = "wss" if ep.scheme == "wss" else "ws"
    host = f"[{ep.host}]" if ":" in ep.host else ep.host
    kw: Dict[str, Any] = {"subprotocols": ["mqtt"], "max_size": max_packet + 16 * 1024, "compression": None, "ping_interval": None}
    if scheme == "wss":
        kw["ssl"] = _ssl_context(tls)
        if hostname:
            kw["server_hostname"] = hostname
    ws = await ws_connect(f"{scheme}://{host}:{ep.port}{ep.path}", **kw)
    return _Ws(ws)


def _nodelay(w: asyncio.StreamWriter) -> None:
    import socket

    s = w.get_extra_info("socket")
    if s is not None and s.family in (socket.AF_INET, socket.AF_INET6):
        try:
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
