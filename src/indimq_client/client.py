"""The asyncio MQTT client."""

from __future__ import annotations

import asyncio
import collections
import enum
import itertools
import logging
import os
import random
import time
from dataclasses import dataclass
from typing import Any, AsyncIterator, Callable, Deque, Dict, Iterable, List, Optional, Sequence, Tuple, Union

from . import _codec as c
from ._codec import V5, V311, Properties, Publish
from .errors import ClientClosed, ConnectRejected, InvalidTopic, MqttError, NotConnected, NotSupported, ProtocolError, QueueFull, Rejected
from .store import Store
from .transport import Endpoint, SslArg, Transport, open_transport

log = logging.getLogger("indimq_client")

Payload = Union[bytes, bytearray, memoryview, str, int, float, None]


def _payload(p: Payload) -> bytes:
    if p is None:
        return b""
    if isinstance(p, (bytes, bytearray, memoryview)):
        return bytes(p)
    if isinstance(p, str):
        return p.encode("utf-8")
    if isinstance(p, (int, float)) and not isinstance(p, bool):
        return str(p).encode()
    raise TypeError(f"payload must be bytes, str, int or float, not {type(p).__name__}")


# ------------------------------------------------------------------ options


@dataclass
class Will:
    """The message the server publishes if this client vanishes."""

    topic: str
    payload: Payload = b""
    qos: int = 0
    retain: bool = False
    properties: Optional[Properties] = None
    delay: Optional[float] = None  # MQTT 5 will delay, seconds

    def _codec(self) -> Tuple[str, bytes, int, bool, Optional[Properties]]:
        props = self.properties.copy() if self.properties else Properties()
        if self.delay is not None:
            props.will_delay_interval = int(self.delay)
        return (self.topic, _payload(self.payload), int(self.qos), self.retain, props)


@dataclass(frozen=True)
class Reconnect:
    """Exponential backoff between `initial` and `maximum` seconds. `jitter`
    spreads retries so a fleet does not reconnect in lockstep."""

    initial: float = 0.5
    maximum: float = 30.0
    jitter: bool = True
    enabled: bool = True

    @staticmethod
    def never() -> Reconnect:
        return Reconnect(enabled=False)

    def delay(self, attempt: int) -> float:
        base = min(self.initial * (2 ** min(attempt, 16)), self.maximum)
        return base / 2 + random.random() * base / 2 if self.jitter else base


class Overflow(enum.Enum):
    DROP_OLDEST = "drop_oldest"
    """Discard the oldest queued message. For telemetry where recent values matter."""
    DROP_NEWEST = "drop_newest"
    """Discard the new message."""
    BLOCK = "block"
    """Stop reading from the network until the reader catches up. Nothing is
    lost; pings continue, but every subscription of the client waits."""


@dataclass(frozen=True)
class Limit:
    """How many messages a subscription may hold, and what happens when full."""

    capacity: Optional[int] = None
    overflow: Overflow = Overflow.DROP_OLDEST

    @staticmethod
    def unbounded() -> Limit:
        return Limit()

    @staticmethod
    def drop_oldest(n: int) -> Limit:
        return Limit(max(1, n), Overflow.DROP_OLDEST)

    @staticmethod
    def drop_newest(n: int) -> Limit:
        return Limit(max(1, n), Overflow.DROP_NEWEST)

    @staticmethod
    def block(n: int) -> Limit:
        return Limit(max(1, n), Overflow.BLOCK)


# ------------------------------------------------------------------ public types


class Message:
    """A received message."""

    __slots__ = ("topic", "payload", "qos", "retain", "properties")

    def __init__(self, topic: str, payload: bytes, qos: int, retain: bool, properties: Optional[Properties]):
        self.topic = topic
        self.payload = payload
        self.qos = qos
        self.retain = retain
        self.properties = properties

    @property
    def text(self) -> str:
        """The payload decoded as UTF-8 (invalid bytes replaced)."""
        return self.payload.decode("utf-8", "replace")

    @property
    def response_topic(self) -> Optional[str]:
        return self.properties.response_topic if self.properties else None

    @property
    def correlation_data(self) -> Optional[bytes]:
        return self.properties.correlation_data if self.properties else None

    @property
    def content_type(self) -> Optional[str]:
        return self.properties.content_type if self.properties else None

    def user_property(self, name: str) -> Optional[str]:
        for k, v in self.properties.user_properties if self.properties else ():
            if k == name:
                return v
        return None

    def __repr__(self) -> str:
        return f"Message(topic={self.topic!r}, payload={self.payload[:64]!r}, qos={self.qos}, retain={self.retain})"


@dataclass(frozen=True)
class Event:
    """A connection state change: kind is "connected", "disconnected",
    "reconnecting" or "closed"."""

    kind: str
    session_present: bool = False
    reason: str = ""
    attempt: int = 0
    delay: float = 0.0


@dataclass
class ServerInfo:
    """What the server said in its CONNACK."""

    session_present: bool = False
    receive_maximum: int = 65535
    maximum_qos: int = 2
    retain_available: bool = True
    maximum_packet_size: Optional[int] = None
    keep_alive: Optional[int] = None
    assigned_client_id: Optional[str] = None
    response_information: Optional[str] = None


class Subscription:
    """Messages for the filters of one subscribe call. Iterate with
    `async for msg in sub`, or call `await sub.recv()`. `close()` (or leaving
    `async with sub`) unsubscribes unless another subscription uses the filter."""

    def __init__(self, client: Client, filters: List[str], limit: Limit):
        self._client = client
        self._filters = filters
        self._limit = limit
        self._q: Deque[Message] = collections.deque()
        self._ready = asyncio.Event()
        self._closed = False
        self.dropped = 0
        """Messages discarded because the queue was full."""
        self.granted: List[int] = []
        """Granted QoS per filter, or a failure code (>= 0x80)."""
        self._id = next(client._ids)

    # called by the client
    def _push(self, m: Message) -> None:
        if self._closed:
            return
        cap = self._limit.capacity
        if cap is not None and len(self._q) >= cap:
            if self._limit.overflow is Overflow.DROP_OLDEST:
                self._q.popleft()
                self.dropped += 1
            elif self._limit.overflow is Overflow.DROP_NEWEST:
                self.dropped += 1
                return
        self._q.append(m)
        self._ready.set()

    def _full_blocking(self) -> bool:
        return not self._closed and self._limit.overflow is Overflow.BLOCK and self._limit.capacity is not None and len(self._q) >= self._limit.capacity

    def _end(self) -> None:
        self._closed = True
        self._ready.set()

    def __len__(self) -> int:
        return len(self._q)

    def try_recv(self) -> Optional[Message]:
        if not self._q:
            return None
        m = self._q.popleft()
        if self._limit.overflow is Overflow.BLOCK:
            self._client._space_changed()
        return m

    async def recv(self) -> Optional[Message]:
        """The next message; None once the subscription or the client is closed."""
        while True:
            m = self.try_recv()
            if m is not None:
                return m
            if self._closed:
                return None
            self._ready.clear()
            await self._ready.wait()

    def __aiter__(self) -> AsyncIterator[Message]:
        return self

    async def __anext__(self) -> Message:
        m = await self.recv()
        if m is None:
            raise StopAsyncIteration
        return m

    async def close(self) -> None:
        if not self._closed:
            self._end()
            await self._client._drop_route(self)

    async def __aenter__(self) -> Subscription:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.close()


class EventStream:
    """Connection events from now on (`async for e in client.events()`)."""

    def __init__(self, client: Client):
        self._q: asyncio.Queue[Event] = asyncio.Queue(maxsize=256)
        self._client = client
        client._listeners.append(self._q)

    def __aiter__(self) -> EventStream:
        return self

    async def __anext__(self) -> Event:
        e = await self._q.get()
        if e.kind == "closed":
            self.close()
        return e

    async def next(self, timeout: Optional[float] = None) -> Event:
        return await asyncio.wait_for(self._q.get(), timeout)

    def close(self) -> None:
        if self._q in self._client._listeners:
            self._client._listeners.remove(self._q)


# ------------------------------------------------------------------ internals


class _Out:
    __slots__ = ("p", "fut", "sid")

    def __init__(self, p: Publish, fut: Optional[asyncio.Future], sid: Optional[int] = None):
        self.p, self.fut, self.sid = p, fut, sid


class _Inflight:
    __slots__ = ("out", "seq", "released")

    def __init__(self, out: _Out, seq: int):
        self.out, self.seq, self.released = out, seq, False


@dataclass
class _SubReq:
    filters: List[Tuple[str, int]]
    sub: Optional[Subscription]
    fut: Optional[asyncio.Future]


@dataclass
class _UnsubReq:
    filters: List[str]
    fut: Optional[asyncio.Future] = None


class _Lost(Exception):
    pass


def _resolve(fut: Optional[asyncio.Future], value: Any = None, exc: Optional[BaseException] = None) -> None:
    if fut is not None and not fut.done():
        if exc is not None:
            fut.set_exception(exc)
        else:
            fut.set_result(value)


# ------------------------------------------------------------------ client


class Client:
    """An asyncio MQTT 3.1.1 / 5 client.

    ```python
    async with Client("mqtt://localhost:1883", client_id="sensor-1") as client:
        sub = await client.subscribe("plant/#", qos=1)
        await client.publish("plant/line1/temperature", "21.5", qos=1)
        async for msg in sub:
            print(msg.topic, msg.text)
    ```

    URL schemes: `mqtt://`, `mqtts://`, `ws://`, `wss://` (needs `websockets`),
    `unix://`, or a bare `host:port`.
    """

    def __init__(
        self,
        url: str,
        *,
        client_id: str = "",
        username: Optional[str] = None,
        password: Union[str, bytes, None] = None,
        version: int = V5,
        keep_alive: float = 30,
        clean_start: bool = True,
        session_expiry: Optional[float] = None,
        will: Union[Will, Callable[[], Optional[Will]], None] = None,
        tls: SslArg = None,
        reconnect: Reconnect = Reconnect(),
        connect_timeout: float = 10,
        max_packet_size: int = 1 << 20,
        receive_maximum: int = 64,
        offline_queue: int = 10_000,
        queue_qos0: bool = True,
        store: Optional[Union[str, os.PathLike]] = None,
        subscription_limit: Limit = Limit(),
        properties: Optional[Properties] = None,
    ):
        if version not in (V5, V311):
            raise NotSupported("protocol versions other than 3.1.1 (4) and 5")
        self._ep = Endpoint.parse(url)
        self.url = url
        self._client_id = client_id
        self._username = username
        self._password = password.encode() if isinstance(password, str) else password
        self.version = version
        self._keep_alive = keep_alive
        self._clean_start = clean_start
        self._session_expiry = session_expiry
        self._will = will
        self._tls = tls
        self._reconnect = reconnect
        self._connect_timeout = connect_timeout
        self._max_packet = max_packet_size
        self._receive_maximum = max(1, receive_maximum)
        self._offline_queue = offline_queue
        self._queue_qos0 = queue_qos0
        self._limit = subscription_limit
        self._props = properties or Properties()
        self._store = Store(os.fspath(store)) if store is not None else None

        self._ids = itertools.count(1)
        self._pending: Deque[_Out] = collections.deque()
        self._inflight: Dict[int, _Inflight] = {}
        self._seq = 0
        self._in_qos2: set = set()
        self._subs: Dict[str, int] = {}
        self._routes: Dict[int, Subscription] = {}
        self._waiters: Dict[int, Union[_SubReq, _UnsubReq, None]] = {}
        self._deferred: Deque[Union[_SubReq, _UnsubReq]] = collections.deque()
        self._requests: Dict[bytes, asyncio.Future] = {}
        self._next_pkid = 0
        self._recv_max = 65535
        self._max_qos = 2
        self._transport: Optional[Transport] = None
        self._online = False
        self._closing = False
        self._closed = False
        self._runner: Optional[asyncio.Task] = None
        self._listeners: List[asyncio.Queue[Event]] = []
        self._space = asyncio.Event()
        self._reply_topic: Optional[str] = None
        self._reply_lock = asyncio.Lock()
        self._salt = random.getrandbits(64)
        self.server = ServerInfo()
        """What the server said in the latest CONNACK."""
        if self._store:
            for rowid, p in self._store.load():
                self._pending.append(_Out(p, None, rowid))

    # ---------------------------------------------------------- lifecycle

    @property
    def client_id(self) -> str:
        """The client id (the server-assigned one if we connected without an id)."""
        return self._client_id

    @property
    def is_connected(self) -> bool:
        return self._online

    async def connect(self) -> Client:
        """Connect and wait for the server to accept. Fails if the first
        attempt fails; after that the client reconnects on its own."""
        if self._runner:
            raise MqttError("already started")
        first = asyncio.get_running_loop().create_future()
        self._runner = asyncio.ensure_future(self._run(first))
        try:
            await first
        except BaseException:
            self._runner.cancel()
            raise
        return self

    def start(self) -> Client:
        """Start connecting in the background and return at once; messages
        published meanwhile wait in the offline queue."""
        if self._runner:
            raise MqttError("already started")
        self._runner = asyncio.ensure_future(self._run(None))
        return self

    async def disconnect(self) -> None:
        """Close the connection cleanly (the server does not publish the will)."""
        if self._closed:
            return
        self._closing = True
        if self._online and self._transport:
            try:
                self._transport.write(c.encode_disconnect(self.version))
                await asyncio.wait_for(self._transport.drain(), 2)
            except Exception:
                pass
        if self._transport:
            self._transport.close()
        if self._runner:
            self._runner.cancel()
            try:
                await self._runner
            except BaseException:
                pass
        self._shutdown()

    async def __aenter__(self) -> Client:
        if not self._runner:
            await self.connect()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.disconnect()

    def events(self) -> EventStream:
        return EventStream(self)

    def _emit(self, e: Event) -> None:
        for q in list(self._listeners):
            if q.full():
                q.get_nowait()
            q.put_nowait(e)

    # ---------------------------------------------------------- publish

    def _build(
        self,
        topic: str,
        payload: Payload,
        qos: int,
        retain: bool,
        properties: Optional[Properties],
        message_expiry: Optional[float],
        content_type: Optional[str],
        response_topic: Optional[str],
        correlation_data: Optional[bytes],
        user_properties: Optional[Iterable[Tuple[str, str]]],
    ) -> Publish:
        if not c.valid_topic(topic):
            raise InvalidTopic(topic)
        if qos not in (0, 1, 2):
            raise ValueError("qos must be 0, 1 or 2")
        props = properties.copy() if properties else Properties()
        if message_expiry is not None:
            props.message_expiry_interval = int(message_expiry)
        if content_type is not None:
            props.content_type = content_type
        if response_topic is not None:
            props.response_topic = response_topic
        if correlation_data is not None:
            props.correlation_data = bytes(correlation_data)
        if user_properties:
            props.user_properties.extend(user_properties)
        return Publish(topic, _payload(payload), int(qos), retain, props=props if self.version == V5 and not props.is_empty() else None)

    async def publish(
        self,
        topic: str,
        payload: Payload = b"",
        qos: int = 0,
        retain: bool = False,
        *,
        properties: Optional[Properties] = None,
        message_expiry: Optional[float] = None,
        content_type: Optional[str] = None,
        response_topic: Optional[str] = None,
        correlation_data: Optional[bytes] = None,
        user_properties: Optional[Iterable[Tuple[str, str]]] = None,
    ) -> None:
        """Publish and wait: QoS 0 until written, QoS 1 until PUBACK, QoS 2 until PUBCOMP.
        While offline the message waits in the offline queue."""
        p = self._build(topic, payload, qos, retain, properties, message_expiry, content_type, response_topic, correlation_data, user_properties)
        fut = asyncio.get_running_loop().create_future()
        self._enqueue(_Out(p, fut))
        await fut

    def publish_nowait(self, topic: str, payload: Payload = b"", qos: int = 0, retain: bool = False, **kw: Any) -> None:
        """Hand a message over without waiting for the outcome (errors are logged)."""
        p = self._build(
            topic,
            payload,
            qos,
            retain,
            kw.get("properties"),
            kw.get("message_expiry"),
            kw.get("content_type"),
            kw.get("response_topic"),
            kw.get("correlation_data"),
            kw.get("user_properties"),
        )
        self._enqueue(_Out(p, None))

    def _enqueue(self, out: _Out) -> None:
        if self._closed or self._closing:
            raise ClientClosed("client is closed")
        if self._online and out.p.qos > self._max_qos:
            raise NotSupported("QoS above the server maximum")
        if not self._online:
            if self._offline_queue == 0 or (out.p.qos == 0 and not self._queue_qos0):
                raise NotConnected("not connected")
            if len(self._pending) >= self._offline_queue:
                raise QueueFull("offline queue is full")
        if self._store and out.sid is None and (not self._online or out.p.qos > 0):
            out.sid = self._store.put(out.p)
        self._pending.append(out)
        if self._online:
            self._pump()

    def _alloc_pkid(self) -> int:
        while True:
            self._next_pkid = self._next_pkid % 65535 + 1
            if self._next_pkid not in self._inflight and self._next_pkid not in self._waiters:
                return self._next_pkid

    def _write(self, data: bytes) -> None:
        if self._transport:
            self._transport.write(data)

    def _pump(self) -> None:
        """Send queued messages as far as the server's receive maximum allows."""
        written: List[_Out] = []
        while self._pending and self._transport:
            out = self._pending[0]
            if out.p.qos and len(self._inflight) >= self._recv_max:
                break
            self._pending.popleft()
            if out.p.qos == 0:
                out.p.pkid = 0
                self._write(c.encode_publish(out.p, self.version))
                written.append(out)
            else:
                out.p.pkid = self._alloc_pkid()
                self._write(c.encode_publish(out.p, self.version))
                self._seq += 1
                self._inflight[out.p.pkid] = _Inflight(out, self._seq)
        if written:
            asyncio.ensure_future(self._after_write(written))

    async def _after_write(self, outs: List[_Out]) -> None:
        t = self._transport
        try:
            if t:
                await t.drain()
        except Exception as e:
            for o in outs:
                _resolve(o.fut, exc=NotConnected(str(e)))
            return
        for o in outs:
            self._finish(o, None)

    def _finish(self, out: _Out, exc: Optional[BaseException]) -> None:
        if out.sid is not None and self._store:
            self._store.remove(out.sid)
        _resolve(out.fut, exc=exc)

    # ---------------------------------------------------------- subscribe

    async def subscribe(
        self,
        topic: Union[str, Sequence[str]],
        qos: int = 0,
        *,
        no_local: bool = False,
        retain_as_published: bool = False,
        retain_handling: int = 0,
        limit: Optional[Limit] = None,
    ) -> Subscription:
        """Subscribe to one filter or several; all arrive on one Subscription.
        `limit` overrides the client's `subscription_limit`."""
        filters = [topic] if isinstance(topic, str) else list(topic)
        if not filters:
            raise InvalidTopic("")
        for f in filters:
            if not c.valid_filter(f):
                raise InvalidTopic(f)
        opts = int(qos) | (4 if no_local else 0) | (8 if retain_as_published else 0) | ((retain_handling & 3) << 4)
        sub = Subscription(self, filters, limit or self._limit)
        sub.granted = await self._subscribe_raw([(f, opts) for f in filters], sub)
        return sub

    async def _subscribe_raw(self, filters: List[Tuple[str, int]], sub: Optional[Subscription]) -> List[int]:
        if self._closed or self._closing:
            raise ClientClosed("client is closed")
        fut = asyncio.get_running_loop().create_future()
        self._submit(_SubReq(filters, sub, fut))
        return await fut

    def _submit(self, req: Union[_SubReq, _UnsubReq]) -> None:
        if not self._online:
            self._deferred.append(req)
            return
        pkid = self._alloc_pkid()
        if isinstance(req, _SubReq):
            self._write(c.encode_subscribe(pkid, req.filters, self.version))
        else:
            self._write(c.encode_unsubscribe(pkid, req.filters, self.version))
        self._waiters[pkid] = req

    async def unsubscribe(self, *filters: str) -> None:
        """Remove filters; subscriptions using them stop receiving them."""
        fl = list(filters)
        for f in fl:
            self._subs.pop(f, None)
        for s in self._routes.values():
            s._filters = [f for f in s._filters if f not in fl]
        fut = asyncio.get_running_loop().create_future()
        self._submit(_UnsubReq(fl, fut))
        await fut

    async def _drop_route(self, sub: Subscription) -> None:
        if self._routes.pop(sub._id, None) is None:
            return
        unused = [f for f in sub._filters if not any(f in o._filters for o in self._routes.values())]
        for f in unused:
            self._subs.pop(f, None)
        if unused and not self._closed and not self._closing:
            self._submit(_UnsubReq(unused, None))

    def _space_changed(self) -> None:
        self._space.set()

    # ---------------------------------------------------------- request / response

    async def request(
        self,
        topic: str,
        payload: Payload = b"",
        *,
        timeout: float = 10,
        qos: int = 1,
        content_type: Optional[str] = None,
        user_properties: Optional[Iterable[Tuple[str, str]]] = None,
    ) -> Message:
        """Send a request and wait for the answer (MQTT 5 response topic +
        correlation data). The reply topic is subscribed on first use."""
        if self.version != V5:
            raise NotSupported("request/response needs MQTT 5")
        reply = await self._ensure_reply_topic()
        corr = self._salt.to_bytes(8, "big") + next(self._ids).to_bytes(8, "big")
        fut = asyncio.get_running_loop().create_future()
        self._requests[corr] = fut
        try:
            await self.publish(topic, payload, qos, response_topic=reply, correlation_data=corr, content_type=content_type, user_properties=user_properties)
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._requests.pop(corr, None)

    async def _ensure_reply_topic(self) -> str:
        async with self._reply_lock:
            if self._reply_topic is None:
                prefix = (self.server.response_information or "reply").rstrip("/")
                cid = self._client_id
                if cid and c.valid_topic(cid):
                    t = f"{prefix}/{cid}/{self._salt & 0xFFFFFFFF:08x}"
                else:
                    t = f"{prefix}/{self._salt:016x}"
                await self._subscribe_raw([(t, 1)], None)
                self._reply_topic = t
            return self._reply_topic

    async def respond(self, request: Message, payload: Payload = b"", qos: int = 0, **kw: Any) -> None:
        """Answer a request received with a response topic."""
        if not request.response_topic:
            raise NotSupported("responding to a message without a response topic")
        await self.publish(request.response_topic, payload, qos, correlation_data=request.correlation_data, **kw)

    # ---------------------------------------------------------- connection loop

    async def _run(self, first: Optional[asyncio.Future]) -> None:
        attempt = 0
        try:
            while not self._closing:
                try:
                    transport, buf, ca = await self._handshake()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    if first is not None:
                        _resolve(first, exc=e)
                        return
                    log.debug("connect to %s failed: %s", self.url, e)
                else:
                    attempt = 0
                    self._transport = transport
                    self._on_connected(ca)
                    if first is not None:
                        _resolve(first)
                        first = None
                    reason = await self._session(transport, buf)
                    self._on_lost()
                    if self._closing:
                        break
                    self._emit(Event("disconnected", reason=reason))
                if not self._reconnect.enabled:
                    break
                d = self._reconnect.delay(attempt)
                attempt += 1
                self._emit(Event("reconnecting", attempt=attempt, delay=d))
                await asyncio.sleep(d)
        finally:
            if not self._closing:
                self._shutdown()

    def _shutdown(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._online = False
        err = ClientClosed("client is closed")
        while self._pending:
            _resolve(self._pending.popleft().fut, exc=err)
        for f in self._inflight.values():
            _resolve(f.out.fut, exc=err)
        self._inflight.clear()
        for w in list(self._waiters.values()) + list(self._deferred):
            if w is not None:
                _resolve(w.fut, exc=err)
        self._waiters.clear()
        self._deferred.clear()
        for s in self._routes.values():
            s._end()
        self._routes.clear()
        for rf in self._requests.values():
            _resolve(rf, exc=err)
        if self._store:
            self._store.close()
        self._space.set()
        self._emit(Event("closed"))

    async def _handshake(self) -> Tuple[Transport, bytearray, c.ConnAck]:
        async def go() -> Tuple[Transport, bytearray, c.ConnAck]:
            t = await open_transport(self._ep, self._tls, self._max_packet)
            try:
                props = self._props.copy()
                if self.version == V5:
                    if props.session_expiry_interval is None and self._session_expiry is not None:
                        props.session_expiry_interval = int(self._session_expiry)
                    props.receive_maximum = self._receive_maximum
                    props.maximum_packet_size = self._max_packet
                    if props.request_response_information is None:
                        props.request_response_information = 1
                will = self._will() if callable(self._will) else self._will
                t.write(
                    c.encode_connect(
                        self.version,
                        self._client_id,
                        min(int(self._keep_alive), 65535),
                        self._clean_start,
                        self._username,
                        self._password,
                        will._codec() if will else None,
                        props,
                    )
                )
                await t.drain()
                buf = bytearray()
                while True:
                    pkt, n = c.decode(buf, self.version, self._max_packet)
                    if pkt is not None:
                        del buf[:n]
                        if isinstance(pkt, c.ConnAck):
                            if pkt.code != 0:
                                raise ConnectRejected(pkt.code)
                            return t, buf, pkt
                        if isinstance(pkt, c.Simple) and pkt.kind == c.AUTH:
                            raise NotSupported("enhanced authentication (AUTH)")
                        raise ProtocolError(f"expected CONNACK, got {pkt}")
                    data = await t.read()
                    if not data:
                        raise ConnectionError("connection closed before CONNACK")
                    buf += data
            except BaseException:
                t.close()
                raise

        return await asyncio.wait_for(go(), self._connect_timeout)

    def _on_connected(self, ca: c.ConnAck) -> None:
        p = ca.props
        self.server = ServerInfo(
            session_present=ca.session_present,
            receive_maximum=p.receive_maximum or 65535,
            maximum_qos=2 if p.maximum_qos is None else p.maximum_qos,
            retain_available=p.retain_available != 0,
            maximum_packet_size=p.maximum_packet_size,
            keep_alive=p.server_keep_alive,
            assigned_client_id=p.assigned_client_identifier,
            response_information=p.response_information,
        )
        if p.assigned_client_identifier:
            self._client_id = p.assigned_client_identifier
        self._recv_max = max(1, self.server.receive_maximum)
        self._max_qos = self.server.maximum_qos
        self._online = True
        infl = sorted(self._inflight.items(), key=lambda kv: kv[1].seq)
        self._inflight = {}
        if ca.session_present:
            for pkid, f in infl:
                if f.released:
                    self._write(c.encode_ack(c.PUBREL, pkid, self.version))
                else:
                    f.out.p.dup = True
                    self._write(c.encode_publish(f.out.p, self.version))
                self._inflight[pkid] = f
        else:
            self._in_qos2.clear()
            if self._subs:
                pkid = self._alloc_pkid()
                self._write(c.encode_subscribe(pkid, list(self._subs.items()), self.version))
                self._waiters[pkid] = None
            for _, f in reversed(infl):
                if f.released:
                    self._finish(f.out, None)  # the server has it already
                else:
                    f.out.p.dup = False
                    self._pending.appendleft(f.out)
        deferred, self._deferred = self._deferred, collections.deque()
        for req in deferred:
            self._submit(req)
        self._pump()
        self._emit(Event("connected", session_present=ca.session_present))

    def _on_lost(self) -> None:
        self._online = False
        if self._transport:
            self._transport.close()
        self._transport = None
        for pkid in sorted(self._waiters, reverse=True):
            w = self._waiters[pkid]
            if w is not None:
                self._deferred.appendleft(w)
        self._waiters.clear()

    def _paused(self) -> bool:
        return any(s._full_blocking() for s in self._routes.values())

    async def _session(self, t: Transport, buf: bytearray) -> str:
        ka = self.server.keep_alive if self.server.keep_alive is not None else self._keep_alive
        every = max(0.5, ka * 0.75) if ka else 86400.0
        state: Dict[str, Optional[float]] = {"ping": None}

        async def pinger() -> None:
            while True:
                await asyncio.sleep(every)
                paused = self._paused()
                sent = state["ping"]
                if sent is not None and not paused and time.monotonic() - sent >= every:
                    t.close()
                    return
                if state["ping"] is None or paused:
                    state["ping"] = time.monotonic()
                    self._write(c.encode_pingreq())

        ping_task = asyncio.ensure_future(pinger())
        try:
            self._handle_bytes(buf, state)
            while True:
                if self._paused():
                    self._space.clear()
                    if self._paused():
                        await self._space.wait()
                    continue
                data = await t.read()
                if not data:
                    return "no PINGRESP from the server" if ping_task.done() else "connection closed by the server"
                buf += data
                self._handle_bytes(buf, state)
        except _Lost as e:
            return str(e)
        except (ConnectionError, OSError) as e:
            return f"connection error: {e}"
        except ProtocolError as e:
            return f"bad packet from server: {e}"
        finally:
            ping_task.cancel()

    def _handle_bytes(self, buf: bytearray, state: Dict[str, Any]) -> None:
        while True:
            pkt, n = c.decode(buf, self.version, self._max_packet)
            if pkt is None:
                return
            del buf[:n]
            self._packet(pkt, state)

    def _packet(self, pkt: c.Packet, state: Dict[str, Any]) -> None:
        v = self.version
        if isinstance(pkt, Publish):
            if pkt.qos == 0:
                self._deliver(pkt)
            elif pkt.qos == 1:
                self._deliver(pkt)
                self._write(c.encode_ack(c.PUBACK, pkt.pkid, v))
            else:
                if pkt.pkid not in self._in_qos2:
                    self._in_qos2.add(pkt.pkid)
                    self._deliver(pkt)
                self._write(c.encode_ack(c.PUBREC, pkt.pkid, v))
        elif isinstance(pkt, c.Ack):
            if pkt.kind == c.PUBREL:
                self._in_qos2.discard(pkt.pkid)
                self._write(c.encode_ack(c.PUBCOMP, pkt.pkid, v))
            elif pkt.kind == c.PUBACK or pkt.kind == c.PUBCOMP:
                f = self._inflight.pop(pkt.pkid, None)
                if f:
                    self._finish(f.out, Rejected(pkt.reason) if pkt.reason >= 0x80 else None)
                    self._pump()
            elif pkt.kind == c.PUBREC:
                if pkt.reason >= 0x80:
                    f = self._inflight.pop(pkt.pkid, None)
                    if f:
                        self._finish(f.out, Rejected(pkt.reason))
                        self._pump()
                else:
                    f = self._inflight.get(pkt.pkid)
                    if f:
                        f.released = True
                    self._write(c.encode_ack(c.PUBREL, pkt.pkid, v))
        elif isinstance(pkt, c.SubAck):
            w = self._waiters.pop(pkt.pkid, None)
            if isinstance(w, _SubReq):
                codes = pkt.codes + [0x80] * (len(w.filters) - len(pkt.codes))
                granted = []
                for (flt, opts), code in zip(w.filters, codes, strict=False):
                    if code < 0x80:
                        self._subs[flt] = opts
                        granted.append(flt)
                if not granted:
                    _resolve(w.fut, exc=Rejected(codes[0] if codes else 0x80))
                else:
                    if w.sub is not None:
                        w.sub._filters = granted
                        self._routes[w.sub._id] = w.sub
                    _resolve(w.fut, pkt.codes)
        elif isinstance(pkt, c.UnsubAck):
            w = self._waiters.pop(pkt.pkid, None)
            if isinstance(w, _UnsubReq):
                bad = [x for x in pkt.codes if x >= 0x80 and x != 0x11]  # 0x11: no such subscription
                _resolve(w.fut, exc=Rejected(bad[0]) if bad else None)
        elif isinstance(pkt, c.Simple):
            if pkt.kind == c.PINGRESP:
                state["ping"] = None
            elif pkt.kind == c.AUTH:
                raise _Lost("enhanced authentication (AUTH) is not supported")
        elif isinstance(pkt, c.Disconnect):
            why = f": {pkt.props.reason_string}" if pkt.props and pkt.props.reason_string else ""
            raise _Lost(f"server disconnected (reason 0x{pkt.reason:02X}){why}")
        else:
            raise _Lost(f"unexpected packet from server: {pkt}")

    def _deliver(self, p: Publish) -> None:
        m = Message(p.topic, p.payload, p.qos, p.retain, p.props)
        corr = m.correlation_data
        if corr is not None and corr in self._requests:
            _resolve(self._requests.pop(corr), m)
            return
        for s in self._routes.values():
            if any(c.matches(c.strip_share(f), p.topic) for f in s._filters):
                s._push(m)
