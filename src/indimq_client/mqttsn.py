"""MQTT-SN v1.2 client over UDP, for sensors that talk to a gateway such as IndiMQ's.

* Topic names are registered with the gateway on first use; predefined topic
  ids and two-character short topics need no registration.
* QoS 0, 1 and 2 with retransmission; QoS -1 (no connection) with
  `publish_qos_neg1`.
* Keep-alive pings, and automatic reconnect + re-subscribe when the gateway
  stops answering.
* Sleeping clients: `sleep()`, then `wake()` to collect buffered messages.

```python
sn = await SnClient.connect(("127.0.0.1", 1884), "sensor-9")
sub = await sn.subscribe("cmd/sensor-9/#", qos=1)
await sn.publish("plant/line1/temperature", "21.5", qos=1)
async for m in sub:
    print(m.topic, m.payload)
```
"""

from __future__ import annotations

import asyncio
import collections
import itertools
import logging
import struct
from dataclasses import dataclass, field
from typing import Any, Deque, Dict, Optional, Tuple, Union

from ._codec import matches, valid_filter, valid_topic
from .client import Limit, Overflow, Payload, _payload
from .errors import ClientClosed, ConnectRejected, InvalidTopic, NotConnected, NotSupported, ProtocolError, Rejected

log = logging.getLogger("indimq_client.mqttsn")

# message types
CONNECT, CONNACK, WILLTOPICREQ, WILLTOPIC, WILLMSGREQ, WILLMSG = 0x04, 0x05, 0x06, 0x07, 0x08, 0x09
REGISTER, REGACK, PUBLISH, PUBACK, PUBCOMP, PUBREC, PUBREL = 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10
SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT = 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18

# return codes
ACCEPTED, CONGESTION, INVALID_TOPIC_ID, NOT_SUPPORTED = 0, 1, 2, 3

# topic id types
NORMAL, PREDEFINED, SHORT = 0, 1, 2

Address = Union[Tuple[str, int], str]


def _flags(qos: int = 0, retain: bool = False, will: bool = False, clean: bool = False, topic_type: int = 0, dup: bool = False) -> int:
    q = {-1: 3, 0: 0, 1: 1, 2: 2}[qos]
    return (0x80 if dup else 0) | (q << 5) | (0x10 if retain else 0) | (0x08 if will else 0) | (0x04 if clean else 0) | (topic_type & 3)


def _flag_qos(f: int) -> int:
    q = (f >> 5) & 3
    return -1 if q == 3 else q


def _frame(kind: int, body: bytes) -> bytes:
    n = len(body) + 2
    if n < 256:
        return bytes([n, kind]) + body
    return b"\x01" + struct.pack("!H", n + 2) + bytes([kind]) + body


def _parse(d: bytes) -> Tuple[int, bytes]:
    if len(d) < 2:
        raise ProtocolError("datagram too short")
    if d[0] == 1:
        if len(d) < 4:
            raise ProtocolError("datagram too short")
        n = struct.unpack("!H", d[1:3])[0]
        kind, body = d[3], d[4:n]
    else:
        n = d[0]
        kind, body = d[1], d[2:n]
    if n > len(d):
        raise ProtocolError("datagram shorter than its length field")
    return kind, body


@dataclass
class SnMessage:
    topic: str
    payload: bytes
    qos: int
    retain: bool


@dataclass
class SnOptions:
    client_id: str
    keep_alive: float = 60
    clean: bool = True
    retry: float = 2.0
    """Wait this long for an answer before sending again."""
    retries: int = 3
    predefined: Dict[str, int] = field(default_factory=dict)
    """Topic names with ids agreed in advance with the gateway."""
    will: Optional[Tuple[str, bytes, int, bool]] = None
    """(topic, message, qos, retain)."""
    reconnect: bool = True
    subscription_limit: Limit = Limit()
    """UDP has no backpressure, so Overflow.BLOCK acts like DROP_NEWEST here."""


class SnSubscription:
    def __init__(self, client: SnClient, flt: str, limit: Limit):
        self._client, self.filter = client, flt
        self._limit = limit if limit.overflow is not Overflow.BLOCK else Limit(limit.capacity, Overflow.DROP_NEWEST)
        self._q: Deque[SnMessage] = collections.deque()
        self._ready = asyncio.Event()
        self._closed = False
        self.dropped = 0

    def _push(self, m: SnMessage) -> None:
        if self._closed:
            return
        cap = self._limit.capacity
        if cap is not None and len(self._q) >= cap:
            self.dropped += 1
            if self._limit.overflow is Overflow.DROP_NEWEST:
                return
            self._q.popleft()
        self._q.append(m)
        self._ready.set()

    def __len__(self) -> int:
        return len(self._q)

    def try_recv(self) -> Optional[SnMessage]:
        return self._q.popleft() if self._q else None

    async def recv(self) -> Optional[SnMessage]:
        while True:
            if self._q:
                return self._q.popleft()
            if self._closed:
                return None
            self._ready.clear()
            await self._ready.wait()

    def __aiter__(self) -> SnSubscription:
        return self

    async def __anext__(self) -> SnMessage:
        m = await self.recv()
        if m is None:
            raise StopAsyncIteration
        return m

    def close(self) -> None:
        self._closed = True
        self._ready.set()
        self._client._subscriptions.discard(self)


class _Proto(asyncio.DatagramProtocol):
    def __init__(self, client: SnClient):
        self.client = client

    def datagram_received(self, data: bytes, addr: Any) -> None:
        try:
            self.client._on_datagram(data)
        except ProtocolError as e:
            log.debug("mqtt-sn: bad datagram: %s", e)

    def error_received(self, exc: Exception) -> None:
        log.debug("mqtt-sn: socket error: %s", exc)


def _key_for(kind: int, body: bytes) -> Optional[Tuple]:
    if kind in (CONNACK, WILLTOPICREQ, WILLMSGREQ, PINGRESP, DISCONNECT):
        return (kind,)
    if kind == REGACK or kind == PUBACK:
        return (kind, struct.unpack("!H", body[2:4])[0])
    if kind == SUBACK:
        return (kind, struct.unpack("!H", body[3:5])[0])
    if kind in (PUBREC, PUBCOMP, UNSUBACK):
        return (kind, struct.unpack("!H", body[0:2])[0])
    return None


async def publish_qos_neg1(gateway: Address, topic: Union[int, str], payload: Payload, retain: bool = False) -> None:
    """Publish with QoS -1: one datagram, no connection. `topic` is a predefined
    topic id (int) or a two-character short topic name."""
    if isinstance(topic, int):
        tt, tid = PREDEFINED, topic
    elif len(topic.encode()) == 2:
        tt, tid = SHORT, struct.unpack("!H", topic.encode())[0]
    else:
        raise NotSupported("QoS -1 needs a predefined topic id or a two-character short topic")
    loop = asyncio.get_running_loop()
    t, _ = await loop.create_datagram_endpoint(asyncio.DatagramProtocol, remote_addr=gateway)
    try:
        t.sendto(_frame(PUBLISH, bytes([_flags(qos=-1, retain=retain, topic_type=tt)]) + struct.pack("!HH", tid, 0) + _payload(payload)))
    finally:
        t.close()


class SnClient:
    """An MQTT-SN client. Create it with `await SnClient.connect(...)`."""

    def __init__(self, gateway: Address, options: SnOptions):
        self.gateway = gateway
        self.o = options
        self._t: Optional[asyncio.DatagramTransport] = None
        self._calls: Dict[Tuple, asyncio.Future] = {}
        self._names: Dict[int, str] = {}
        self._ids: Dict[str, int] = {}
        self._subscriptions: set = set()
        self._subs: Dict[str, int] = {}
        self._in_qos2: set = set()
        self._msg_ids = itertools.count(1)
        self.state = "connecting"
        """connecting, active, asleep, lost or closed."""
        self._lost = asyncio.Event()
        self._keeper: Optional[asyncio.Task] = None

    @classmethod
    async def connect(cls, gateway: Address, options: Union[SnOptions, str]) -> SnClient:
        """Connect to the gateway (host, port) and start the keep-alive."""
        o = SnOptions(options) if isinstance(options, str) else options
        self = cls(gateway, o)
        loop = asyncio.get_running_loop()
        self._t, _ = await loop.create_datagram_endpoint(lambda: _Proto(self), remote_addr=gateway)
        try:
            await self._handshake()
        except BaseException:
            self._t.close()
            raise
        self._keeper = asyncio.ensure_future(self._keep_alive())
        return self

    @property
    def is_active(self) -> bool:
        return self.state == "active"

    def _msg_id(self) -> int:
        return next(self._msg_ids) % 65535 + 1

    def _send(self, kind: int, body: bytes) -> None:
        if self._t is None or self._t.is_closing():
            raise ClientClosed("client is closed")
        self._t.sendto(_frame(kind, body))

    async def _call(self, kind: int, body: bytes, key: Tuple, dup_body: Optional[bytes] = None) -> Tuple[int, bytes]:
        fut = asyncio.get_running_loop().create_future()
        self._calls[key] = fut
        try:
            for attempt in range(self.o.retries + 1):
                self._send(kind, body if attempt == 0 or dup_body is None else dup_body)
                try:
                    return await asyncio.wait_for(asyncio.shield(fut), self.o.retry)
                except asyncio.TimeoutError:
                    continue
            raise asyncio.TimeoutError("no answer from the gateway")
        finally:
            self._calls.pop(key, None)

    def _on_datagram(self, data: bytes) -> None:
        kind, body = _parse(data)
        key = _key_for(kind, body)
        if key is not None:
            if kind == PUBACK and key not in self._calls and (PUBREC, key[1]) in self._calls:
                key = (PUBREC, key[1])  # a PUBACK refusing a QoS 2 PUBLISH
            fut = self._calls.get(key)
            if fut is not None and not fut.done():
                fut.set_result((kind, body))
            elif kind == DISCONNECT and self.state == "active":
                log.debug("mqtt-sn: gateway disconnected us")
                self.state = "lost"
                self._lost.set()
            return
        if kind == REGISTER:
            tid, mid = struct.unpack("!HH", body[:4])
            self._names[tid] = body[4:].decode()
            self._send(REGACK, struct.pack("!HHB", tid, mid, ACCEPTED))
        elif kind == PUBLISH:
            flags = body[0]
            tid, mid = struct.unpack("!HH", body[1:5])
            qos, tt = _flag_qos(flags), flags & 3
            if tt == PREDEFINED:
                topic = next((t for t, i in self.o.predefined.items() if i == tid), None)
            elif tt == SHORT:
                topic = struct.pack("!H", tid).decode(errors="replace")
            else:
                topic = self._names.get(tid)
            if topic is None:
                if qos >= 1:
                    self._send(PUBACK, struct.pack("!HHB", tid, mid, INVALID_TOPIC_ID))
                return
            if qos < 2 or mid not in self._in_qos2:
                if qos == 2:
                    self._in_qos2.add(mid)
                m = SnMessage(topic, bytes(body[5:]), qos, bool(flags & 0x10))
                for s in list(self._subscriptions):
                    if matches(s.filter, topic):
                        s._push(m)
            if qos == 1:
                self._send(PUBACK, struct.pack("!HHB", tid, mid, ACCEPTED))
            elif qos == 2:
                self._send(PUBREC, struct.pack("!H", mid))
        elif kind == PUBREL:
            mid = struct.unpack("!H", body[:2])[0]
            self._in_qos2.discard(mid)
            self._send(PUBCOMP, struct.pack("!H", mid))
        elif kind == PINGREQ:
            self._send(PINGRESP, b"")

    async def _handshake(self) -> None:
        o = self.o
        body = bytes([_flags(clean=o.clean, will=o.will is not None), 0x01]) + struct.pack("!H", min(int(o.keep_alive), 65535)) + o.client_id.encode()
        if o.will:
            loop = asyncio.get_running_loop()
            futs = {k: loop.create_future() for k in ((WILLTOPICREQ,), (WILLMSGREQ,), (CONNACK,))}
            self._calls.update(futs)
            try:
                wait = o.retry * (o.retries + 1)
                self._send(CONNECT, body)
                await asyncio.wait_for(futs[(WILLTOPICREQ,)], wait)
                topic, msg, qos, retain = o.will
                self._send(WILLTOPIC, bytes([_flags(qos=qos, retain=retain)]) + topic.encode())
                await asyncio.wait_for(futs[(WILLMSGREQ,)], wait)
                self._calls.pop((CONNACK,), None)
                _, rsp = await self._call(WILLMSG, _payload(msg), (CONNACK,))
            finally:
                for k in futs:
                    self._calls.pop(k, None)
        else:
            _, rsp = await self._call(CONNECT, body, (CONNACK,))
        if rsp[0] != ACCEPTED:
            raise ConnectRejected(rsp[0])
        if o.clean:
            self._ids.clear()
            self._names.clear()
            self._in_qos2.clear()
        self.state = "active"

    async def reconnect(self) -> None:
        """Connect again (after sleep, or by hand after a loss) and restore subscriptions."""
        if self.state == "closed":
            raise ClientClosed("client is closed")
        await self._handshake()
        for f, q in list(self._subs.items()):
            await self._subscribe_raw(f, q)

    def _topic_ref(self, topic: str) -> Optional[Tuple[int, int]]:
        if topic in self.o.predefined:
            return PREDEFINED, self.o.predefined[topic]
        b = topic.encode()
        if len(b) == 2 and "+" not in topic and "#" not in topic:
            return SHORT, struct.unpack("!H", b)[0]
        if topic in self._ids:
            return NORMAL, self._ids[topic]
        return None

    async def register(self, topic: str) -> int:
        """Register a topic name and return its id."""
        if not valid_topic(topic):
            raise InvalidTopic(topic)
        mid = self._msg_id()
        _, rsp = await self._call(REGISTER, struct.pack("!HH", 0, mid) + topic.encode(), (REGACK, mid))
        tid, rc = struct.unpack("!H", rsp[:2])[0], rsp[4]
        if rc != ACCEPTED:
            raise Rejected(rc)
        self._ids[topic] = tid
        self._names[tid] = topic
        return tid

    def _ready(self) -> None:
        if self.state == "active":
            return
        if self.state == "closed":
            raise ClientClosed("client is closed")
        raise NotConnected(f"not connected ({self.state})")

    async def publish(self, topic: str, payload: Payload = b"", qos: int = 0, retain: bool = False) -> None:
        """Publish with QoS 0, 1 or 2; waits for PUBACK / PUBCOMP."""
        self._ready()
        qos = max(0, min(2, qos))
        data = _payload(payload)
        for attempt in range(2):
            ref = self._topic_ref(topic)
            tt, tid = ref if ref else (NORMAL, await self.register(topic))
            mid = self._msg_id() if qos else 0
            head = struct.pack("!HH", tid, mid) + data
            body = bytes([_flags(qos=qos, retain=retain, topic_type=tt)]) + head
            if qos == 0:
                self._send(PUBLISH, body)
                return
            dup = bytes([_flags(qos=qos, retain=retain, topic_type=tt, dup=True)]) + head
            kind, rsp = await self._call(PUBLISH, body, (PUBACK, mid) if qos == 1 else (PUBREC, mid), dup)
            if kind == PUBACK:
                rc = rsp[4]
                if rc == ACCEPTED:
                    return
                if rc == INVALID_TOPIC_ID and attempt == 0 and tt == NORMAL:
                    self._ids.pop(topic, None)  # the gateway forgot it: register again
                    continue
                raise Rejected(rc)
            await self._call(PUBREL, struct.pack("!H", mid), (PUBCOMP, mid))
            return
        raise Rejected(INVALID_TOPIC_ID)

    async def _subscribe_raw(self, flt: str, qos: int) -> int:
        ref = self._topic_ref(flt)
        mid = self._msg_id()
        if ref and ref[0] in (PREDEFINED, SHORT):
            tt, topic = ref[0], struct.pack("!H", ref[1])
        else:
            tt, topic = NORMAL, flt.encode()
        _, rsp = await self._call(SUBSCRIBE, bytes([_flags(qos=qos, topic_type=tt)]) + struct.pack("!H", mid) + topic, (SUBACK, mid))
        granted, tid, rc = _flag_qos(rsp[0]), struct.unpack("!H", rsp[1:3])[0], rsp[5]
        if rc != ACCEPTED:
            raise Rejected(rc)
        if tt == NORMAL and tid and "+" not in flt and "#" not in flt:
            self._names[tid] = flt
        return granted

    async def subscribe(self, flt: str, qos: int = 0, *, limit: Optional[Limit] = None) -> SnSubscription:
        """Subscribe to a topic name, a filter with + / #, a predefined or a short topic."""
        self._ready()
        if not valid_filter(flt):
            raise InvalidTopic(flt)
        qos = max(0, min(2, qos))
        await self._subscribe_raw(flt, qos)
        sub = SnSubscription(self, flt, limit or self.o.subscription_limit)
        self._subscriptions.add(sub)
        self._subs[flt] = qos
        return sub

    async def unsubscribe(self, flt: str) -> None:
        self._ready()
        self._subs.pop(flt, None)
        for s in [s for s in self._subscriptions if s.filter == flt]:
            s.close()
        ref = self._topic_ref(flt)
        mid = self._msg_id()
        if ref and ref[0] == PREDEFINED:
            tt, topic = PREDEFINED, struct.pack("!H", ref[1])
        else:
            tt, topic = NORMAL, flt.encode()
        await self._call(UNSUBSCRIBE, bytes([_flags(topic_type=tt)]) + struct.pack("!H", mid) + topic, (UNSUBACK, mid))

    async def sleep(self, duration: float) -> None:
        """Tell the gateway we sleep; it buffers our messages. `wake()` fetches
        them, `reconnect()` makes us active again."""
        self._ready()
        await self._call(DISCONNECT, struct.pack("!H", max(1, min(int(duration), 65535))), (DISCONNECT,))
        self.state = "asleep"

    async def wake(self) -> None:
        """While asleep: collect buffered messages and stay asleep."""
        if self.state != "asleep":
            raise NotSupported("wake() while not asleep")
        await self._call(PINGREQ, self.o.client_id.encode(), (PINGRESP,))

    async def disconnect(self) -> None:
        try:
            if self.state in ("active", "asleep"):
                await self._call(DISCONNECT, b"", (DISCONNECT,))
        except asyncio.TimeoutError:
            pass
        finally:
            self.state = "closed"
            if self._keeper:
                self._keeper.cancel()
            for s in list(self._subscriptions):
                s.close()
            if self._t:
                self._t.close()

    async def __aenter__(self) -> SnClient:
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self.disconnect()

    async def _keep_alive(self) -> None:
        every = max(0.5, self.o.keep_alive * 0.75)
        backoff = 0.5
        while self.state != "closed":
            wait = backoff if self.state == "lost" else every
            try:
                await asyncio.wait_for(self._lost.wait(), wait)
            except asyncio.TimeoutError:
                pass
            self._lost.clear()
            if self.state == "active":
                try:
                    await self._call(PINGREQ, b"", (PINGRESP,))
                except asyncio.TimeoutError:
                    if self.state == "active":
                        log.debug("mqtt-sn: gateway stopped answering")
                        self.state = "lost"
            elif self.state == "lost" and self.o.reconnect:
                try:
                    await self.reconnect()
                    backoff = 0.5
                except (asyncio.TimeoutError, ConnectRejected, OSError, Rejected) as e:
                    log.debug("mqtt-sn: reconnect failed: %s", e)
                    if self.state != "closed":
                        self.state = "lost"
                    backoff = min(backoff * 2, 30)
