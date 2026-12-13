"""Sparkplug B edge nodes, with a small built-in protobuf codec (no extra
dependencies).

`EdgeNode` takes care of the parts of the Sparkplug B 3.0 spec that are easy
to get wrong:

* NDEATH as the MQTT will, with a `bdSeq` that goes up on every connection;
* NBIRTH with `bdSeq` and `Node Control/Rebirth`, then DBIRTH per device;
* the `seq` counter (0 on NBIRTH, then 1..255 wrapping) across NDATA, DBIRTH,
  DDATA and DDEATH;
* rebirth on reconnect and on an NCMD `Node Control/Rebirth = true`;
* no stale data: publishing while offline fails instead of queueing.

```python
node = EdgeNode("mqtt://localhost:1883", "plant1", "gateway-7")
await node.connect()
await node.birth([metric("Temperature", 21.5), metric("Running", True)])
await node.device_birth("pump-1", [metric("Speed", 1450, DataType.INT32)])
await node.data([metric("Temperature", 21.7)])
async for cmd in node.commands():
    ...
```

Datasets, templates and property sets are not decoded; their fields are
skipped.
"""

from __future__ import annotations

import asyncio
import struct
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

from .client import Client, Will
from .errors import InvalidTopic, NotConnected, ProtocolError

NAMESPACE = "spBv1.0"
REBIRTH = "Node Control/Rebirth"


class DataType(IntEnum):
    INT8 = 1
    INT16 = 2
    INT32 = 3
    INT64 = 4
    UINT8 = 5
    UINT16 = 6
    UINT32 = 7
    UINT64 = 8
    FLOAT = 9
    DOUBLE = 10
    BOOLEAN = 11
    STRING = 12
    DATETIME = 13
    TEXT = 14
    UUID = 15
    DATASET = 16
    BYTES = 17
    FILE = 18
    TEMPLATE = 19


_INT32 = {DataType.INT8, DataType.INT16, DataType.INT32, DataType.UINT8, DataType.UINT16, DataType.UINT32}
_INT64 = {DataType.INT64, DataType.UINT64, DataType.DATETIME}
_SIGNED: Dict[int, int] = {DataType.INT8: 8, DataType.INT16: 16, DataType.INT32: 32, DataType.INT64: 64}
_STRINGS = {DataType.STRING, DataType.TEXT, DataType.UUID}


def now_ms() -> int:
    return int(time.time() * 1000)


@dataclass
class Metric:
    name: Optional[str] = None
    value: Any = None
    datatype: Optional[int] = None
    alias: Optional[int] = None
    timestamp: Optional[int] = None
    is_historical: Optional[bool] = None
    is_transient: Optional[bool] = None
    is_null: Optional[bool] = None


@dataclass
class Payload:
    timestamp: Optional[int] = None
    metrics: List[Metric] = field(default_factory=list)
    seq: Optional[int] = None
    uuid: Optional[str] = None
    body: Optional[bytes] = None

    def metric(self, name: str) -> Optional[Metric]:
        return next((m for m in self.metrics if m.name == name), None)

    def encode(self) -> bytes:
        out = bytearray()
        if self.timestamp is not None:
            out += _key(1, 0) + _uvarint(self.timestamp)
        for m in self.metrics:
            out += _len_field(2, _encode_metric(m))
        if self.seq is not None:
            out += _key(3, 0) + _uvarint(self.seq)
        if self.uuid is not None:
            out += _len_field(4, self.uuid.encode())
        if self.body is not None:
            out += _len_field(5, self.body)
        return bytes(out)

    @staticmethod
    def decode(b: bytes) -> Payload:
        p = Payload()
        for num, wt, v in _fields(b):
            if num == 1 and wt == 0:
                p.timestamp = v
            elif num == 2 and wt == 2:
                p.metrics.append(_decode_metric(v))
            elif num == 3 and wt == 0:
                p.seq = v
            elif num == 4 and wt == 2:
                p.uuid = v.decode()
            elif num == 5 and wt == 2:
                p.body = v
        return p


def metric(name: str, value: Any, datatype: Optional[int] = None, *, alias: Optional[int] = None, timestamp: Optional[int] = None) -> Metric:
    """A metric with the current time. The data type is inferred if not given:
    bool -> Boolean, int -> Int64, float -> Double, str -> String, bytes -> Bytes."""
    if datatype is None:
        if isinstance(value, bool):
            datatype = DataType.BOOLEAN
        elif isinstance(value, int):
            datatype = DataType.INT64
        elif isinstance(value, float):
            datatype = DataType.DOUBLE
        elif isinstance(value, str):
            datatype = DataType.STRING
        elif isinstance(value, (bytes, bytearray)):
            datatype = DataType.BYTES
        else:
            raise TypeError(f"cannot infer a Sparkplug data type for {type(value).__name__}; pass datatype=")
    return Metric(name=name, value=value, datatype=int(datatype), alias=alias, timestamp=now_ms() if timestamp is None else timestamp)


# ------------------------------------------------------------------ protobuf


def _uvarint(n: int) -> bytes:
    out = bytearray()
    n &= (1 << 64) - 1
    while True:
        b = n & 0x7F
        n >>= 7
        out.append(b | (0x80 if n else 0))
        if not n:
            return bytes(out)


def _key(num: int, wt: int) -> bytes:
    return _uvarint((num << 3) | wt)


def _len_field(num: int, data: bytes) -> bytes:
    return _key(num, 2) + _uvarint(len(data)) + data


def _fields(b: bytes):
    i, n = 0, len(b)

    def varint() -> int:
        nonlocal i
        shift = v = 0
        while True:
            if i >= n:
                raise ProtocolError("truncated protobuf")
            x = b[i]
            i += 1
            v |= (x & 0x7F) << shift
            if not x & 0x80:
                return v
            shift += 7

    while i < n:
        k = varint()
        num, wt = k >> 3, k & 7
        if wt == 0:
            yield num, wt, varint()
        elif wt == 1:
            yield num, wt, b[i : i + 8]
            i += 8
        elif wt == 2:
            ln = varint()
            yield num, wt, b[i : i + ln]
            i += ln
        elif wt == 5:
            yield num, wt, b[i : i + 4]
            i += 4
        else:
            raise ProtocolError(f"unsupported protobuf wire type {wt}")
    if i > n:
        raise ProtocolError("truncated protobuf")


def _encode_metric(m: Metric) -> bytes:
    out = bytearray()
    if m.name is not None:
        out += _len_field(1, m.name.encode())
    if m.alias is not None:
        out += _key(2, 0) + _uvarint(m.alias)
    if m.timestamp is not None:
        out += _key(3, 0) + _uvarint(m.timestamp)
    if m.datatype is not None:
        out += _key(4, 0) + _uvarint(m.datatype)
    for num, flag in ((5, m.is_historical), (6, m.is_transient), (7, m.is_null)):
        if flag is not None:
            out += _key(num, 0) + _uvarint(int(flag))
    v, dt = m.value, m.datatype
    if v is None or m.is_null:
        return bytes(out)
    if dt in _INT32:
        out += _key(10, 0) + _uvarint(int(v) & 0xFFFFFFFF)
    elif dt in _INT64:
        out += _key(11, 0) + _uvarint(int(v) & 0xFFFFFFFFFFFFFFFF)
    elif dt == DataType.FLOAT:
        out += _key(12, 5) + struct.pack("<f", float(v))
    elif dt == DataType.DOUBLE:
        out += _key(13, 1) + struct.pack("<d", float(v))
    elif dt == DataType.BOOLEAN:
        out += _key(14, 0) + _uvarint(int(bool(v)))
    elif dt in _STRINGS:
        out += _len_field(15, str(v).encode())
    elif dt in (DataType.BYTES, DataType.FILE):
        out += _len_field(16, bytes(v))
    else:
        raise ProtocolError(f"encoding Sparkplug data type {dt} is not supported")
    return bytes(out)


def _signed(v: int, bits: int) -> int:
    v &= (1 << bits) - 1
    return v - (1 << bits) if v >> (bits - 1) else v


def _decode_metric(b: bytes) -> Metric:
    m = Metric()
    raw: Dict[int, Tuple[int, Any]] = {}
    for num, wt, v in _fields(b):
        if num == 1:
            m.name = bytes(v).decode()
        elif num == 2:
            m.alias = v
        elif num == 3:
            m.timestamp = v
        elif num == 4:
            m.datatype = v
        elif num == 5:
            m.is_historical = bool(v)
        elif num == 6:
            m.is_transient = bool(v)
        elif num == 7:
            m.is_null = bool(v)
        elif 10 <= num <= 16:
            raw[num] = (wt, v)
    dt = m.datatype
    for num, (_wt, v) in raw.items():
        if num in (10, 11):
            bits = _SIGNED.get(dt) if dt is not None else None
            m.value = _signed(v, bits) if bits else v
        elif num == 12:
            m.value = struct.unpack("<f", bytes(v))[0]
        elif num == 13:
            m.value = struct.unpack("<d", bytes(v))[0]
        elif num == 14:
            m.value = bool(v)
        elif num == 15:
            m.value = bytes(v).decode()
        elif num == 16:
            m.value = bytes(v)
    return m


# ------------------------------------------------------------------ edge node


@dataclass
class Command:
    """An NCMD (device is None) or DCMD for this node."""

    device: Optional[str]
    payload: Payload


def _check_id(s: str) -> None:
    if not s or any(ch in s for ch in "/+#"):
        raise InvalidTopic(s)


class EdgeNode:
    """A Sparkplug B edge node. Extra keyword arguments go to `Client`
    (credentials, tls, keep_alive, reconnect, ...). The node sets the client id
    (default `<group>-<node>`), the will, clean start and an offline queue of 0."""

    def __init__(self, url: str, group_id: str, edge_node_id: str, **client_kw: Any):
        _check_id(group_id)
        _check_id(edge_node_id)
        self.group, self.node = group_id, edge_node_id
        self._counter = 0
        self.bd_seq = 0
        """bdSeq of the current connection."""
        self._seq = 0
        self._born = False
        self._node_birth: Optional[List[Metric]] = None
        self._devices: Dict[str, List[Metric]] = {}
        self._commands: asyncio.Queue[Command] = asyncio.Queue()
        client_kw.setdefault("client_id", f"{group_id}-{edge_node_id}")
        client_kw.update(clean_start=True, offline_queue=0, will=self._next_will)
        self.client = Client(url, **client_kw)
        self._task: Optional[asyncio.Task] = None

    def topic(self, kind: str, device: Optional[str] = None) -> str:
        base = f"{NAMESPACE}/{self.group}/{kind}/{self.node}"
        return f"{base}/{device}" if device else base

    def _bd_metric(self) -> Metric:
        return metric("bdSeq", self.bd_seq, DataType.INT64)

    def _next_will(self) -> Will:
        self.bd_seq = self._counter % 256
        self._counter += 1
        death = Payload(timestamp=now_ms(), metrics=[self._bd_metric()])
        return Will(self.topic("NDEATH"), death.encode(), qos=1)

    @property
    def is_born(self) -> bool:
        return self._born

    async def connect(self) -> EdgeNode:
        """Connect and subscribe to NCMD/DCMD. Call `birth` next."""
        events = self.client.events()
        await self.client.connect()
        ncmd = await self.client.subscribe(self.topic("NCMD"), qos=1)
        dcmd = await self.client.subscribe(self.topic("DCMD", "+"), qos=1)
        self._task = asyncio.ensure_future(self._watch(events, ncmd, dcmd))
        return self

    async def _watch(self, events, ncmd, dcmd) -> None:
        async def on_events() -> None:
            async for e in events:
                if e.kind == "connected":
                    try:
                        self._rebirth()
                    except Exception:
                        pass
                elif e.kind == "disconnected":
                    self._born = False
                elif e.kind == "closed":
                    return

        async def on_cmd(sub, device_level: bool) -> None:
            async for m in sub:
                dev = m.topic.rsplit("/", 1)[-1] if device_level else None
                self._command(dev, m.payload)

        await asyncio.gather(on_events(), on_cmd(ncmd, False), on_cmd(dcmd, True))

    def _command(self, device: Optional[str], raw: bytes) -> None:
        try:
            p = Payload.decode(raw)
        except Exception:
            return
        if device is None:
            r = p.metric(REBIRTH)
            if r is not None and r.value is True:
                try:
                    self._rebirth()
                except NotConnected:
                    pass
                return
        self._commands.put_nowait(Command(device, p))

    async def commands(self) -> AsyncIterator[Command]:
        """NCMD/DCMD messages (rebirth requests are handled by the node)."""
        while True:
            yield await self._commands.get()

    def _send(self, kind: str, device: Optional[str], metrics: List[Metric], seq: int) -> None:
        p = Payload(timestamp=now_ms(), metrics=metrics, seq=seq)
        self.client.publish_nowait(self.topic(kind, device), p.encode())

    def _next_seq(self) -> int:
        self._seq = (self._seq + 1) % 256
        return self._seq

    async def birth(self, metrics: List[Metric]) -> None:
        """NBIRTH with these metrics (bdSeq and Node Control/Rebirth are added);
        kept and sent again on every rebirth."""
        self._node_birth = list(metrics)
        self._rebirth()

    def _rebirth(self) -> None:
        if self._node_birth is None:
            return
        if not self.client.is_connected:
            raise NotConnected("not connected")
        ms = [self._bd_metric()]
        if not any(m.name == REBIRTH for m in self._node_birth):
            ms.append(metric(REBIRTH, False))
        ms += [m for m in self._node_birth if m.name != "bdSeq"]
        self._seq = 0
        self._send("NBIRTH", None, ms, 0)
        self._born = True
        for dev, dm in self._devices.items():
            self._send("DBIRTH", dev, dm, self._next_seq())

    def _publish(self, kind: str, device: Optional[str], metrics: List[Metric]) -> None:
        if not self._born:
            raise NotConnected("no NBIRTH on this connection")
        if device is not None and kind != "DBIRTH" and device not in self._devices:
            raise ProtocolError(f"device '{device}' has no DBIRTH")
        self._send(kind, device, metrics, self._next_seq())

    async def data(self, metrics: List[Metric]) -> None:
        self._publish("NDATA", None, metrics)

    async def device_birth(self, device_id: str, metrics: List[Metric]) -> None:
        _check_id(device_id)
        self._devices[device_id] = list(metrics)
        self._publish("DBIRTH", device_id, metrics)

    async def device_data(self, device_id: str, metrics: List[Metric]) -> None:
        self._publish("DDATA", device_id, metrics)

    async def device_death(self, device_id: str) -> None:
        try:
            self._publish("DDEATH", device_id, [])
        finally:
            self._devices.pop(device_id, None)

    async def disconnect(self) -> None:
        """Publish NDEATH and disconnect (a clean disconnect suppresses the will)."""
        try:
            if self.client.is_connected:
                death = Payload(timestamp=now_ms(), metrics=[self._bd_metric()])
                await self.client.publish(self.topic("NDEATH"), death.encode(), qos=1)
        finally:
            self._born = False
            await self.client.disconnect()
            if self._task:
                self._task.cancel()

    async def __aenter__(self) -> EdgeNode:
        return await self.connect()

    async def __aexit__(self, *exc: Any) -> None:
        await self.disconnect()
