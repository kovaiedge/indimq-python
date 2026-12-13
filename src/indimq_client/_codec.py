"""MQTT 3.1.1 and 5.0 packet encoding and decoding (client side)."""

from __future__ import annotations

import struct
from dataclasses import dataclass, field, fields
from enum import IntEnum
from typing import Any, List, Optional, Tuple, Union

from .errors import ProtocolError

V311 = 4
V5 = 5


class QoS(IntEnum):
    AT_MOST_ONCE = 0
    AT_LEAST_ONCE = 1
    EXACTLY_ONCE = 2


# Packet types
CONNECT, CONNACK, PUBLISH, PUBACK, PUBREC, PUBREL, PUBCOMP = 1, 2, 3, 4, 5, 6, 7
SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PINGREQ, PINGRESP, DISCONNECT, AUTH = 8, 9, 10, 11, 12, 13, 14, 15

# ------------------------------------------------------------------ primitives


def encode_varint(n: int) -> bytes:
    if n < 0 or n > 268_435_455:
        raise ProtocolError(f"variable byte integer out of range: {n}")
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            b |= 0x80
        out.append(b)
        if not n:
            return bytes(out)


def decode_varint(buf, pos: int) -> Tuple[Optional[int], int]:
    """Returns (value, new_pos), or (None, pos) if more bytes are needed."""
    mult, value = 1, 0
    for i in range(4):
        if pos + i >= len(buf):
            return None, pos
        b = buf[pos + i]
        value += (b & 0x7F) * mult
        if not b & 0x80:
            return value, pos + i + 1
        mult *= 128
    raise ProtocolError("malformed variable byte integer")


def _str(s: str) -> bytes:
    b = s.encode("utf-8")
    if len(b) > 65535:
        raise ProtocolError("string longer than 65535 bytes")
    return struct.pack("!H", len(b)) + b


def _bin(b: bytes) -> bytes:
    if len(b) > 65535:
        raise ProtocolError("binary field longer than 65535 bytes")
    return struct.pack("!H", len(b)) + bytes(b)


class _Reader:
    __slots__ = ("b", "p", "end")

    def __init__(self, b: Union[bytes, bytearray], p: int = 0, end: Optional[int] = None):
        self.b, self.p = b, p
        self.end = len(b) if end is None else end

    def need(self, n: int) -> None:
        if self.p + n > self.end:
            raise ProtocolError("packet too short")

    def u8(self) -> int:
        self.need(1)
        v = self.b[self.p]
        self.p += 1
        return v

    def u16(self) -> int:
        self.need(2)
        v = struct.unpack_from("!H", self.b, self.p)[0]
        self.p += 2
        return v

    def u32(self) -> int:
        self.need(4)
        v = struct.unpack_from("!I", self.b, self.p)[0]
        self.p += 4
        return v

    def varint(self) -> int:
        v, p = decode_varint(self.b, self.p)
        if v is None or p > self.end:
            raise ProtocolError("packet too short")
        self.p = p
        return v

    def bin(self) -> bytes:
        n = self.u16()
        self.need(n)
        v = bytes(self.b[self.p : self.p + n])
        self.p += n
        return v

    def str(self) -> str:
        try:
            return self.bin().decode("utf-8")
        except UnicodeDecodeError as e:
            raise ProtocolError("invalid UTF-8 string") from e

    def rest(self) -> bytes:
        v = bytes(self.b[self.p : self.end])
        self.p = self.end
        return v

    def left(self) -> int:
        return self.end - self.p


# ------------------------------------------------------------------ properties

_BYTE, _U16, _U32, _VARINT, _STR, _BIN, _PAIR = range(7)

# id: (attribute, type)
_PROPS = {
    0x01: ("payload_format_indicator", _BYTE),
    0x02: ("message_expiry_interval", _U32),
    0x03: ("content_type", _STR),
    0x08: ("response_topic", _STR),
    0x09: ("correlation_data", _BIN),
    0x0B: ("subscription_identifiers", _VARINT),
    0x11: ("session_expiry_interval", _U32),
    0x12: ("assigned_client_identifier", _STR),
    0x13: ("server_keep_alive", _U16),
    0x15: ("authentication_method", _STR),
    0x16: ("authentication_data", _BIN),
    0x17: ("request_problem_information", _BYTE),
    0x18: ("will_delay_interval", _U32),
    0x19: ("request_response_information", _BYTE),
    0x1A: ("response_information", _STR),
    0x1C: ("server_reference", _STR),
    0x1F: ("reason_string", _STR),
    0x21: ("receive_maximum", _U16),
    0x22: ("topic_alias_maximum", _U16),
    0x23: ("topic_alias", _U16),
    0x24: ("maximum_qos", _BYTE),
    0x25: ("retain_available", _BYTE),
    0x26: ("user_properties", _PAIR),
    0x27: ("maximum_packet_size", _U32),
    0x28: ("wildcard_subscription_available", _BYTE),
    0x29: ("subscription_identifier_available", _BYTE),
    0x2A: ("shared_subscription_available", _BYTE),
}
_BY_NAME = {name: (pid, t) for pid, (name, t) in _PROPS.items()}


@dataclass
class Properties:
    """MQTT 5 properties. Unset fields are None; lists are empty."""

    payload_format_indicator: Optional[int] = None
    message_expiry_interval: Optional[int] = None
    content_type: Optional[str] = None
    response_topic: Optional[str] = None
    correlation_data: Optional[bytes] = None
    subscription_identifiers: List[int] = field(default_factory=list)
    session_expiry_interval: Optional[int] = None
    assigned_client_identifier: Optional[str] = None
    server_keep_alive: Optional[int] = None
    authentication_method: Optional[str] = None
    authentication_data: Optional[bytes] = None
    request_problem_information: Optional[int] = None
    will_delay_interval: Optional[int] = None
    request_response_information: Optional[int] = None
    response_information: Optional[str] = None
    server_reference: Optional[str] = None
    reason_string: Optional[str] = None
    receive_maximum: Optional[int] = None
    topic_alias_maximum: Optional[int] = None
    topic_alias: Optional[int] = None
    maximum_qos: Optional[int] = None
    retain_available: Optional[int] = None
    user_properties: List[Tuple[str, str]] = field(default_factory=list)
    maximum_packet_size: Optional[int] = None
    wildcard_subscription_available: Optional[int] = None
    subscription_identifier_available: Optional[int] = None
    shared_subscription_available: Optional[int] = None

    def is_empty(self) -> bool:
        for f in fields(self):
            v = getattr(self, f.name)
            if v is not None and v != []:
                return False
        return True

    def copy(self) -> Properties:
        p = Properties(**{f.name: getattr(self, f.name) for f in fields(self)})
        p.user_properties = list(self.user_properties)
        p.subscription_identifiers = list(self.subscription_identifiers)
        return p

    def encode(self) -> bytes:
        out = bytearray()
        for f in fields(self):
            v = getattr(self, f.name)
            if v is None or v == []:
                continue
            pid, t = _BY_NAME[f.name]
            items = v if t in (_PAIR, _VARINT) and isinstance(v, list) else [v]
            for item in items:
                out += encode_varint(pid)
                if t == _BYTE:
                    out.append(item)
                elif t == _U16:
                    out += struct.pack("!H", item)
                elif t == _U32:
                    out += struct.pack("!I", item)
                elif t == _VARINT:
                    out += encode_varint(item)
                elif t == _STR:
                    out += _str(item)
                elif t == _BIN:
                    out += _bin(item)
                else:
                    out += _str(item[0]) + _str(item[1])
        return encode_varint(len(out)) + bytes(out)

    @staticmethod
    def decode(r: _Reader) -> Properties:
        n = r.varint()
        r.need(n)
        end = r.p + n
        p = Properties()
        sub = _Reader(r.b, r.p, end)
        while sub.p < end:
            pid = sub.varint()
            if pid not in _PROPS:
                raise ProtocolError(f"unknown property 0x{pid:02X}")
            name, t = _PROPS[pid]
            v: Any
            if t == _BYTE:
                v = sub.u8()
            elif t == _U16:
                v = sub.u16()
            elif t == _U32:
                v = sub.u32()
            elif t == _VARINT:
                v = sub.varint()
            elif t == _STR:
                v = sub.str()
            elif t == _BIN:
                v = sub.bin()
            else:
                v = (sub.str(), sub.str())
            if t == _PAIR or name == "subscription_identifiers":
                getattr(p, name).append(v)
            else:
                setattr(p, name, v)
        r.p = end
        return p


# ------------------------------------------------------------------ packets


@dataclass
class Publish:
    topic: str
    payload: bytes = b""
    qos: int = 0
    retain: bool = False
    dup: bool = False
    pkid: int = 0
    props: Optional[Properties] = None


@dataclass
class ConnAck:
    session_present: bool
    code: int
    props: Properties


@dataclass
class Ack:
    """PUBACK, PUBREC, PUBREL or PUBCOMP."""

    kind: int
    pkid: int
    reason: int = 0


@dataclass
class SubAck:
    pkid: int
    codes: List[int]


@dataclass
class UnsubAck:
    pkid: int
    codes: List[int]


@dataclass
class Disconnect:
    reason: int = 0
    props: Optional[Properties] = None


@dataclass
class Simple:
    """PINGREQ, PINGRESP or AUTH."""

    kind: int


Packet = Union[Publish, ConnAck, Ack, SubAck, UnsubAck, Disconnect, Simple]


def _frame(first: int, body: bytes) -> bytes:
    return bytes([first]) + encode_varint(len(body)) + body


def encode_connect(
    version: int,
    client_id: str,
    keep_alive: int,
    clean_start: bool,
    username: Optional[str] = None,
    password: Optional[bytes] = None,
    will: Optional[Tuple[str, bytes, int, bool, Optional[Properties]]] = None,
    props: Optional[Properties] = None,
) -> bytes:
    flags = 0x02 if clean_start else 0
    if will:
        flags |= 0x04 | (will[2] << 3) | (0x20 if will[3] else 0)
    if username is not None:
        flags |= 0x80
    if password is not None:
        flags |= 0x40
    body = bytearray(_str("MQTT") + bytes([version, flags]) + struct.pack("!H", keep_alive))
    if version == V5:
        body += (props or Properties()).encode()
    body += _str(client_id)
    if will:
        if version == V5:
            body += (will[4] or Properties()).encode()
        body += _str(will[0]) + _bin(will[1])
    if username is not None:
        body += _str(username)
    if password is not None:
        body += _bin(password)
    return _frame(CONNECT << 4, bytes(body))


def encode_publish(p: Publish, version: int) -> bytes:
    first = (PUBLISH << 4) | (0x08 if p.dup else 0) | (p.qos << 1) | (0x01 if p.retain else 0)
    body = bytearray(_str(p.topic))
    if p.qos > 0:
        body += struct.pack("!H", p.pkid)
    if version == V5:
        body += (p.props or Properties()).encode()
    body += p.payload
    return _frame(first, bytes(body))


def encode_ack(kind: int, pkid: int, version: int, reason: int = 0) -> bytes:
    first = (kind << 4) | (0x02 if kind == PUBREL else 0)
    body = struct.pack("!H", pkid)
    if version == V5 and reason:
        body += bytes([reason])
    return _frame(first, body)


def encode_subscribe(pkid: int, filters: List[Tuple[str, int]], version: int, props: Optional[Properties] = None) -> bytes:
    """`filters`: (filter, options byte). Options: QoS | no_local<<2 | rap<<3 | retain_handling<<4."""
    body = bytearray(struct.pack("!H", pkid))
    if version == V5:
        body += (props or Properties()).encode()
    for f, opts in filters:
        body += _str(f) + bytes([opts if version == V5 else opts & 0x03])
    return _frame((SUBSCRIBE << 4) | 0x02, bytes(body))


def encode_unsubscribe(pkid: int, filters: List[str], version: int) -> bytes:
    body = bytearray(struct.pack("!H", pkid))
    if version == V5:
        body += Properties().encode()
    for f in filters:
        body += _str(f)
    return _frame((UNSUBSCRIBE << 4) | 0x02, bytes(body))


def encode_pingreq() -> bytes:
    return bytes([PINGREQ << 4, 0])


def encode_disconnect(version: int, reason: int = 0) -> bytes:
    if version == V5 and reason:
        return _frame(DISCONNECT << 4, bytes([reason]))
    return bytes([DISCONNECT << 4, 0])


def decode(buf: bytearray, version: int, max_size: int) -> Tuple[Optional[Packet], int]:
    """Decode one packet from the front of `buf`. Returns (packet, bytes consumed),
    or (None, 0) if the packet is not complete yet."""
    if len(buf) < 2:
        return None, 0
    length, pos = decode_varint(buf, 1)
    if length is None:
        return None, 0
    total = pos + length
    if total > max_size:
        raise ProtocolError(f"packet of {total} bytes is over the limit of {max_size}")
    if len(buf) < total:
        return None, 0
    first = buf[0]
    kind, flags = first >> 4, first & 0x0F
    r = _Reader(buf, pos, total)
    v5 = version == V5
    if kind == PUBLISH:
        qos = (flags >> 1) & 0x03
        if qos == 3:
            raise ProtocolError("PUBLISH with QoS 3")
        topic = r.str()
        pkid = r.u16() if qos else 0
        props = Properties.decode(r) if v5 else None
        return Publish(topic, r.rest(), qos, bool(flags & 1), bool(flags & 8), pkid, props), total
    if kind == CONNACK:
        sp = r.u8() & 1
        code = r.u8()
        props = Properties.decode(r) if v5 and r.left() else Properties()
        return ConnAck(bool(sp), code, props), total
    if kind in (PUBACK, PUBREC, PUBREL, PUBCOMP):
        pkid = r.u16()
        reason = r.u8() if r.left() else 0
        return Ack(kind, pkid, reason), total
    if kind in (SUBACK, UNSUBACK):
        pkid = r.u16()
        if v5:
            Properties.decode(r)
        codes = list(r.rest())
        return (SubAck if kind == SUBACK else UnsubAck)(pkid, codes), total
    if kind in (PINGRESP, PINGREQ):
        return Simple(kind), total
    if kind == DISCONNECT:
        reason = r.u8() if r.left() else 0
        props = Properties.decode(r) if v5 and r.left() else None
        return Disconnect(reason, props), total
    if kind == AUTH:
        return Simple(AUTH), total
    raise ProtocolError(f"unexpected packet type {kind} from the server")


# ------------------------------------------------------------------ topics


def valid_topic(t: str) -> bool:
    return 0 < len(t.encode("utf-8")) <= 65535 and "+" not in t and "#" not in t and "\0" not in t


def valid_filter(f: str) -> bool:
    if not f or len(f.encode("utf-8")) > 65535 or "\0" in f:
        return False
    levels = f.split("/")
    for i, lvl in enumerate(levels):
        if "#" in lvl and (lvl != "#" or i != len(levels) - 1):
            return False
        if "+" in lvl and lvl != "+":
            return False
    if f.startswith("$share/"):
        parts = f.split("/", 2)
        return len(parts) == 3 and parts[1] != "" and "+" not in parts[1] and "#" not in parts[1] and parts[2] != ""
    return True


def strip_share(f: str) -> str:
    if f.startswith("$share/"):
        parts = f.split("/", 2)
        return parts[2] if len(parts) == 3 else f
    return f


def matches(flt: str, topic: str) -> bool:
    """Does `topic` match the filter `flt` (with + and # wildcards)?"""
    if topic.startswith("$") and (flt.startswith("+") or flt.startswith("#")):
        return False
    fl, tl = flt.split("/"), topic.split("/")
    for i, f in enumerate(fl):
        if f == "#":
            return True
        if i >= len(tl):
            return False
        if f != "+" and f != tl[i]:
            return False
    return len(fl) == len(tl)
