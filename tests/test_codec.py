"""Offline tests: codec, topics, URLs, limits, Sparkplug protobuf."""

import asyncio

import pytest

from indimq_client import InvalidUrl, Limit, NotSupported, Properties
from indimq_client import _codec as c
from indimq_client.client import Subscription
from indimq_client.sparkplug import DataType, Metric, Payload, metric
from indimq_client.transport import Endpoint


def test_varint():
    for n in (0, 127, 128, 16383, 16384, 2097151, 268435455):
        b = c.encode_varint(n)
        assert c.decode_varint(b, 0) == (n, len(b))
    assert c.decode_varint(b"\x80", 0) == (None, 0)


def test_publish_roundtrip_v5_and_v311():
    props = Properties(content_type="text/plain", response_topic="r/1", correlation_data=b"\x01\x02", message_expiry_interval=60)
    props.user_properties.append(("k", "v"))
    p = c.Publish("a/b", b"hello", 1, True, False, 7, props)
    for v in (c.V5, c.V311):
        buf = bytearray(c.encode_publish(p, v) + b"\xff")
        got, n = c.decode(buf, v, 1 << 20)
        assert n == len(buf) - 1
        assert (got.topic, got.payload, got.qos, got.retain, got.pkid) == ("a/b", b"hello", 1, True, 7)
        if v == c.V5:
            assert got.props == props
        else:
            assert got.props is None
    # Incomplete packets wait for more bytes; oversized ones are refused.
    whole = c.encode_publish(p, c.V5)
    assert c.decode(bytearray(whole[:-1]), c.V5, 1 << 20) == (None, 0)
    with pytest.raises(c.ProtocolError):
        c.decode(bytearray(whole), c.V5, 10)


def test_connect_encoding_has_flags():
    b = c.encode_connect(c.V5, "id", 30, True, "u", b"p", ("w", b"x", 1, True, None))
    assert b[0] == 0x10
    flags = b[2 + 2 + 4 + 1] if b[1] < 128 else None
    assert flags == 0x02 | 0x04 | 0x08 | 0x20 | 0x80 | 0x40


def test_topics():
    assert c.matches("a/+/c", "a/b/c") and c.matches("a/#", "a") and c.matches("#", "x/y")
    assert not c.matches("a/+", "a/b/c") and not c.matches("#", "$SYS/x") and not c.matches("+/x", "$SYS/x")
    assert c.valid_filter("$share/g/a/+") and not c.valid_filter("a/#/b") and not c.valid_filter("a+")
    assert c.strip_share("$share/g/a/+") == "a/+"
    assert c.valid_topic("a/b") and not c.valid_topic("a/+") and not c.valid_topic("")


def test_urls():
    assert Endpoint.parse("mqtt://h:1884") == Endpoint("tcp", "h", 1884)
    assert Endpoint.parse("localhost") == Endpoint("tcp", "localhost", 1883)
    assert Endpoint.parse("mqtts://h") == Endpoint("tls", "h", 8883)
    assert Endpoint.parse("wss://h") == Endpoint("wss", "h", 8084, "/mqtt")
    assert Endpoint.parse("ws://[::1]:80/x") == Endpoint("ws", "::1", 80, "/x")
    assert Endpoint.parse("unix:///run/x.sock") == Endpoint("unix", path="/run/x.sock")
    with pytest.raises(InvalidUrl):
        Endpoint.parse("gopher://h")
    with pytest.raises(NotSupported):
        Endpoint.parse("quic://h")


def test_limits():
    class Dummy:
        import itertools

        _ids = itertools.count()

        def _space_changed(self):
            pass

    def msgs(limit):
        s = Subscription(Dummy(), ["t"], limit)
        for i in range(5):
            s._push(c.Publish("t", str(i).encode()))
        return s

    s = msgs(Limit.drop_oldest(2))
    assert (len(s), s.dropped, s.try_recv().topic) == (2, 3, "t")
    s = msgs(Limit.drop_newest(2))
    assert (s.try_recv().payload, s.dropped) == (b"0", 3)
    s = msgs(Limit.block(2))
    assert (len(s), s.dropped, s._full_blocking()) == (5, 0, True)
    s = msgs(Limit.unbounded())
    assert len(s) == 5


def test_sparkplug_protobuf():
    # Golden bytes, written out from the Sparkplug B .proto by hand.
    p = Payload(timestamp=1, metrics=[Metric(name="a", value=True, datatype=DataType.BOOLEAN)], seq=0)
    assert p.encode() == bytes.fromhex("0801" + "1207" + "0a0161" + "200b" + "7001" + "1800")
    ms = [
        metric("i8", -5, DataType.INT8),
        metric("i32", -70000, DataType.INT32),
        metric("i64", -(2**40)),
        metric("u64", 2**63, DataType.UINT64),
        metric("f", 1.5, DataType.FLOAT),
        metric("d", 2.25),
        metric("s", "héllo"),
        metric("b", b"\x00\x01"),
        metric("t", False),
    ]
    back = Payload.decode(Payload(timestamp=5, metrics=ms, seq=9).encode())
    assert back.seq == 9 and back.timestamp == 5
    assert [m.value for m in back.metrics] == [-5, -70000, -(2**40), 2**63, 1.5, 2.25, "héllo", b"\x00\x01", False]


def test_publish_before_connect_queues():
    from indimq_client import Client, NotConnected, QueueFull

    async def main():
        cl = Client("mqtt://127.0.0.1:1", offline_queue=1)
        cl.publish_nowait("a", "1", qos=1)
        with pytest.raises(QueueFull):
            cl.publish_nowait("a", "2", qos=1)
        with pytest.raises(NotConnected):
            Client("mqtt://127.0.0.1:1", offline_queue=0).publish_nowait("a")

    asyncio.run(main())
