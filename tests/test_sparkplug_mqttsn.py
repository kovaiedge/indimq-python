"""Sparkplug B edge node and MQTT-SN client against a real broker."""

import asyncio

import pytest
from test_client import FAST, nothing, recv, run, start_broker_on

from indimq_client import Client, NotConnected
from indimq_client.mqttsn import SnClient, SnOptions, publish_qos_neg1
from indimq_client.sparkplug import DataType, EdgeNode, Payload, metric


async def from_node(sub):
    """Next message from the node (the host also sees its own NCMD/DCMD)."""
    while True:
        m = await recv(sub)
        if "CMD/" not in m.topic:
            return m, Payload.decode(m.payload)


def bd(p):
    return p.metric("bdSeq").value


def test_sparkplug_edge_node(own_broker):
    async def main():
        host = await Client(own_broker.tcp, client_id="host", reconnect=FAST).connect()
        hs = await host.subscribe("spBv1.0/plant1/#", qos=1)
        node = await EdgeNode(own_broker.tcp, "plant1", "gw7", reconnect=FAST).connect()
        with pytest.raises(NotConnected):
            await node.data([metric("x", 1)])
        await node.birth([metric("Temperature", 21.5)])
        await node.device_birth("pump", [metric("Speed", 1450, DataType.INT32)])
        await node.data([metric("Temperature", 22.0)])
        await node.device_data("pump", [metric("Speed", -3, DataType.INT32)])

        m, p = await from_node(hs)
        assert (m.topic, p.seq, bd(p)) == ("spBv1.0/plant1/NBIRTH/gw7", 0, 0)
        assert p.metric("Node Control/Rebirth").value is False and p.metric("Temperature").value == 21.5
        got = [(m.topic, p.seq) for m, p in [await from_node(hs) for _ in range(3)]]
        assert got == [("spBv1.0/plant1/DBIRTH/gw7/pump", 1), ("spBv1.0/plant1/NDATA/gw7", 2), ("spBv1.0/plant1/DDATA/gw7/pump", 3)]

        rebirth = Payload(metrics=[metric("Node Control/Rebirth", True)])
        await host.publish("spBv1.0/plant1/NCMD/gw7", rebirth.encode(), qos=1)
        m, p = await from_node(hs)
        assert (m.topic, p.seq) == ("spBv1.0/plant1/NBIRTH/gw7", 0)
        assert (await from_node(hs))[0].topic == "spBv1.0/plant1/DBIRTH/gw7/pump"
        await host.publish("spBv1.0/plant1/DCMD/gw7/pump", Payload(metrics=[metric("Speed", 900, DataType.INT32)]).encode(), qos=1)
        cmd = await asyncio.wait_for(node.commands().__anext__(), 5)
        assert (cmd.device, cmd.payload.metrics[0].value) == ("pump", 900)

        # Broker restart: the node comes back with the next bdSeq and births again.
        # bdSeq goes up with every CONNECT attempt (also failed ones while the
        # broker was down). The host may resubscribe after that NBIRTH, so it
        # asks for a rebirth, as a Sparkplug host application does.
        own_broker.stop()
        start_broker_on(own_broker)
        hs = await host.subscribe("spBv1.0/plant1/#", qos=1)  # the new broker lost our session
        for _ in range(500):
            if node.is_born:
                break
            await asyncio.sleep(0.02)
        assert node.is_born and node.bd_seq >= 1
        await host.publish("spBv1.0/plant1/NCMD/gw7", rebirth.encode(), qos=1)
        m, p = await from_node(hs)
        while m.topic != "spBv1.0/plant1/NBIRTH/gw7":
            m, p = await from_node(hs)
        assert (bd(p), p.seq) == (node.bd_seq, 0)
        assert (await from_node(hs))[0].topic == "spBv1.0/plant1/DBIRTH/gw7/pump"

        await node.device_death("pump")
        m, p = await from_node(hs)
        while "BIRTH" in m.topic:  # a second birth may still be in flight
            m, p = await from_node(hs)
        assert m.topic == "spBv1.0/plant1/DDEATH/gw7/pump"
        await node.disconnect()
        m, p = await from_node(hs)
        while "BIRTH" in m.topic:
            m, p = await from_node(hs)
        assert (m.topic, bd(p)) == ("spBv1.0/plant1/NDEATH/gw7", node.bd_seq)
        await host.disconnect()

    run(main())


def test_mqttsn_client(broker):
    if not broker.sn:
        pytest.skip("needs indimqd")

    async def main():
        tcp = await Client(broker.tcp, client_id="sn-watch").connect()
        ts = await tcp.subscribe(["plant/#", "ab"], qos=2)
        o = SnOptions("sensor-9", predefined={"plant/line1/temperature": 100}, will=("plant/status/sensor-9", b"offline", 1, False))
        sn = await SnClient.connect(broker.sn, o)
        assert sn.is_active

        await sn.publish("plant/line1/pressure", "1.2", qos=1)
        await sn.publish("plant/line1/temperature", "21.5", qos=2)
        await sn.publish("ab", "short", qos=0)
        got = [(m.topic, m.text) for m in [await recv(ts) for _ in range(3)]]
        assert got == [("plant/line1/pressure", "1.2"), ("plant/line1/temperature", "21.5"), ("ab", "short")]

        sub = await sn.subscribe("cmd/#", qos=1)
        await tcp.publish("cmd/sensor-9/rate", "5s", qos=1)
        m = await recv(sub)
        assert (m.topic, m.payload, m.qos) == ("cmd/sensor-9/rate", b"5s", 1)

        await sn.sleep(30)
        assert not sn.is_active
        with pytest.raises(NotConnected):
            await sn.publish("x/y", "z")
        await tcp.publish("cmd/sensor-9/rate", "10s", qos=1)
        await asyncio.sleep(0.2)
        assert sub.try_recv() is None, "buffered while asleep"
        await sn.wake()
        assert (await recv(sub)).payload == b"10s"
        await sn.reconnect()
        assert sn.is_active

        await publish_qos_neg1(broker.sn, 100, "-1")
        m = await recv(ts)
        assert (m.topic, m.text) == ("plant/line1/temperature", "-1")

        await sn.disconnect()
        await nothing(ts)  # clean disconnect: no will
        await tcp.disconnect()

    run(main())
