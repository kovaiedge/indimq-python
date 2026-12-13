"""The client against a real broker (see conftest.py)."""

import asyncio
import os
import tempfile
import threading

import pytest
from conftest import start_broker

from indimq_client import (
    V311,
    Client,
    ClientClosed,
    ConnectRejected,
    InvalidTopic,
    Limit,
    NotSupported,
    Reconnect,
    TlsOptions,
    Will,
)

FAST = Reconnect(initial=0.05, maximum=0.2, jitter=False)


def run(coro):
    return asyncio.run(asyncio.wait_for(coro, 60))


async def recv(sub, timeout=5.0):
    m = await asyncio.wait_for(sub.recv(), timeout)
    assert m is not None, "subscription closed"
    return m


async def nothing(sub, timeout=0.3):
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sub.recv(), timeout)


def test_publish_subscribe_all_qos(broker):
    async def main():
        for version in (5, V311):
            async with (
                Client(broker.tcp, client_id=f"sub{version}", version=version) as sub,
                Client(broker.tcp, client_id=f"pub{version}", version=version) as pub,
            ):
                s = await sub.subscribe(f"t{version}/+", qos=2)
                assert s.granted == [2]
                for q in (0, 1, 2):
                    await pub.publish(f"t{version}/{q}", f"m{q}", qos=q, content_type="text/plain", user_properties=[("k", "v")])
                    m = await recv(s)
                    assert (m.topic, m.text, m.qos) == (f"t{version}/{q}", f"m{q}", q)
                    if version == 5:
                        assert (m.content_type, m.user_property("k")) == ("text/plain", "v")
                    else:
                        assert m.properties is None
                await pub.publish(f"r{version}", "kept", qos=1, retain=True)
                r = await sub.subscribe(f"r{version}", qos=1)
                assert (await recv(r)).retain
                await s.close()
                await pub.publish(f"t{version}/x", "late")
                await nothing(r)
            with pytest.raises(ClientClosed):
                await sub.publish("a", "b")

    run(main())


def test_errors_and_options(broker):
    async def main():
        async with Client(broker.tcp, client_id="opts") as cl:
            with pytest.raises(InvalidTopic):
                await cl.publish("a/+", "x")
            with pytest.raises(InvalidTopic):
                await cl.subscribe("a/#/b")
            s = await cl.subscribe("echo", qos=1, no_local=True)
            await cl.publish("echo", "me", qos=1)
            await nothing(s)
        anon = await Client(broker.tcp).connect()
        assert anon.client_id and anon.server.assigned_client_id == anon.client_id
        await anon.disconnect()
        with pytest.raises(OSError):
            await Client("mqtt://127.0.0.1:1", reconnect=Reconnect.never()).connect()

    run(main())


def test_request_response(broker):
    async def main():
        async with Client(broker.tcp, client_id="svc") as svc, Client(broker.tcp, client_id="caller") as caller:
            calls = await svc.subscribe("svc/echo", qos=1)

            async def serve():
                async for req in calls:
                    await svc.respond(req, "echo:" + req.text, qos=1)

            task = asyncio.ensure_future(serve())
            a, b = await asyncio.gather(caller.request("svc/echo", "one"), caller.request("svc/echo", "two"))
            assert (a.text, b.text) == ("echo:one", "echo:two")
            with pytest.raises(asyncio.TimeoutError):
                await caller.request("svc/none", "?", timeout=0.2)
            task.cancel()
        async with Client(broker.tcp, client_id="old", version=V311) as old:
            with pytest.raises(NotSupported):
                await old.request("svc/echo", "x")

    run(main())


def test_subscription_limits(broker):
    async def main():
        async with Client(broker.tcp, client_id="lim", keep_alive=2) as cl, Client(broker.tcp, client_id="lim-pub") as pub:
            oldest = await cl.subscribe("lim/#", qos=1, limit=Limit.drop_oldest(10))
            newest = await cl.subscribe("lim/#", qos=1, limit=Limit.drop_newest(10))
            every = await cl.subscribe("lim/#", qos=1)
            for i in range(50):
                pub.publish_nowait("lim/x", str(i), qos=1)
            await pub.publish("lim/x", "end", qos=1)
            while (await recv(every)).text != "end":
                pass
            assert (len(oldest), oldest.dropped, (await recv(oldest)).text) == (10, 41, "41")
            assert (len(newest), newest.dropped, (await recv(newest)).text) == (10, 41, "0")
            for s in (oldest, newest, every):
                await s.close()

            slow = await cl.subscribe("slow/#", qos=1, limit=Limit.block(5))
            for i in range(200):
                pub.publish_nowait("slow/x", str(i), qos=1)
            await asyncio.sleep(5)
            assert cl.is_connected, "a paused client keeps its connection"
            assert len(slow) <= 64
            await cl.publish("other", "outgoing still works")
            for i in range(200):
                assert (await recv(slow)).text == str(i)
            assert slow.dropped == 0

    run(main())


def test_reconnect_offline_queue_and_resubscribe(own_broker):
    async def main():
        cl = await Client(own_broker.tcp, client_id="roamer", reconnect=FAST).connect()
        events = cl.events()
        s = await cl.subscribe("cmd/roamer", qos=1)
        own_broker.stop()
        while (await events.next(10)).kind != "disconnected":
            pass
        assert not cl.is_connected
        pending = asyncio.ensure_future(cl.publish("telemetry/roamer", "while offline", qos=1))
        await asyncio.sleep(0.05)
        cl.publish_nowait("telemetry/roamer", "qos0 offline")
        own_broker.proc = None
        b2 = start_broker_on(own_broker)
        # The watcher subscribes from its own thread while this loop is blocked,
        # so the roamer cannot reconnect and flush its queue before it listens.
        watcher = ThreadWatcher(own_broker.tcp, "telemetry/#", count=2)
        e = await events.next(10)
        while e.kind != "connected":
            e = await events.next(10)
        assert e.session_present is False
        await asyncio.wait_for(pending, 10)
        assert await asyncio.to_thread(watcher.result) == ["while offline", "qos0 offline"]
        async with Client(own_broker.tcp, client_id="commander") as commander:
            await commander.publish("cmd/roamer", "hello again", qos=1)
        assert (await recv(s)).text == "hello again"
        await cl.disconnect()
        b2.stop()

    run(main())


class ThreadWatcher:
    """Subscribes on a thread and event loop of its own, and returns once the
    subscription is in place, even while the calling loop is blocked."""

    def __init__(self, url, topic, count, timeout=10.0):
        self._ready = threading.Event()
        self._texts = []
        self._error = None
        self._timeout = timeout
        self._thread = threading.Thread(target=self._run, args=(url, topic, count), daemon=True)
        self._thread.start()
        if not self._ready.wait(timeout):
            raise TimeoutError("watcher did not subscribe")
        if self._error:
            raise self._error

    def _run(self, url, topic, count):
        async def watch():
            async with Client(url, client_id="watcher") as w:
                sub = await w.subscribe(topic, qos=1)
                self._ready.set()
                for _ in range(count):
                    self._texts.append((await recv(sub, self._timeout)).text)

        try:
            asyncio.run(watch())
        except BaseException as e:  # noqa: BLE001 - re-raised on the test's thread
            self._error = e
        finally:
            self._ready.set()

    def result(self):
        self._thread.join(self._timeout * 3)
        if self._error:
            raise self._error
        return self._texts


def start_broker_on(b):
    """Start a broker with the same config file and ports as `b`."""

    from conftest import _binary, _spawn

    cfg = os.path.join(os.path.dirname(b.unix.split("://", 1)[1]), "indimq.toml")
    b.proc = _spawn([_binary(), "-c", cfg], b.tcp)
    return b


def test_store_survives_client_restart(own_broker):
    async def main():
        store = os.path.join(tempfile.mkdtemp(), "outbox.db")
        own_broker.stop()
        cl = Client(own_broker.tcp, client_id="logger", store=store, reconnect=FAST).start()
        cl.publish_nowait("log/a", "first", qos=1)
        cl.publish_nowait("log/a", "second", qos=2)
        await asyncio.sleep(0.2)
        await cl.disconnect()  # the process "exits" with two messages unsent

        start_broker_on(own_broker)
        w = await Client(own_broker.tcp, client_id="w").connect()
        ws = await w.subscribe("log/#", qos=2)
        cl = await Client(own_broker.tcp, client_id="logger", store=store).connect()
        a, b = await recv(ws), await recv(ws)
        assert [(a.text, a.qos), (b.text, b.qos)] == [("first", 1), ("second", 2)]
        await asyncio.sleep(0.2)
        await cl.disconnect()
        cl = await Client(own_broker.tcp, client_id="logger", store=store).connect()
        await nothing(ws)
        await cl.disconnect()
        await w.disconnect()

    run(main())


def test_transports(broker):
    if not broker.tls:
        pytest.skip("needs openssl and indimqd")

    async def main():
        hub = await Client(broker.tcp, client_id="hub").connect()
        s = await hub.subscribe("via/#", qos=1)
        tls = TlsOptions(ca_file=broker.ca)
        for i, url in enumerate([broker.tls, broker.ws, broker.wss, broker.unix]):
            async with Client(url, client_id=f"t{i}", tls=tls) as cl:
                await cl.publish(f"via/{i}", url, qos=1)
                assert (await recv(s)).text == url
        with pytest.raises(OSError):
            await Client(broker.tls, client_id="untrusted", reconnect=Reconnect.never()).connect()
        await hub.disconnect()

    run(main())


def test_post_quantum_tls():
    from conftest import _binary

    from indimq_client import pq_available

    if not _binary() or not pq_available():
        pytest.skip("needs indimqd and OpenSSL 3.5+")
    b = start_broker("pq_only")
    if not b.tls:
        pytest.skip("needs openssl")

    async def main():
        # OpenSSL 3.5 offers X25519MLKEM768 by default: a pq_only broker accepts it.
        async with Client(b.tls, client_id="pq", tls=TlsOptions(ca_file=b.ca)) as cl:
            await cl.publish("pq/ok", "1", qos=1)
        async with Client(b.tls, client_id="pq2", tls=TlsOptions(ca_file=b.ca, key_exchange="hybrid")) as cl:
            assert cl.is_connected
        with pytest.raises(OSError):
            await Client(b.tls, client_id="old", tls=TlsOptions(ca_file=b.ca, key_exchange="classic"), reconnect=Reconnect.never()).connect()

    try:
        run(main())
    finally:
        b.stop()


def test_will_and_bad_credentials(broker):
    async def main():
        async with Client(broker.tcp, client_id="watch-will") as w:
            s = await w.subscribe("status/#", qos=1)
            dying = await Client(broker.tcp, client_id="dying", will=Will("status/dying", "gone", qos=1)).connect()
            dying._transport.close()  # connection drops without DISCONNECT
            dying._reconnect = Reconnect.never()
            assert (await recv(s)).text == "gone"
            clean = await Client(broker.tcp, client_id="clean", will=Will("status/clean", "gone")).connect()
            await clean.disconnect()
            await nothing(s)
        with pytest.raises(ConnectRejected):
            await Client(broker.tcp, client_id="", version=V311, clean_start=False, reconnect=Reconnect.never()).connect()

    run(main())
