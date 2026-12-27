# indimq-client (Python)

An asyncio MQTT 3.1.1 and 5 client for Python 3.10+, from the [IndiMQ](https://github.com/kovaiedge/IndiMQ)
project. It works with any MQTT broker and has no dependencies outside the standard library.

```sh
pip install indimq-client          # mqtt://, mqtts://, unix://
pip install "indimq-client[ws]"    # adds ws:// and wss:// (websockets)
```

```python
import asyncio
from indimq_client import Client

async def main():
    async with Client("mqtt://localhost:1883", client_id="sensor-1") as client:
        sub = await client.subscribe("plant/+/temperature", qos=1)
        await client.publish("plant/line1/temperature", "21.5", qos=1)
        async for msg in sub:
            print(msg.topic, msg.text)

asyncio.run(main())
```

## Features

| | |
| --- | --- |
| **Transports** | One URL picks the transport: `mqtt://`, `mqtts://`, `ws://`, `wss://`, `unix:///path`, or a bare `host:port`. |
| **Reconnect** | Backoff with jitter. The client subscribes again when the server lost the session, and resends unacknowledged QoS 1/2 messages. |
| **Offline queue** | Messages published while offline are sent after reconnecting. With `store=`, they are also kept in SQLite across restarts. |
| **Request/response** | MQTT 5 response topics and correlation data: `request()` and `respond()`. |
| **Subscription limits** | Drop oldest, drop newest, or backpressure, with a dropped-message count. |
| **TLS** | Custom CA, client certificates, server name override. Post-quantum key exchange where OpenSSL supports it. |
| **Sparkplug B** | An edge node that handles bdSeq, seq, the NDEATH will and rebirths, with a built-in protobuf codec. |
| **MQTT-SN** | A UDP client with topic registration, QoS -1 to 2, sleep and wake, and keep-alive with reconnect. |

## Publishing

```python
await client.publish("a/b", b"bytes or str", qos=1, retain=False,
                     message_expiry=60, content_type="application/json",
                     user_properties=[("site", "cbe")])   # MQTT 5 properties
client.publish_nowait("telemetry/x", "42", qos=1)          # do not wait for the ack
```

`publish()` waits for the outcome:

- **QoS 0:** until the message is written.
- **QoS 1:** until PUBACK.
- **QoS 2:** until PUBCOMP.

A refused message raises `Rejected(code)`.

While the client is offline, messages wait in the offline queue (10 000 by default):

- `offline_queue=` changes the size. When the queue is full, publishing raises `QueueFull`.
- `offline_queue=0` turns the queue off, and publishing while offline raises `NotConnected`.
- `queue_qos0=False` keeps QoS 0 messages out of the queue.

## Subscribing

```python
sub = await client.subscribe("plant/#", qos=1)                  # one filter
sub = await client.subscribe(["a/#", "b/+"], qos=1,             # several, with MQTT 5 options
                             no_local=True, retain_handling=1)
async for msg in sub:                                           # or: await sub.recv()
    msg.topic, msg.payload, msg.text, msg.qos, msg.retain
    msg.user_property("k"), msg.content_type, msg.properties
await sub.close()                                               # unsubscribes
```

Each subscription has its own queue. With no limit, a subscription that nobody reads keeps growing in
memory. Set a limit on the client, or per subscription:

```python
from indimq_client import Client, Limit

client = Client(url, subscription_limit=Limit.drop_oldest(1000))
live = await client.subscribe("plant/+/temperature", limit=Limit.drop_oldest(100))
orders = await client.subscribe("orders/#", qos=1, limit=Limit.block(1000))
print(len(live), live.dropped)
```

| Limit | When the queue is full |
| --- | --- |
| `Limit.unbounded()` | Nothing happens; the queue grows. The default. |
| `Limit.drop_oldest(n)` | The oldest queued message is discarded. |
| `Limit.drop_newest(n)` | The new message is discarded. |
| `Limit.block(n)` | The client stops reading from the network until the reader catches up. Nothing is lost. |

With `block`:

- **Keep-alive continues:** pings still go out, so the connection stays up.
- **The whole client waits:** every subscription of the client waits until there is room.
- **The queue can go slightly over `n`:** by at most one network read, which is no more than the client's
  receive maximum (64) for QoS 1 and 2.

## Reconnect and events

The client reconnects on its own. The wait between attempts doubles from 0.5 s up to 30 s, with jitter.
Change it with `reconnect=Reconnect(initial=1, maximum=60)`, or turn it off with `Reconnect.never()`.

After a reconnect, what happens depends on whether the server kept the session (`clean_start=False` with
`session_expiry=`):

- **The server kept the session:** unacknowledged messages are resent with DUP set.
- **The server lost the session:** the client subscribes again and resends unacknowledged messages as
  new messages.

```python
async for event in client.events():   # "connected", "disconnected", "reconnecting", "closed"
    print(event.kind, event.session_present, event.reason)
```

`connect()` (and `async with`) fails if the first attempt fails. `start()` returns at once and connects in
the background.

### Surviving a restart

```python
client = Client(url, client_id="logger-7", store="/var/lib/app/outbox.db")
```

With a store, messages that wait offline and unacknowledged QoS 1/2 messages are also kept in SQLite.
After a crash or restart, they are sent first.

## Request / response (MQTT 5)

```python
reply = await client.request("svc/clock/now", "", timeout=5)   # caller

async for req in await service.subscribe("svc/clock/now", qos=1):   # service
    await service.respond(req, "12:00")
```

## TLS and post-quantum key exchange

```python
from indimq_client import Client, TlsOptions

tls = TlsOptions(ca_file="ca.pem", cert_file="device.pem", key_file="device.key")
client = Client("mqtts://broker.example.com", tls=tls)       # or tls=<ssl.SSLContext>
```

Python's `ssl` module uses OpenSSL. **OpenSSL 3.5 and later** offer the post-quantum hybrid group
X25519MLKEM768 by default, so connections are already quantum-safe against servers that support it, such
as IndiMQ with `[tls] key_exchange = "hybrid"` or `"pq_only"`.

| `key_exchange` | Behaviour |
| --- | --- |
| `None` | OpenSSL's default. Hybrid on OpenSSL 3.5 and later. The default. |
| `"classic"` | X25519 only. |
| `"hybrid"` | Insists on OpenSSL 3.5+ (X25519MLKEM768 first, classic groups as fallback). |
| `"pq_only"` | ML-KEM groups only. Needs a Python whose `ssl` module has `SSLContext.set_groups`. |

`pq_available()` tells you whether the running Python can do post-quantum key exchange. QUIC is not
supported in Python; use the Rust client for `quic://`.

## Sparkplug B edge nodes

```python
from indimq_client.sparkplug import DataType, EdgeNode, metric

async with EdgeNode("mqtt://localhost:1883", "plant1", "gateway-7", username="gw7", password="secret") as node:
    await node.birth([metric("Temperature", 21.5), metric("Running", True)])
    await node.device_birth("pump-1", [metric("Speed", 1450, DataType.INT32)])
    await node.data([metric("Temperature", 21.7)])
    async for cmd in node.commands():          # NCMD (cmd.device is None) or DCMD
        print(cmd.device, cmd.payload.metrics)
```

The node follows these Sparkplug B 3.0 rules for you:

- **Death certificate:** NDEATH is the MQTT will, and its `bdSeq` goes up on every connection.
- **Birth:** NBIRTH carries `bdSeq` and `Node Control/Rebirth`.
- **Sequence numbers:** `seq` runs 0 to 255 across NBIRTH, NDATA, DBIRTH, DDATA and DDEATH.
- **Rebirth:** after a reconnect, and on an NCMD rebirth request, the node sends NBIRTH followed by every
  device's DBIRTH.
- **No stale data:** `data()` raises `NotConnected` while offline instead of queueing.
- **Clean shutdown:** `disconnect()` publishes NDEATH.

Metric types are inferred: `bool`, `int` (Int64), `float` (Double), `str` and `bytes`. Pass `DataType`
for anything else. Datasets and templates are not supported.

## MQTT-SN

```python
from indimq_client.mqttsn import SnClient, SnOptions, publish_qos_neg1

sn = await SnClient.connect(("10.0.0.1", 1884), SnOptions("sensor-9", predefined={"plant/line1/temperature": 100}))
await sn.publish("plant/line1/pressure", "1.2", qos=1)   # REGISTERed on first use
sub = await sn.subscribe("cmd/sensor-9/#", qos=1)
await sn.sleep(300)      # the gateway buffers
await sn.wake()          # collect buffered messages
await sn.reconnect()     # active again
await publish_qos_neg1(("10.0.0.1", 1884), 100, "21.5")   # no connection needed
```

## Development

The tests start a real IndiMQ broker. Build one from the
[IndiMQ repository](https://github.com/kovaiedge/IndiMQ) with `cargo build --release -p indimqd`, then:

```sh
pip install -e ".[test]"
INDIMQ_BIN=/path/to/indimqd pytest
ruff check . && mypy src
```

Without `INDIMQ_BIN` only the offline tests run. With `INDIMQ_URL=mqtt://host:1883`, the core tests run
against any MQTT 5 broker; the TLS, WebSocket, MQTT-SN and post-quantum tests are then skipped.

## Limits

- **No MQTT 5 enhanced authentication** (AUTH, as used by SCRAM).
- **No outgoing topic aliases.**
- **No QUIC.**

License: MIT OR Apache-2.0.

## Community and support

- **Questions:** [GitHub Discussions](https://github.com/kovaiedge/IndiMQ/discussions/categories/q-a), searchable, so each answer helps the next person.
- **Chat:** [Discord](https://discord.gg/EHHBqJJtPa), with `#help`, `#edge-iot`, `#sparkplug` and `#clients`.
- **Bugs and feature requests:** [issues](https://github.com/kovaiedge/indimq-python/issues/new/choose).
- **Security:** security@kovaiedge.io or a private advisory, never a public issue.
- **Contact:** hello@kovaiedge.io; code of conduct reports: conduct@kovaiedge.io.

See [SUPPORT.md](https://github.com/kovaiedge/indimq-python/blob/main/SUPPORT.md) and the
[code of conduct](https://github.com/kovaiedge/indimq-python/blob/main/CODE_OF_CONDUCT.md).

## Sponsors

IndiMQ is free and open source. Sponsorship pays for maintenance, CI hardware and release work.
Sponsor through [GitHub Sponsors](https://github.com/sponsors/kovaiedge) or [Open Collective](https://opencollective.com/indimq)
(invoices for companies). Write to sponsors@kovaiedge.io for anything else. Paid support, SLAs and long-term-support
releases: hello@kovaiedge.io.

<!-- sponsors:start -->
Become the first sponsor: your logo here.
<!-- sponsors:end -->
