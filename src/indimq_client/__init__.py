"""IndiMQ client: an asyncio MQTT 3.1.1 / 5 client for any broker.

* One URL picks the transport: ``mqtt://``, ``mqtts://``, ``ws://``, ``wss://``,
  ``unix://``.
* Reconnects with backoff and jitter, re-subscribes when the server lost the
  session, resends unacknowledged QoS 1/2 messages.
* Offline queue, optionally kept on disk (``store=``) across restarts.
* MQTT 5 request/response, per-subscription size limits, post-quantum TLS
  where OpenSSL supports it.
* Sparkplug B edge nodes (``indimq_client.sparkplug``) and an MQTT-SN client
  over UDP (``indimq_client.mqttsn``).

No dependencies outside the standard library (``websockets`` for ws/wss).
"""

from ._codec import V5, V311, Properties, QoS
from .client import Client, Event, EventStream, Limit, Message, Overflow, Reconnect, ServerInfo, Subscription, Will
from .errors import (
    ClientClosed,
    ConnectRejected,
    InvalidTopic,
    MqttError,
    NotConnected,
    NotSupported,
    ProtocolError,
    QueueFull,
    Rejected,
)
from .transport import InvalidUrl, TlsOptions, pq_available

__version__ = "0.1.0"

__all__ = [
    "Client",
    "ClientClosed",
    "ConnectRejected",
    "Event",
    "EventStream",
    "InvalidTopic",
    "InvalidUrl",
    "Limit",
    "Message",
    "MqttError",
    "NotConnected",
    "NotSupported",
    "Overflow",
    "Properties",
    "ProtocolError",
    "QoS",
    "QueueFull",
    "Reconnect",
    "Rejected",
    "ServerInfo",
    "Subscription",
    "TlsOptions",
    "V311",
    "V5",
    "Will",
    "pq_available",
]
