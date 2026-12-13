"""Exceptions raised by the client."""

from __future__ import annotations


class MqttError(Exception):
    """Base class for every error of this library."""


class ProtocolError(MqttError):
    """The server broke the protocol, or a packet could not be encoded."""


class InvalidTopic(MqttError, ValueError):
    """Not a valid topic name or filter."""


class ConnectRejected(MqttError):
    """The server refused the connection; `code` is the CONNACK reason code."""

    def __init__(self, code: int):
        super().__init__(f"connection refused by server (reason 0x{code:02X})")
        self.code = code


class Rejected(MqttError):
    """The server refused a publish, subscribe or unsubscribe; `code` is the reason code."""

    def __init__(self, code: int):
        super().__init__(f"refused by server (reason 0x{code:02X})")
        self.code = code


class QueueFull(MqttError):
    """The offline queue is full."""


class NotConnected(MqttError):
    """Not connected, and the message cannot wait in the offline queue."""


class ClientClosed(MqttError):
    """The client was closed."""


class NotSupported(MqttError):
    """Needs MQTT 5, an optional dependency, or something the server or platform lacks."""
