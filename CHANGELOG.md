# Changelog

All notable changes are recorded here. Format: [Keep a Changelog](https://keepachangelog.com/), versions follow SemVer.

## [Unreleased]

## [0.1.0] - 2026-12-27

First release.

- Community files: SUPPORT.md, CODE_OF_CONDUCT.md, SECURITY.md, issue forms and a Sponsor button.
- Asyncio MQTT 3.1.1 and 5 client with no dependencies outside the standard library (`websockets` for
  `ws://` and `wss://`).
- Transports: `mqtt://`, `mqtts://`, `ws://`, `wss://`, `unix://`.
- Auto-reconnect with backoff and jitter. The client subscribes again when the server lost the session,
  and resends unacknowledged QoS 1/2 messages with DUP when the session was kept.
- Offline queue, optionally kept on disk in SQLite (`store=`).
- MQTT 5 request/response (`request()`, `respond()`).
- Size limit per subscription: drop oldest, drop newest, or backpressure (`Limit`).
- TLS with custom CA and client certificates. Post-quantum key exchange where OpenSSL supports it (3.5+).
- Sparkplug B `EdgeNode` with a built-in protobuf codec (bdSeq, seq, NDEATH will, rebirth).
- MQTT-SN client over UDP (registration, predefined and short topics, QoS -1..2, sleep/wake,
  keep-alive with reconnect).
