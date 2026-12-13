"""Starts a real IndiMQ broker for the tests.

Set INDIMQ_BIN to the `indimqd` binary (or put it on PATH). Tests that need
the broker are skipped without it. Any MQTT 5 broker works for the core tests
if you point INDIMQ_URL at it instead (TLS, WebSocket, MQTT-SN and
post-quantum tests then skip).
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Optional

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))


def free_port(kind: int = socket.SOCK_STREAM) -> int:
    with socket.socket(socket.AF_INET, kind) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@dataclass
class Broker:
    tcp: str
    ws: Optional[str] = None
    tls: Optional[str] = None
    wss: Optional[str] = None
    unix: Optional[str] = None
    sn: Optional[tuple] = None
    ca: Optional[str] = None
    proc: Optional[subprocess.Popen] = None

    def restart(self) -> None:
        """Stop and start the broker on the same ports (state on disk is wiped)."""
        assert self.proc is not None
        args = self.proc.args
        self.stop()
        self.proc = _spawn(args, self.tcp)

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(10)


def _wait_port(url: str, proc: subprocess.Popen) -> None:
    host, port = url.split("://", 1)[1].split(":")
    deadline = time.time() + 15
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"indimqd exited with {proc.returncode}")
        try:
            socket.create_connection((host, int(port)), 0.2).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("indimqd did not start")


def _spawn(args, tcp_url: str) -> subprocess.Popen:
    proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    _wait_port(tcp_url, proc)
    return proc


def _binary() -> Optional[str]:
    return os.environ.get("INDIMQ_BIN") or shutil.which("indimqd")


def _certs(d: Path) -> Optional[str]:
    if not shutil.which("openssl"):
        return None
    run = lambda *a: subprocess.run(a, cwd=d, check=True, capture_output=True)  # noqa: E731
    run(
        "openssl",
        "req",
        "-x509",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=test-ca",
        "-addext",
        "basicConstraints=critical,CA:TRUE",
        "-addext",
        "keyUsage=critical,keyCertSign,cRLSign",
        "-keyout",
        "ca.key",
        "-out",
        "ca.pem",
    )
    run(
        "openssl",
        "req",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-subj",
        "/CN=localhost",
        "-keyout",
        "server.key",
        "-out",
        "server.csr",
    )
    (d / "ext.cnf").write_text("subjectAltName=DNS:localhost,IP:127.0.0.1\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth\n")
    run(
        "openssl",
        "x509",
        "-req",
        "-in",
        "server.csr",
        "-CA",
        "ca.pem",
        "-CAkey",
        "ca.key",
        "-CAcreateserial",
        "-days",
        "2",
        "-extfile",
        "ext.cnf",
        "-out",
        "server.pem",
    )
    return str(d / "ca.pem")


def start_broker(key_exchange: str = "classic") -> Broker:
    bin_ = _binary()
    if not bin_:
        raise RuntimeError("no indimqd")
    d = Path(tempfile.mkdtemp(prefix="indimq-py-"))
    ca = _certs(d)
    tcp, ws, tls, wss, sn = free_port(), free_port(), free_port(), free_port(), free_port(socket.SOCK_DGRAM)
    sock = d / "mqtt.sock"
    cfg = f"""
[broker]
allow_anonymous = true
sys_interval_secs = 0
response_information = "responses/{{client_id}}"

[tls]
key_exchange = "{key_exchange}"

[[listeners]]
name = "tcp"
type = "tcp"
bind = "127.0.0.1:{tcp}"

[[listeners]]
name = "ws"
type = "ws"
bind = "127.0.0.1:{ws}"
path = "/mqtt"

[[listeners]]
name = "unix"
type = "unix"
socket = "{sock}"

[persistence]
path = "{d / "data.redb"}"

[mqttsn]
bind = "127.0.0.1:{sn}"
max_qos = 2
retry_ms = 500

[mqttsn.predefined]
100 = "plant/line1/temperature"
"""
    if ca:
        cfg += f"""
[[listeners]]
name = "tls"
type = "tls"
bind = "127.0.0.1:{tls}"
cert = "{d / "server.pem"}"
key = "{d / "server.key"}"

[[listeners]]
name = "wss"
type = "wss"
bind = "127.0.0.1:{wss}"
path = "/mqtt"
cert = "{d / "server.pem"}"
key = "{d / "server.key"}"
"""
    (d / "indimq.toml").write_text(cfg)
    url = f"mqtt://127.0.0.1:{tcp}"
    proc = _spawn([bin_, "-c", str(d / "indimq.toml")], url)
    return Broker(
        tcp=url,
        ws=f"ws://127.0.0.1:{ws}/mqtt",
        tls=f"mqtts://localhost:{tls}" if ca else None,
        wss=f"wss://localhost:{wss}/mqtt" if ca else None,
        unix=f"unix://{sock}",
        sn=("127.0.0.1", sn),
        ca=ca,
        proc=proc,
    )


@pytest.fixture(scope="session")
def broker() -> Iterator[Broker]:
    if os.environ.get("INDIMQ_URL"):
        yield Broker(tcp=os.environ["INDIMQ_URL"])
        return
    if not _binary():
        pytest.skip("set INDIMQ_BIN to an indimqd binary (or INDIMQ_URL to a running broker)")
    b = start_broker()
    yield b
    b.stop()


@pytest.fixture()
def own_broker() -> Iterator[Broker]:
    """A broker of its own, for tests that restart it."""
    if not _binary():
        pytest.skip("needs INDIMQ_BIN")
    b = start_broker()
    yield b
    b.stop()
