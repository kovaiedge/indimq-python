"""An MQTT-SN sensor talking to a gateway over UDP.

python examples/mqttsn_sensor.py 127.0.0.1 1884
"""

import asyncio
import sys

from indimq_client.mqttsn import SnClient, SnOptions


async def main(host: str, port: int) -> None:
    opts = SnOptions("example-sn-sensor", will=("example/sn/status", b"offline", 1, False))
    sn = await SnClient.connect((host, port), opts)
    cmds = await sn.subscribe("example/sn/cmd/#", qos=1)

    async def listen() -> None:
        async for m in cmds:
            print(m.topic, "->", m.payload)

    task = asyncio.create_task(listen())
    try:
        for v in range(1, 1_000_000):
            await sn.publish("example/sn/counter", str(v), qos=1)
            await asyncio.sleep(2)
    finally:
        task.cancel()
        await sn.disconnect()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1", int(sys.argv[2]) if len(sys.argv) > 2 else 1884))
