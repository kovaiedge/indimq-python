"""A Sparkplug B edge node with one device.

python examples/sparkplug_node.py mqtt://localhost:1883
"""

import asyncio
import sys

from indimq_client import NotConnected
from indimq_client.sparkplug import DataType, EdgeNode, metric


async def main(url: str) -> None:
    async with EdgeNode(url, "plant1", "example-gateway") as node:
        await node.birth([metric("Temperature", 21.5), metric("Firmware", "1.4.2")])
        await node.device_birth("pump-1", [metric("Speed", 1450, DataType.INT32), metric("Running", True)])

        async def commands() -> None:
            async for cmd in node.commands():
                print("command for", cmd.device, [(m.name, m.value) for m in cmd.payload.metrics])

        task = asyncio.create_task(commands())
        t = 21.5
        try:
            while True:
                await asyncio.sleep(2)
                t += 0.2
                try:
                    await node.data([metric("Temperature", t)])
                except NotConnected:
                    print("offline: not sent (the node births again after reconnecting)")
        finally:
            task.cancel()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "mqtt://localhost:1883"))
