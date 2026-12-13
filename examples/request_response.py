"""MQTT 5 request/response: a clock service and a caller.

python examples/request_response.py mqtt://localhost:1883
"""

import asyncio
import sys
import time

from indimq_client import Client


async def main(url: str) -> None:
    async with Client(url, client_id="example-clock") as service, Client(url, client_id="example-caller") as caller:
        calls = await service.subscribe("example/clock/now", qos=1)

        async def serve() -> None:
            async for req in calls:
                await service.respond(req, str(int(time.time())))

        task = asyncio.create_task(serve())
        for _ in range(3):
            reply = await caller.request("example/clock/now", timeout=5)
            print("server time:", reply.text)
            await asyncio.sleep(1)
        task.cancel()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "mqtt://localhost:1883"))
