"""Publish and subscribe with reconnect, a will and a bounded subscription.

python examples/pubsub.py mqtt://localhost:1883
"""

import asyncio
import sys

from indimq_client import Client, Limit, Will


async def main(url: str) -> None:
    client = Client(
        url,
        client_id="example-sensor",
        will=Will("example/status", "offline", retain=True),
        subscription_limit=Limit.drop_oldest(1000),
    )
    async with client:
        await client.publish("example/status", "online", qos=1, retain=True)
        sub = await client.subscribe("example/temperature", qos=1)

        async def produce() -> None:
            t = 20.0
            while True:
                t += 0.1
                await client.publish("example/temperature", f"{t:.1f}", qos=1)  # waits in the queue while offline
                await asyncio.sleep(1)

        async def watch() -> None:
            async for e in client.events():
                print("event:", e.kind, e.reason, file=sys.stderr)

        tasks = [asyncio.create_task(produce()), asyncio.create_task(watch())]
        async for msg in sub:
            print(msg.topic, "=", msg.text)
        for t in tasks:
            t.cancel()


asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else "mqtt://localhost:1883"))
