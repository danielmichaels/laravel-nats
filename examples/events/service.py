# /// script
# requires-python = ">=3.11"
# dependencies = ["nats-py>=2.9"]
# ///
"""A fulfilment service that talks to the events example over plain NATS.

It knows nothing about Laravel: it reads and writes JSON on subjects.
"""

import asyncio
import json

import nats


async def main():
    nc = await nats.connect("nats://127.0.0.1:4222")
    js = nc.jetstream()

    async def fulfil(msg):
        order = json.loads(msg.data)
        print(f"fulfilling order {order['order_id']}")
        await nc.publish("orders.processed", json.dumps({
            "order_id": order["order_id"],
            "status": "completed",
        }).encode())
        # The LARAVEL_EVENTS stream stores payments.>, so the app gets this
        # even while its nats:listen is down.
        await js.publish("payments.received", json.dumps({
            "order_id": order["order_id"],
            "cents": 1999,
        }).encode())
        # Ask the app for a price, which its Reply answers.
        try:
            reply = await nc.request("pricing.quote", json.dumps({"sku": "mug"}).encode(), timeout=5)
        except nats.errors.NoRespondersError:
            print("no nats:listen answers pricing.quote")
            return
        error = (reply.headers or {}).get("Nats-Service-Error")
        print(f"the app quoted {error or json.loads(reply.data)}")

    async def quote(msg):
        req = json.loads(msg.data)
        await msg.respond(json.dumps({"items": req["items"], "cents": 500 + 250 * req["items"]}).encode())

    await nc.subscribe("orders.created", queue="fulfilment", cb=fulfil)
    await nc.subscribe("shipping.quote", queue="shipping", cb=quote)
    print("listening on orders.created and shipping.quote")
    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
