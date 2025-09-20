import asyncio, os, psycopg
from libs.bus.kafka_io import get_consumer, get_producer


DB_DSN = f"postgresql://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}@{os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"


async def run():
    cons = await get_consumer("drafts", group="approvals")
    prod = await get_producer()
    try:
        async for msg in cons:
            d = msg.value
            # Store draft for traceability
            async with await psycopg.AsyncConnection.connect(DB_DSN) as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                    "INSERT INTO tickets(call_id, intent, urgency, draft_reply) VALUES (%s,%s,%s,%s)",
                    (d["call_id"], d["ticket"]["fields"]["intent"], d["ticket"]["fields"]["urgency"], d["reply"])
                    )
            # Auto-approve
            out = {"call_id": d["call_id"], "approved": True, "ticket": d["ticket"], "reply": d["reply"]}
            await prod.send_and_wait("approvals", out)
    finally:
        await cons.stop(); await prod.stop()


if __name__ == "__main__":
    asyncio.run(run())