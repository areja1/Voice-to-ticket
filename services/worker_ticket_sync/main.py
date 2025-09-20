import asyncio, json
from libs.bus.kafka_io import get_consumer


async def run():
    cons = await get_consumer("approvals", group="ticket-sync")
    try:
        async for msg in cons:
            a = msg.value
            print("[ticket-sync] Would create ticket:", json.dumps(a["ticket"], indent=2))
            print("[ticket-sync] Would send reply:", json.dumps(a["reply"], indent=2))
            # TODO: Implement Zendesk/Jira/ServiceNow API calls here
    finally:
        await cons.stop()


if __name__ == "__main__":
    asyncio.run(run())