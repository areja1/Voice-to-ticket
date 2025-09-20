import asyncio
from libs.bus.kafka_io import get_consumer, get_producer


async def run():
    cons = await get_consumer("kb.hits", group="drafter")
    prod = await get_producer()
    try:
        async for msg in cons:
            k = msg.value
            intent_title = "Password reset request"
            reply = (
                "Sorry you’re locked out. To reset your password, go to Settings → Forgot Password, "
                "then follow the email link. If you didn’t get it, check spam or contact us."
            )
            out = {
                "call_id": k["call_id"],
                "ticket": {
                "title": intent_title,
                "body": "Customer cannot log in; requesting password reset.",
                "fields": {"intent": "password_reset", "urgency": "medium"}
            },
            "reply": {
                "text": reply,
                "citations": [{"doc_id": (k["hits"][0]["doc_id"] if k["hits"] else "unknown"), "span": [0, 120]}]
            }
            }
            await prod.send_and_wait("drafts", out)
    finally:
        await cons.stop(); await prod.stop()


if __name__ == "__main__":
    asyncio.run(run())