import asyncio
from libs.bus.kafka_io import get_consumer, get_producer


async def run():
    cons = await get_consumer("transcripts", group="nlp")
    prod = await get_producer()
    try:
        async for msg in cons:
            t = msg.value
            full_text = " ".join(seg["text"] for seg in t["segments"]) # naive
            intent = "password_reset" if "password" in full_text.lower() else "unknown"
            urgency = "medium"
            sentiment = "neutral"
            out = {
                "call_id": t["call_id"],
                "intent": intent,
                "urgency": urgency,
                "sentiment": sentiment,
                "key_phrases": []
        }
        await prod.send_and_wait("nlp.tags", out)
    finally:
        await cons.stop(); await prod.stop()


if __name__ == "__main__":
    asyncio.run(run())