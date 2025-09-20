import asyncio, random
from libs.bus.kafka_io import get_consumer, get_producer


TOP_IN = "audio.chunks"
TOP_OUT = "transcripts"


async def run():
    cons = await get_consumer(TOP_IN, group="asr")
    prod = await get_producer()
    try:
        async for msg in cons:
            ev = msg.value
            # Stub: pretend we transcribed it
            text = "Hi, I can’t log in to my account. Please help reset my password."
            out = {
                "call_id": ev["call_id"],
                "segments": [{"speaker": "S0", "start": 0.0, "end": 3.5, "text": text}],
                "language": "en",
                "wer": round(random.uniform(0.08, 0.15), 2),
                "uncertain_spans": [[10, 15]]
        }
        await prod.send_and_wait(TOP_OUT, out)
    finally:
        await cons.stop(); await prod.stop()


asyncio.run(run())