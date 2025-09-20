import os, asyncio
from opensearchpy import OpenSearch
from libs.bus.kafka_io import get_consumer, get_producer


OS_URL = os.getenv("OPENSEARCH_URL", "http://opensearch:9200")
INDEX = os.getenv("OPENSEARCH_INDEX", "kb")


client = OpenSearch(OS_URL, verify_certs=False)


async def run():
    cons = await get_consumer("nlp.tags", group="retrieval")
    prod = await get_producer()
    try:
        async for msg in cons:
            tags = msg.value
            q = tags.get("intent") or "general"
            res = client.search(index=INDEX, body={
                "size": 3,
                "query": {"multi_match": {"query": q, "fields": ["title^2", "body"]}}
            })
            hits = [{"doc_id": h["_id"], "snippet": h["_source"].get("body", "")[:220], "score": h["_score"]} for h in res["hits"]["hits"]]
            out = {"call_id": tags["call_id"], "hits": hits}
            await prod.send_and_wait("kb.hits", out)
    finally:
        await cons.stop(); await prod.stop()


if __name__ == "__main__":
    asyncio.run(run())