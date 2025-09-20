import os, json, asyncio
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer


BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")


async def get_producer():
    prod = AIOKafkaProducer(bootstrap_servers=BROKERS, value_serializer=lambda v: json.dumps(v).encode())
    await prod.start()
    return prod


async def get_consumer(topic: str, group: str):
    cons = AIOKafkaConsumer(
        topic,
        bootstrap_servers=BROKERS,
        group_id=group,
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode()),
    )
    await cons.start()
    return cons