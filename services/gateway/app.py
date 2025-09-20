import os, uuid, datetime, asyncio
from fastapi import FastAPI, UploadFile, File
import aioboto3
import psycopg
from libs.bus.kafka_io import get_producer


S3_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
S3_BUCKET = os.getenv("MINIO_BUCKET", "voice")
AWS_ACCESS_KEY_ID = os.getenv("MINIO_ROOT_USER", "minio")
AWS_SECRET_ACCESS_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minio123")


DB_DSN = f"postgresql://{os.getenv('POSTGRES_USER')}:{os.getenv('POSTGRES_PASSWORD')}@{os.getenv('POSTGRES_HOST')}:{os.getenv('POSTGRES_PORT')}/{os.getenv('POSTGRES_DB')}"


app = FastAPI()


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/ingest/audio")
async def ingest_audio(file: UploadFile = File(...)):
    # 1) Persist audio to MinIO (S3)
    call_id = str(uuid.uuid4())
    key = f"voice/{datetime.datetime.utcnow().strftime('%Y/%m/%d')}/{call_id}.wav"
    session = aioboto3.Session()
    async with session.client("s3", endpoint_url=S3_ENDPOINT, aws_secret_access_key=AWS_SECRET_ACCESS_KEY, aws_access_key_id=AWS_ACCESS_KEY_ID) as s3:
        body = await file.read()
        await s3.create_bucket(Bucket=S3_BUCKET) if (S3_BUCKET != "") else None
        await s3.put_object(Bucket=S3_BUCKET, Key=key, Body=body, ContentType=file.content_type or "audio/wav")


    # 2) Insert a row in DB for traceability
    async with await psycopg.AsyncConnection.connect(DB_DSN) as conn:
        async with conn.cursor() as cur:
            await cur.execute("INSERT INTO calls(audio_s3_key) VALUES (%s) RETURNING id", (key,))
            row = await cur.fetchone()
            numeric_id = row[0]


    # 3) Emit an event to Kafka for ASR
    payload = {
        "call_id": numeric_id,
        "s3_key": key,
        "language_hint": None,
        "ts": datetime.datetime.utcnow().isoformat() + "Z"
    }
    prod = await get_producer()
    await prod.send_and_wait("audio.chunks", payload)
    await prod.stop()


    return {"call_id": numeric_id, "s3_key": key, "queued": True}