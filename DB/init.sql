CREATE TABLE IF NOT EXISTS calls (
    id SERIAL PRIMARY KEY,
    audio_s3_key TEXT NOT NULL,
    language TEXT,
    created_at TIMESTAMPTZ DEFAULT now()
);


CREATE TABLE IF NOT EXISTS tickets (
    id SERIAL PRIMARY KEY,
    call_id INT REFERENCES calls(id),
    intent TEXT,
    urgency TEXT,
    draft_reply JSONB,
    created_at TIMESTAMPTZ DEFAULT now()
    );