-- CREATE delivery_queue TABLE
-- Relays and forwards are recorded in the same transaction as the message. The
-- idempotency key is unique for all time, including delivered jobs, so a client
-- retry with the same Message-ID cannot send the message upstream twice.
CREATE TABLE IF NOT EXISTS {{ tenant "delivery_queue" }} (
	IdempotencyKey TEXT PRIMARY KEY NOT NULL,
	MessageID TEXT NOT NULL,
	Kind TEXT NOT NULL,
	Sender TEXT NOT NULL,
	Recipients TEXT NOT NULL,
	Created INTEGER NOT NULL,
	Attempts INTEGER NOT NULL DEFAULT 0,
	NextAttempt INTEGER NOT NULL DEFAULT 0,
	Delivered INTEGER NOT NULL DEFAULT 0,
	LastError TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS {{ tenant "idx_delivery_queue_pending" }}
	ON {{ tenant "delivery_queue" }} (Delivered, NextAttempt);
