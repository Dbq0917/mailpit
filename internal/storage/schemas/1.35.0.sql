-- MERGE DUPLICATE MESSAGE IDs BEFORE MAKING MessageID UNIQUE
-- Messages without a Message-ID are left alone, so they do not conflict.
{{ deduplicateMessageIDs }}

CREATE UNIQUE INDEX IF NOT EXISTS {{ tenant "idx_message_id_unique" }}
	ON {{ tenant "mailbox" }} (MessageID)
	WHERE MessageID <> '';
