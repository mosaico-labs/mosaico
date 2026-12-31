-- Store a SHA-256 hash of each API key payload instead of the payload itself, so the
-- database no longer holds secrets that can authenticate. Existing keys keep working:
-- their payloads are hashed in place. Changing the column type with an expression
-- rewrites the whole table, so no old row version that still holds a payload is left in
-- it. The column is then renamed so that no code can read a hash as a payload, since both
-- are 32 bytes long.
ALTER TABLE api_key_t ALTER COLUMN payload TYPE BYTEA USING sha256(payload);

ALTER TABLE api_key_t RENAME COLUMN payload TO payload_hash;

ALTER TABLE api_key_t
    ADD CONSTRAINT api_key_t_payload_hash_length CHECK (octet_length(payload_hash) = 32);
