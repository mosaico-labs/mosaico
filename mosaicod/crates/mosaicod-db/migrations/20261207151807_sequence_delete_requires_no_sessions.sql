-- A sequence can be deleted only when it has no sessions left, so deleting it never removes an
-- upload in progress or committed data. Sessions and topics no longer cascade from their
-- sequence: deleting a sequence that still has any fails with a foreign key violation.
-- Its notifications are still removed with it.
ALTER TABLE session_t
    DROP CONSTRAINT fk_sequence,
    ADD CONSTRAINT fk_sequence
        FOREIGN KEY (sequence_id)
        REFERENCES sequence_t (sequence_id);

ALTER TABLE topic_t
    DROP CONSTRAINT fk_sequence,
    ADD CONSTRAINT fk_sequence
        FOREIGN KEY (sequence_id)
        REFERENCES sequence_t (sequence_id);
