-- Store a hash of the paths and types of the user metadata of each sequence and topic, so
-- that the distinct shapes (sets of paths and types) can be listed without reading every
-- document. This function computes the hash of the existing rows, while mosaicod computes it
-- in Rust for new ones: both must follow the same rules.
CREATE FUNCTION metadata_shape_of(document jsonb) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT
AS $$
    WITH RECURSIVE node(path, value) AS (
        SELECT NULL::text, document
        UNION ALL
        SELECT child.path, child.value
        FROM node,
        LATERAL (
            SELECT coalesce(node.path || '.', '')
                   -- Replace by * the keys that are identifiers: a UUID, 16 or more
                   -- hexadecimal digits, or 8 or more decimal digits
                   || CASE WHEN member.key ~ '^([0-9A-Fa-f]{8}(-[0-9A-Fa-f]{4}){3}-[0-9A-Fa-f]{12}|[0-9A-Fa-f]{16,}|[0-9]{8,})$'
                           THEN '*'
                           ELSE member.key
                      END,
                   member.value
            FROM jsonb_each(
                CASE WHEN jsonb_typeof(node.value) = 'object' THEN node.value ELSE '{}' END
            ) AS member
            UNION ALL
            SELECT coalesce(node.path, '') || '[*]', element.value
            FROM jsonb_array_elements(
                CASE WHEN jsonb_typeof(node.value) = 'array' THEN node.value ELSE '[]' END
            ) AS element
        ) AS child(path, value)
        -- Leave out the paths that are too long, with everything inside them
        WHERE octet_length(child.path) <= 256
    ),
    field AS (
        SELECT DISTINCT
            path COLLATE "C" AS path,
            CASE
                WHEN jsonb_typeof(value) <> 'number' THEN jsonb_typeof(value)
                WHEN scale(value::numeric) = 0 THEN 'integer'
                ELSE 'float'
            END COLLATE "C" AS type
        FROM node
        WHERE path IS NOT NULL
    )
    SELECT ('x' || encode(substring(sha256(convert_to(
                coalesce(string_agg(path || E'\t' || type || E'\n', '' ORDER BY path, type), ''),
                'UTF8'
           )) FROM 1 FOR 8), 'hex'))::bit(64)::bigint
    FROM field
$$;

-- Each column is added as a generated one, which fills the existing rows while rewriting the
-- table once and, unlike an UPDATE, leaves no dead rows. Dropping the expression then makes
-- it a plain column, written by mosaicod on insert.
ALTER TABLE sequence_t
    ADD COLUMN metadata_shape BIGINT GENERATED ALWAYS AS (metadata_shape_of(user_metadata)) STORED;
ALTER TABLE sequence_t
    ALTER COLUMN metadata_shape DROP EXPRESSION;

ALTER TABLE topic_t
    ADD COLUMN metadata_shape BIGINT GENERATED ALWAYS AS (metadata_shape_of(user_metadata)) STORED;
ALTER TABLE topic_t
    ALTER COLUMN metadata_shape DROP EXPRESSION;

DROP FUNCTION metadata_shape_of(jsonb);

ALTER TABLE sequence_t
    ADD CONSTRAINT sequence_metadata_shape_check
        CHECK ((metadata_shape IS NULL) = (user_metadata IS NULL));

ALTER TABLE topic_t
    ADD CONSTRAINT topic_metadata_shape_check
        CHECK ((metadata_shape IS NULL) = (user_metadata IS NULL));

CREATE INDEX sequence_metadata_shape_idx ON sequence_t (metadata_shape, sequence_id);
CREATE INDEX topic_metadata_shape_idx ON topic_t (metadata_shape, topic_id);
