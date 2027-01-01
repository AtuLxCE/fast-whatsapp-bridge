-- Keep the identity lock namespace and ordering used by the general ingress path.
-- Unknown aliases are handled by the normal resolver, outside this function.
CREATE FUNCTION enqueue_known_webhook(channel_id text, entries jsonb) RETURNS boolean
LANGUAGE plpgsql AS $$
DECLARE
    resolved jsonb;
BEGIN
    PERFORM pg_advisory_xact_lock(alias_key)
    FROM (
        SELECT DISTINCT hashtextextended(channel_id || ':' || alias.kind || ':' || alias.value, 0) AS alias_key
        FROM jsonb_array_elements(entries) AS entry(value)
        CROSS JOIN LATERAL (VALUES ('phone', entry.value->>'phone'), ('bsuid', entry.value->>'bsuid')) AS alias(kind,value)
        WHERE alias.value IS NOT NULL
        ORDER BY alias_key
    ) AS ordered;

    INSERT INTO identities(id,channel,phone,bsuid)
    SELECT gen_random_uuid(), channel_id, candidate.phone, candidate.bsuid
    FROM (
        SELECT DISTINCT value->>'phone' AS phone,value->>'bsuid' AS bsuid
        FROM jsonb_array_elements(entries) AS item(value)
        WHERE NOT ((value->>'phone') IS NULL AND (value->>'bsuid') IS NULL)
          AND NOT EXISTS (SELECT 1 FROM jobs WHERE dedupe=item.value->>'dedupe')
    ) candidate
    WHERE ((candidate.phone IS NULL) <> (candidate.bsuid IS NULL))
        AND NOT EXISTS (
            SELECT 1 FROM identities i
            WHERE i.channel=channel_id AND (i.phone=candidate.phone OR i.bsuid=candidate.bsuid)
        )
        AND NOT EXISTS (
            SELECT 1 FROM jsonb_array_elements(entries) AS item(value)
            WHERE value->>'phone' IS NOT NULL AND value->>'bsuid' IS NOT NULL
              AND (value->>'phone'=candidate.phone OR value->>'bsuid'=candidate.bsuid)
        )
    ON CONFLICT DO NOTHING;

    SELECT jsonb_agg(
        jsonb_build_object('kind', batch.value->>'kind', 'dedupe', batch.value->>'dedupe',
            'lane', COALESCE(i.id::text, batch.value->>'lane'),
            'accepted_at', batch.value->>'accepted_at',
            'payload', CASE WHEN i.id IS NULL THEN batch.value->'payload'
                ELSE jsonb_build_object('identity', i.id, 'message', batch.value->'payload') END)
        ORDER BY batch.position)
    INTO resolved
    FROM jsonb_array_elements(entries) WITH ORDINALITY AS batch(value,position)
    LEFT JOIN identities i ON i.channel=channel_id AND (
        i.bsuid=batch.value->>'bsuid' OR
        ((batch.value->>'bsuid') IS NULL AND i.phone=batch.value->>'phone')
    );

    IF EXISTS (SELECT 1 FROM jsonb_array_elements(resolved) AS item(value) WHERE item.value->>'lane' IS NULL) THEN
        RETURN false;
    END IF;

    INSERT INTO jobs(kind,lane,dedupe,payload,accepted_at)
    SELECT value->>'kind',value->>'lane',value->>'dedupe',value->'payload',(value->>'accepted_at')::timestamptz
    FROM jsonb_array_elements(resolved) WITH ORDINALITY AS batch(value,position)
    ORDER BY position ON CONFLICT(dedupe) DO NOTHING;
    RETURN true;
END
$$;
