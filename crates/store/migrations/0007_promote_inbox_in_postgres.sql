-- Known aliases and independent new identifiers can be promoted as a set.
-- A new business ID paired with a phone may reassign an existing alias, so
-- leave that batch for the general resolver which applies events in order.
CREATE OR REPLACE FUNCTION enqueue_known_webhook(channel_id text, entries jsonb) RETURNS boolean
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(alias_key)
    FROM (
        SELECT DISTINCT hashtextextended(channel_id || ':' || alias.kind || ':' || alias.value, 0) AS alias_key
        FROM jsonb_to_recordset(entries) AS item(phone text,bsuid text)
        CROSS JOIN LATERAL (VALUES ('phone',item.phone),('bsuid',item.bsuid)) AS alias(kind,value)
        WHERE alias.value IS NOT NULL ORDER BY alias_key
    ) ordered;

    IF EXISTS (
        SELECT 1 FROM jsonb_to_recordset(entries) AS item(phone text,bsuid text)
        WHERE item.phone IS NOT NULL AND item.bsuid IS NOT NULL
          AND NOT EXISTS (SELECT 1 FROM identities i WHERE i.channel=channel_id AND i.bsuid=item.bsuid)
    ) THEN
        RETURN false;
    END IF;

    INSERT INTO identities(id,channel,phone,bsuid)
    SELECT gen_random_uuid(),channel_id,candidate.phone,candidate.bsuid
    FROM (
        SELECT DISTINCT item.phone,item.bsuid
        FROM jsonb_to_recordset(entries) AS item(phone text,bsuid text,dedupe text)
        WHERE ((item.phone IS NULL) <> (item.bsuid IS NULL))
          AND NOT EXISTS (SELECT 1 FROM identities i
              WHERE i.channel=channel_id AND (i.phone=item.phone OR i.bsuid=item.bsuid))
          AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.dedupe=item.dedupe)
    ) candidate
    ON CONFLICT DO NOTHING;

    INSERT INTO jobs(kind,lane,dedupe,payload,accepted_at)
    SELECT item.kind, COALESCE(i.id::text,item.lane), item.dedupe,
        CASE WHEN item.kind='inbound' THEN jsonb_build_object('identity',i.id,'message',item.payload)
            ELSE item.payload END,
        item.accepted_at
    FROM ROWS FROM (jsonb_to_recordset(entries) AS (
        kind text,lane text,phone text,bsuid text,dedupe text,payload jsonb,accepted_at timestamptz
    )) WITH ORDINALITY AS item
    LEFT JOIN identities i ON i.channel=channel_id AND (
        (item.bsuid IS NOT NULL AND i.bsuid=item.bsuid) OR
        (item.bsuid IS NULL AND i.phone=item.phone)
    )
    WHERE (item.kind='status' OR i.id IS NOT NULL)
    ORDER BY item.ordinality ON CONFLICT(dedupe) DO NOTHING;
    RETURN true;
END
$$;

CREATE FUNCTION promote_webhook_inbox(channel_id text)
RETURNS TABLE(inbound_count integer,status_count integer,needs_alias_resolution boolean)
LANGUAGE plpgsql AS $$
DECLARE
    batch_ids bigint[];
    entries jsonb;
    incoming integer;
    statuses integer;
BEGIN
    IF NOT pg_try_advisory_xact_lock(hashtextextended('webhook-inbox:' || channel_id,0)) THEN
        RETURN QUERY SELECT 0,0,false;
        RETURN;
    END IF;
    SELECT ARRAY(SELECT id FROM webhook_inbox WHERE channel=channel_id ORDER BY id LIMIT 16) INTO batch_ids;
    IF cardinality(batch_ids)=0 THEN
        RETURN QUERY SELECT 0,0,false;
        RETURN;
    END IF;

    SELECT jsonb_agg(
        CASE WHEN event.value ? 'Message' THEN jsonb_build_object(
            'kind','inbound','phone',event.value->'Message'->>'phone','bsuid',event.value->'Message'->>'bsuid',
            'dedupe','in:' || channel_id || ':' || (event.value->'Message'->>'provider_id'),
            'payload',event.value->'Message','accepted_at',batch.accepted_at)
        ELSE jsonb_build_object(
            'kind','status','lane',channel_id || ':' || (event.value->'Status'->>'provider_id'),
            'dedupe','status:' || channel_id || ':' || (event.value->'Status'->>'provider_id')
                || ':' || (event.value->'Status'->>'status'),
            'payload',event.value->'Status','accepted_at',batch.accepted_at)
        END ORDER BY batch.id,event.position),
        count(*) FILTER (WHERE event.value ? 'Message'), count(*) FILTER (WHERE event.value ? 'Status')
    INTO entries,incoming,statuses
    FROM webhook_inbox batch CROSS JOIN LATERAL jsonb_array_elements(batch.events)
        WITH ORDINALITY AS event(value,position)
    WHERE batch.id=ANY(batch_ids);

    IF NOT enqueue_known_webhook(channel_id,entries) THEN
        RETURN QUERY SELECT 0,0,true;
        RETURN;
    END IF;
    DELETE FROM webhook_inbox WHERE id=ANY(batch_ids);
    RETURN QUERY SELECT incoming,statuses,false;
END
$$;
