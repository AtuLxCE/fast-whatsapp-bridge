-- Amortize the channel lock and identity lookups during bursts. The alias
-- resolution fallback keeps its smaller batch for ordered mutation work.
CREATE OR REPLACE FUNCTION promote_webhook_inbox(channel_id text)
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
    SELECT ARRAY(SELECT id FROM webhook_inbox WHERE channel=channel_id ORDER BY id LIMIT 32) INTO batch_ids;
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
