LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE;

ALTER TABLE outbound_lane_heads ADD COLUMN app_id uuid;
UPDATE outbound_lane_heads h SET app_id=j.app_id
FROM jobs j WHERE h.kind='callback' AND j.id=h.job_id;

CREATE INDEX outbound_callback_app_ready
ON outbound_lane_heads(app_id,ready_at,job_id) WHERE kind='callback';

CREATE INDEX jobs_callback_active_leases
ON jobs(lease_until,app_id)
WHERE kind='callback' AND state='pending' AND lease_until IS NOT NULL;

CREATE OR REPLACE FUNCTION add_outbound_lane_heads() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO outbound_lane_heads (kind,lane,job_id,ready_at,app_id)
    SELECT DISTINCT ON (kind,lane) kind,lane,id,ready_at,app_id
    FROM inserted_jobs WHERE kind<>'inbound' AND state='pending'
    ORDER BY kind,lane,id
    ON CONFLICT (kind,lane) DO UPDATE SET
        job_id=EXCLUDED.job_id,ready_at=EXCLUDED.ready_at,app_id=EXCLUDED.app_id
    WHERE outbound_lane_heads.job_id>EXCLUDED.job_id;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION advance_outbound_lane_head() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    next_id bigint;
    next_ready_at timestamptz;
    next_app_id uuid;
BEGIN
    PERFORM job_id FROM outbound_lane_heads WHERE kind=OLD.kind AND lane=OLD.lane AND job_id=OLD.id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF NEW.state='pending' THEN
        UPDATE outbound_lane_heads SET ready_at=NEW.ready_at WHERE kind=OLD.kind AND lane=OLD.lane;
        RETURN NULL;
    END IF;
    SELECT id,ready_at,app_id INTO next_id,next_ready_at,next_app_id FROM jobs
    WHERE kind=OLD.kind AND lane=OLD.lane AND state='pending' ORDER BY id LIMIT 1;
    IF FOUND THEN
        UPDATE outbound_lane_heads SET job_id=next_id,ready_at=next_ready_at,app_id=next_app_id
        WHERE kind=OLD.kind AND lane=OLD.lane;
    ELSE
        DELETE FROM outbound_lane_heads WHERE kind=OLD.kind AND lane=OLD.lane;
    END IF;
    RETURN NULL;
END
$$;
