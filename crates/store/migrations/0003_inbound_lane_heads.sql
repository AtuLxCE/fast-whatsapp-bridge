-- Index one pending inbound job per lane instead of filtering the entire backlog.
-- Block writers while backfilling so old and new workers see the same queue.
LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE inbound_lane_heads (
    lane text PRIMARY KEY,
    job_id bigint NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    ready_at timestamptz NOT NULL
);

CREATE INDEX inbound_lane_heads_ready ON inbound_lane_heads(ready_at, job_id);

INSERT INTO inbound_lane_heads (lane, job_id, ready_at)
SELECT DISTINCT ON (lane) lane, id, ready_at
FROM jobs WHERE kind='inbound' AND state='pending'
ORDER BY lane, id;

CREATE FUNCTION add_inbound_lane_heads() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO inbound_lane_heads (lane, job_id, ready_at)
    SELECT DISTINCT ON (lane) lane, id, ready_at
    FROM inserted_jobs WHERE kind='inbound' AND state='pending'
    ORDER BY lane, id
    ON CONFLICT (lane) DO UPDATE SET
        job_id=EXCLUDED.job_id, ready_at=EXCLUDED.ready_at
        WHERE inbound_lane_heads.job_id>EXCLUDED.job_id;
    -- Even when the earlier head wins, ON CONFLICT locks the lane until the
    -- insert commits. A finishing worker can then see the new job.
    RETURN NULL;
END
$$;

CREATE TRIGGER jobs_add_inbound_lane_heads
AFTER INSERT ON jobs REFERENCING NEW TABLE AS inserted_jobs
FOR EACH STATEMENT EXECUTE FUNCTION add_inbound_lane_heads();

CREATE FUNCTION advance_inbound_lane_head() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    next_id bigint;
    next_ready_at timestamptz;
BEGIN
    PERFORM job_id FROM inbound_lane_heads WHERE lane=OLD.lane AND job_id=OLD.id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF NEW.state='pending' THEN
        UPDATE inbound_lane_heads SET ready_at=NEW.ready_at WHERE lane=OLD.lane;
        RETURN NULL;
    END IF;

    SELECT id, ready_at INTO next_id, next_ready_at FROM jobs
    WHERE kind='inbound' AND state='pending' AND lane=OLD.lane
    ORDER BY id LIMIT 1;
    IF FOUND THEN
        UPDATE inbound_lane_heads SET job_id=next_id, ready_at=next_ready_at WHERE lane=OLD.lane;
    ELSE
        DELETE FROM inbound_lane_heads WHERE lane=OLD.lane;
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER jobs_advance_inbound_lane_head
AFTER UPDATE OF state, ready_at ON jobs
FOR EACH ROW WHEN (
    OLD.kind='inbound' AND OLD.state='pending'
    AND (OLD.state IS DISTINCT FROM NEW.state OR OLD.ready_at IS DISTINCT FROM NEW.ready_at)
)
EXECUTE FUNCTION advance_inbound_lane_head();
