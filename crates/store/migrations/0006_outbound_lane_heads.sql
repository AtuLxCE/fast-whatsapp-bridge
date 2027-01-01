LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE outbound_lane_heads (
    kind text NOT NULL,
    lane text NOT NULL,
    job_id bigint NOT NULL UNIQUE REFERENCES jobs(id) ON DELETE CASCADE,
    ready_at timestamptz NOT NULL,
    PRIMARY KEY (kind,lane)
);
CREATE INDEX outbound_lane_heads_ready ON outbound_lane_heads(kind,ready_at,job_id);

INSERT INTO outbound_lane_heads (kind,lane,job_id,ready_at)
SELECT DISTINCT ON (kind,lane) kind,lane,id,ready_at
FROM jobs WHERE kind<>'inbound' AND state='pending'
ORDER BY kind,lane,id;

CREATE FUNCTION add_outbound_lane_heads() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO outbound_lane_heads (kind,lane,job_id,ready_at)
    SELECT DISTINCT ON (kind,lane) kind,lane,id,ready_at
    FROM inserted_jobs WHERE kind<>'inbound' AND state='pending'
    ORDER BY kind,lane,id
    ON CONFLICT (kind,lane) DO UPDATE SET job_id=EXCLUDED.job_id,ready_at=EXCLUDED.ready_at
    WHERE outbound_lane_heads.job_id>EXCLUDED.job_id;
    RETURN NULL;
END
$$;

CREATE TRIGGER jobs_add_outbound_lane_heads
AFTER INSERT ON jobs REFERENCING NEW TABLE AS inserted_jobs
FOR EACH STATEMENT EXECUTE FUNCTION add_outbound_lane_heads();

CREATE FUNCTION advance_outbound_lane_head() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    next_id bigint;
    next_ready_at timestamptz;
BEGIN
    -- Serialize with inserts for this lane. Read the next pending row after
    -- obtaining the lock so a concurrent committed append is visible.
    PERFORM job_id FROM outbound_lane_heads WHERE kind=OLD.kind AND lane=OLD.lane AND job_id=OLD.id FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF NEW.state='pending' THEN
        UPDATE outbound_lane_heads SET ready_at=NEW.ready_at WHERE kind=OLD.kind AND lane=OLD.lane;
        RETURN NULL;
    END IF;

    SELECT id,ready_at INTO next_id,next_ready_at FROM jobs
    WHERE kind=OLD.kind AND lane=OLD.lane AND state='pending' ORDER BY id LIMIT 1;
    IF FOUND THEN
        UPDATE outbound_lane_heads SET job_id=next_id,ready_at=next_ready_at
        WHERE kind=OLD.kind AND lane=OLD.lane;
    ELSE
        DELETE FROM outbound_lane_heads WHERE kind=OLD.kind AND lane=OLD.lane;
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER jobs_advance_outbound_lane_head
AFTER UPDATE OF state, ready_at ON jobs
FOR EACH ROW WHEN (
    OLD.kind<>'inbound' AND OLD.state='pending'
    AND (OLD.state IS DISTINCT FROM NEW.state OR OLD.ready_at IS DISTINCT FROM NEW.ready_at)
)
EXECUTE FUNCTION advance_outbound_lane_head();
