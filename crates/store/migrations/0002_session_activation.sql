ALTER TABLE sessions ADD COLUMN activated_at timestamptz NOT NULL DEFAULT '-infinity';
UPDATE sessions s SET activated_at=i.last_inbound FROM identities i WHERE s.identity_id=i.id;
