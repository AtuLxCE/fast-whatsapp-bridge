CREATE TABLE applications (
    id uuid PRIMARY KEY,
    slug text NOT NULL UNIQUE,
    callback_url text NOT NULL,
    callback_secret text NOT NULL,
    api_key_hash bytea NOT NULL UNIQUE
);

CREATE TABLE tenants (
    id uuid PRIMARY KEY,
    app_id uuid NOT NULL REFERENCES applications(id),
    external_id text NOT NULL,
    name text NOT NULL,
    UNIQUE(app_id, external_id)
);

CREATE TABLE identities (
    id uuid PRIMARY KEY,
    channel text NOT NULL,
    phone text,
    bsuid text,
    last_inbound timestamptz NOT NULL DEFAULT '-infinity',
    UNIQUE(channel, phone),
    UNIQUE(channel, bsuid)
);

CREATE TABLE memberships (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    identity_id uuid NOT NULL REFERENCES identities(id),
    user_id text NOT NULL,
    active boolean NOT NULL DEFAULT true,
    UNIQUE(tenant_id, user_id),
    UNIQUE(tenant_id, identity_id)
);
CREATE INDEX memberships_identity ON memberships(identity_id) WHERE active;

CREATE TABLE invitations (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id),
    user_id text NOT NULL,
    expected_phone text NOT NULL,
    token_hash bytea NOT NULL UNIQUE,
    expires_at timestamptz NOT NULL,
    pending_identity uuid REFERENCES identities(id),
    pairing_hash bytea,
    membership_id uuid REFERENCES memberships(id),
    redeemed_at timestamptz
);

CREATE TABLE sessions (
    identity_id uuid PRIMARY KEY REFERENCES identities(id),
    membership_id uuid REFERENCES memberships(id),
    conversation_id uuid NOT NULL UNIQUE
);

CREATE TABLE messages (
    id uuid PRIMARY KEY,
    channel text NOT NULL,
    identity_id uuid NOT NULL REFERENCES identities(id),
    app_id uuid REFERENCES applications(id),
    conversation_id uuid,
    idempotency_key text,
    body jsonb NOT NULL,
    status text NOT NULL DEFAULT 'queued',
    provider_id text,
    simulator_wire jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE(app_id, idempotency_key),
    UNIQUE(channel, provider_id)
);

CREATE TABLE selections (
    token uuid PRIMARY KEY,
    message_id uuid NOT NULL REFERENCES messages(id),
    choice text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX selections_message ON selections(message_id);

CREATE TABLE jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind text NOT NULL CHECK (kind IN ('inbound', 'callback', 'send', 'status')),
    lane text NOT NULL,
    app_id uuid REFERENCES applications(id),
    dedupe text UNIQUE,
    payload jsonb NOT NULL,
    ready_at timestamptz NOT NULL DEFAULT now(),
    lease_until timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'pending',
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    completed_at timestamptz,
    last_error text
);
CREATE INDEX jobs_ready ON jobs(kind, ready_at, id) WHERE state = 'pending';
CREATE INDEX jobs_lane ON jobs(kind, lane, id) WHERE state = 'pending';
CREATE INDEX jobs_app ON jobs(app_id, lease_until) WHERE kind = 'callback' AND state = 'pending';
CREATE INDEX jobs_send_leases ON jobs(lease_until) WHERE kind = 'send' AND state = 'pending';
CREATE INDEX jobs_completed ON jobs(completed_at) WHERE state = 'done';

CREATE TABLE rate_limits (
    app_id uuid NOT NULL REFERENCES applications(id),
    bucket bigint NOT NULL,
    requests integer NOT NULL DEFAULT 1,
    PRIMARY KEY(app_id, bucket)
);
