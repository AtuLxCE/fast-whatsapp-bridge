WITH tenant AS (
    INSERT INTO tenants(id,app_id,external_id,name)
    SELECT gen_random_uuid(),id,'callback-load-test','Callback load test'
    FROM applications WHERE slug='benchmark'
    ON CONFLICT (app_id,external_id) DO UPDATE SET name=EXCLUDED.name RETURNING id
), senders AS (
    INSERT INTO identities(id,channel,phone)
    SELECT gen_random_uuid(),'1000001','1555012'||lpad(number::text,4,'0')
    FROM generate_series(0,999) AS number
    RETURNING id,phone
), linked AS (
    INSERT INTO memberships(id,tenant_id,identity_id,user_id)
    SELECT gen_random_uuid(),tenant.id,senders.id,senders.phone
    FROM tenant CROSS JOIN senders RETURNING id,identity_id
)
INSERT INTO sessions(identity_id,membership_id,conversation_id)
SELECT linked.identity_id,linked.id,gen_random_uuid() FROM linked;
