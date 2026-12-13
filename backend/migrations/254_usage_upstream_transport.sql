-- Old application instances keep inserting NULL until they are drained.
-- Ingress stream/ws flags cannot reliably identify the upstream protocol.
ALTER TABLE usage_logs
    ADD COLUMN IF NOT EXISTS upstream_transport varchar(8),
    ADD COLUMN IF NOT EXISTS upstream_transport_detail varchar(48);
