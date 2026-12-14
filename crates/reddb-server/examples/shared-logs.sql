CREATE TABLE shared_logs (
    organization_id TEXT NOT NULL,
    database_id TEXT NOT NULL,
    ts_ns BIGINT NOT NULL,
    message TEXT NOT NULL
) APPEND ONLY TENANT BY (organization_id);
