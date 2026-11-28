CREATE INDEX CONCURRENTLY IF NOT EXISTS metrics_aggregate_instances_by_stream
ON runkit.aggregate_instances (handler_key, stream_id)
WHERE stream_id IS NOT NULL;
