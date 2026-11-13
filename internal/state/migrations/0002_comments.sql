-- Comments for psql's \d+ and database tools. {{schema}} is the state schema.
COMMENT ON TABLE {{schema}}.schema_migrations IS 'imposm-operator: migrations applied to this state schema';
COMMENT ON COLUMN {{schema}}.schema_migrations.version IS 'Migration number';
COMMENT ON COLUMN {{schema}}.schema_migrations.applied_at IS 'When it was applied';

COMMENT ON TABLE {{schema}}.target IS 'imposm-operator: the syncs using this state schema, one row per sync';
COMMENT ON COLUMN {{schema}}.target.id IS 'Row id';
COMMENT ON COLUMN {{schema}}.target.name IS 'The sync: <namespace>/<name> of its ImposmSync or ConfigMap';
COMMENT ON COLUMN {{schema}}.target.created_at IS 'When the sync first ran';

COMMENT ON TABLE {{schema}}.import IS 'imposm-operator: every import of a sync (a snapshot imported by imposm), from download to deploy; at most one deployed per sync';
COMMENT ON COLUMN {{schema}}.import.id IS 'Import id (status.importID)';
COMMENT ON COLUMN {{schema}}.import.target_id IS 'The sync (target.id)';
COMMENT ON COLUMN {{schema}}.import.pbf_url IS 'The snapshot imported';
COMMENT ON COLUMN {{schema}}.import.replication_url IS 'The replication its diffs come from';
COMMENT ON COLUMN {{schema}}.import.config_hash IS 'Hash of what the import depends on: mapping, SRID, table prefix, limitTo, schemas; a change re-imports';
COMMENT ON COLUMN {{schema}}.import.reason IS 'Why it was started: Initial, MappingChanged, SRIDChanged, LimitToChanged, SourceChanged, ConfigChanged, ReimportAction, CacheLost, Recovery';
COMMENT ON COLUMN {{schema}}.import.sequence IS 'Replication sequence of the snapshot, in the configured replication';
COMMENT ON COLUMN {{schema}}.import.timestamp IS 'Data time of the snapshot';
COMMENT ON COLUMN {{schema}}.import.pbf_md5 IS 'md5 of the snapshot file';
COMMENT ON COLUMN {{schema}}.import.phase IS 'pending, downloaded, read, written, optimized, ready, deployed (production), reverted, superseded or needs_reimport';
COMMENT ON COLUMN {{schema}}.import.last_error IS 'The last error of a run on this import';
COMMENT ON COLUMN {{schema}}.import.backup_kept IS 'The backup schema holds the production data this import replaced (revert-deploy needs it)';
COMMENT ON COLUMN {{schema}}.import.created_at IS 'When the import started';
COMMENT ON COLUMN {{schema}}.import.updated_at IS 'When the row last changed';
COMMENT ON COLUMN {{schema}}.import.deployed_at IS 'When it was deployed to production';

COMMENT ON TABLE {{schema}}.diff_batch IS 'imposm-operator: every chunk of replication diffs applied (or tried) on an import';
COMMENT ON COLUMN {{schema}}.diff_batch.id IS 'Row id';
COMMENT ON COLUMN {{schema}}.diff_batch.import_id IS 'The import (import.id)';
COMMENT ON COLUMN {{schema}}.diff_batch.from_seq IS 'First replication sequence of the chunk';
COMMENT ON COLUMN {{schema}}.diff_batch.to_seq IS 'Last replication sequence of the chunk';
COMMENT ON COLUMN {{schema}}.diff_batch.to_timestamp IS 'Data time after the chunk';
COMMENT ON COLUMN {{schema}}.diff_batch.target_schema IS 'Schema the diffs were applied to (production, or the import schema while catching up)';
COMMENT ON COLUMN {{schema}}.diff_batch.status IS 'running, applied or failed';
COMMENT ON COLUMN {{schema}}.diff_batch.error IS 'Why it failed';
COMMENT ON COLUMN {{schema}}.diff_batch.note IS 'Remarks, e.g. a chunk recovered after imposm was killed';
COMMENT ON COLUMN {{schema}}.diff_batch.started_at IS 'When it started';
COMMENT ON COLUMN {{schema}}.diff_batch.finished_at IS 'When it finished';
