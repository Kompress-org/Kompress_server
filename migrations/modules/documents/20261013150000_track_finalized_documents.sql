-- Finalizing freezes a document; keeping its output is the legal archive's
-- job. Runs remember when they were finalized instead of an archive row.
ALTER TABLE document_runs ADD COLUMN finalized_at TIMESTAMPTZ;

UPDATE document_runs run SET finalized_at = archive.finalized_at
FROM document_archive archive
WHERE archive.schema_id = run.schema_id AND archive.document_run_id = run.id;

DROP TRIGGER document_runs_archive_fk ON document_runs;
DROP FUNCTION validate_document_run_archive();
ALTER TABLE document_runs DROP COLUMN archive_id;
