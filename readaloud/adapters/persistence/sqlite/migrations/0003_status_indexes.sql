-- 0003_status_indexes: covering indexes for the computed status (decision A, DESIGN_LOG D6).
-- Status is derived per section by one SQL CASE (legacy_view.STATUS_SQL). Each of its lookups
-- is keyed by section_id first, so these indexes answer it without touching table rows.
-- Measured on the migrated real data: the queue's 90k-section count 440 ms -> 91 ms
-- (together with the page-cache / mmap settings in connection.py).

CREATE INDEX idx_sections_work_live ON sections(work_id, removed_at, id);
CREATE INDEX idx_jobs_section_state ON jobs(section_id, state, stage);
CREATE INDEX idx_stage_records_section_state ON stage_records(section_id, stage, state);
ANALYZE;
