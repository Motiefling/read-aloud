-- 0012_start_number: start a novel at a chapter number; the chapters before it are listed without being fetched (DESIGN_LOG D49).
-- The number waits here until the site's list has been read, and is empty again after that.

ALTER TABLE acquire_requests ADD COLUMN start_number INTEGER CHECK (start_number > 0);
