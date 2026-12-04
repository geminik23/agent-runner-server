-- Existing results have no recorded evidence. Expiration removes both in the same row.
ALTER TABLE results ADD COLUMN evidence BLOB
    CHECK (evidence IS NULL OR (typeof(evidence) = 'blob' AND length(evidence) <= 2048));
