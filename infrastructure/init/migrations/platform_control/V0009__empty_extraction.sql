ALTER TABLE control.source_ingestion_observation
    DROP CONSTRAINT source_ingestion_observation_page_count_check,
    ADD CONSTRAINT source_ingestion_observation_page_count_check
        CHECK (page_count>0 OR (page_count=0 AND record_count=0));
