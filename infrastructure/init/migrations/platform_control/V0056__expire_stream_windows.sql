CREATE FUNCTION control.expire_stream_windows(max_age_seconds integer)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE closed integer;
BEGIN
    IF max_age_seconds IS NULL OR max_age_seconds NOT BETWEEN 60 AND 1800 THEN
        RAISE EXCEPTION 'Plazo de transporte fuera del rango autorizado';
    END IF;
    WITH expired AS (
        SELECT window_id FROM control.stream_window
        WHERE closed_at IS NULL AND record_count>0
          AND opened_at<=statement_timestamp()-make_interval(secs=>max_age_seconds)
        ORDER BY opened_at,window_id LIMIT 32 FOR UPDATE SKIP LOCKED
    )
    UPDATE control.stream_window w SET closed_at=clock_timestamp(),reason='TIME'
    FROM expired e WHERE w.window_id=e.window_id;
    GET DIAGNOSTICS closed=ROW_COUNT;
    RETURN closed;
END $$;
REVOKE ALL ON FUNCTION control.expire_stream_windows(integer) FROM PUBLIC;
