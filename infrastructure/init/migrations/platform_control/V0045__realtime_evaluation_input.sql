ALTER TABLE ml_control.evaluation_input
    ADD COLUMN realtime_positions jsonb CHECK (jsonb_typeof(realtime_positions)='array');
