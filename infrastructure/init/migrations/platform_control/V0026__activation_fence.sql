CREATE FUNCTION ml_control.check_activation() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
DECLARE previous_id uuid;
DECLARE previous_generation bigint;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(NEW.model_id,0));
    SELECT generation,candidate_id INTO previous_generation,previous_id FROM ml_control.active
        WHERE model_id=NEW.model_id;
    IF NEW.generation<>coalesce(previous_generation,0)+1 OR NEW.previous_candidate_id IS DISTINCT FROM previous_id
       OR NOT EXISTS (
          SELECT 1 FROM ml_control.approval a JOIN ml_control.validation v USING(validation_id)
          JOIN ml_control.candidate c USING(candidate_id)
          JOIN ml_control.governance g ON g.candidate_id=c.candidate_id AND g.sha256=c.sha256
          WHERE a.approval_id=NEW.approval_id AND v.decision='APPROVED'
            AND c.candidate_id=NEW.candidate_id AND c.model_id=NEW.model_id AND a.actor::text='ml_validator'
            AND a.actor::text<>c.trainer AND a.expected_generation=NEW.generation-1
       ) THEN RAISE EXCEPTION 'Activación sin aprobación válida o generación obsoleta';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER activation_guard BEFORE INSERT ON ml_control.activation
    FOR EACH ROW EXECUTE FUNCTION ml_control.check_activation();
