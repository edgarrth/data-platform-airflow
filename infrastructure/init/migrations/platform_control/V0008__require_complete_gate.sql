-- Impedir que una escritura directa omita el colector o su control de cobertura.
CREATE FUNCTION control.require_quality_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='INSERT' THEN
        IF NEW.status<>'OPEN' THEN
            RAISE EXCEPTION 'El plan debe comenzar abierto';
        END IF;
        RETURN NEW;
    END IF;
    IF NEW.status='APPROVED' AND EXISTS (
        SELECT 1 FROM jsonb_array_elements(OLD.expected_rules) r
        LEFT JOIN control.quality_result q
          ON q.plan_id=OLD.plan_id AND q.rule_id=r->>'id'
          AND q.check_phase=r->>'phase' AND q.rule_version=r->>'version'
          AND q.dimension=r->>'dimension'
        WHERE q.evaluation_id IS NULL OR q.evaluated IS NULL OR q.evaluated=0
           OR q.evaluated<>q.total OR q.status IN ('NOT_EVALUATED','ERROR')
           OR (q.status='FAIL' AND coalesce((r->>'critical')::boolean,true))
    ) THEN
        RAISE EXCEPTION 'El candidato carece de cobertura o incumple una regla crítica';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_complete_gate BEFORE INSERT OR UPDATE ON control.quality_evaluation_plan
    FOR EACH ROW EXECUTE FUNCTION control.require_quality_gate();
