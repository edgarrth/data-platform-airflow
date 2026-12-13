CREATE TABLE control.quality_evaluation_plan (
    plan_id uuid PRIMARY KEY,
    case_id text NOT NULL,
    variant text NOT NULL,
    layer text NOT NULL,
    candidate_id uuid NOT NULL,
    batch_id uuid NOT NULL REFERENCES control.data_batch,
    business_date date NOT NULL,
    input_refs jsonb NOT NULL CHECK (jsonb_typeof(input_refs)='object'),
    rules_sha256 bytea NOT NULL CHECK (octet_length(rules_sha256)=32),
    code_version text NOT NULL,
    expected_rules jsonb NOT NULL CHECK (jsonb_array_length(expected_rules)>0),
    gate_policy text NOT NULL,
    previous_plan_id uuid REFERENCES control.quality_evaluation_plan,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    status text NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','APPROVED','BLOCKED')),
    closed_at timestamptz,
    CHECK ((status='OPEN')=(closed_at IS NULL))
);

CREATE TABLE control.quality_result (
    evaluation_id uuid PRIMARY KEY,
    plan_id uuid NOT NULL REFERENCES control.quality_evaluation_plan,
    rule_id text NOT NULL,
    rule_version text NOT NULL,
    dimension text NOT NULL,
    check_phase text NOT NULL,
    status text NOT NULL CHECK (status IN ('PASS','FAIL','ERROR','NOT_EVALUATED')),
    cause text,
    total bigint CHECK (total>=0),
    evaluated bigint CHECK (evaluated BETWEEN 0 AND total),
    excluded bigint GENERATED ALWAYS AS (total-evaluated) STORED,
    numerator bigint CHECK (numerator BETWEEN 0 AND evaluated),
    denominator bigint GENERATED ALWAYS AS (evaluated) STORED,
    threshold numeric NOT NULL,
    evidence jsonb NOT NULL,
    executor text NOT NULL,
    dag_id text,
    run_id text NOT NULL,
    task_id text NOT NULL,
    started_at timestamptz,
    finished_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(plan_id,rule_id,rule_version,check_phase),
    CHECK (status='PASS' OR cause IS NOT NULL),
    CHECK (status NOT IN ('PASS','FAIL') OR
        (total IS NOT NULL AND evaluated IS NOT NULL AND evaluated>0 AND numerator IS NOT NULL)),
    CHECK (status<>'PASS' OR (total=evaluated AND numerator<=threshold)),
    CHECK (status<>'FAIL' OR numerator>threshold)
);

CREATE FUNCTION control.guard_quality_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND TG_TABLE_NAME='quality_evaluation_plan' THEN
        IF OLD.status='OPEN' AND NEW.status IN ('APPROVED','BLOCKED')
           AND (to_jsonb(OLD)-'status'-'closed_at')=(to_jsonb(NEW)-'status'-'closed_at') THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'El historial de calidad es inmutable';
END $$;

CREATE TRIGGER freeze_plan BEFORE UPDATE OR DELETE ON control.quality_evaluation_plan
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();
CREATE TRIGGER freeze_results BEFORE UPDATE OR DELETE ON control.quality_result
    FOR EACH ROW EXECUTE FUNCTION control.guard_quality_history();

CREATE FUNCTION control.check_quality_rule() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    rules jsonb;
BEGIN
    SELECT expected_rules INTO rules FROM control.quality_evaluation_plan
      WHERE plan_id=NEW.plan_id AND status='OPEN' FOR SHARE;
    IF rules IS NULL OR NOT EXISTS (
        SELECT 1 FROM jsonb_array_elements(rules) r
        WHERE r->>'id'=NEW.rule_id AND r->>'phase'=NEW.check_phase
          AND r->>'version'=NEW.rule_version AND r->>'dimension'=NEW.dimension
          AND (r->>'max')::numeric=NEW.threshold
    ) THEN
        RAISE EXCEPTION 'Regla ajena al plan abierto';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER require_planned_rule BEFORE INSERT ON control.quality_result
    FOR EACH ROW EXECUTE FUNCTION control.check_quality_rule();
