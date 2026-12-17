CREATE TABLE ml_control.label_release (
    release_id uuid PRIMARY KEY,
    base_dataset_id uuid NOT NULL REFERENCES ml_control.dataset,
    label_dataset_id uuid NOT NULL REFERENCES ml_control.dataset,
    available_at timestamptz NOT NULL,
    actor name NOT NULL DEFAULT session_user,
    reason text NOT NULL CHECK (length(trim(reason)) BETWEEN 10 AND 500),
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (base_dataset_id<>label_dataset_id),
    UNIQUE (base_dataset_id,label_dataset_id),
    UNIQUE (base_dataset_id,available_at)
);

CREATE FUNCTION ml_control.approve_label_release(
    approval uuid,base uuid,labels uuid,available timestamptz,justification text
) RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE previous ml_control.label_release%ROWTYPE;
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('ml-labels:'||base::text,0));
    SELECT * INTO previous FROM ml_control.label_release WHERE release_id=approval;
    IF FOUND THEN
        IF (previous.base_dataset_id,previous.label_dataset_id,previous.available_at,
            previous.actor,previous.reason) IS DISTINCT FROM
           (base,labels,available,session_user,justification) THEN
            RAISE EXCEPTION 'Identificador de aprobación de etiquetas ya utilizado';
        END IF;
        RETURN approval;
    END IF;
    IF NOT EXISTS (
        SELECT FROM ml_control.dataset b,ml_control.dataset l
        WHERE b.dataset_id=base AND l.dataset_id=labels AND b.step='M01' AND l.step='M01'
          AND b.manifest#>>'{features,object,sha256}'=l.manifest#>>'{features,object,sha256}'
          AND b.manifest#>>'{features,count}'=l.manifest#>>'{features,count}'
          AND b.manifest#>>'{labels,count}'=l.manifest#>>'{labels,count}'
          AND b.manifest#>>'{labels,object,sha256}'<>l.manifest#>>'{labels,object,sha256}'
    ) OR available IS NULL OR available>statement_timestamp() OR EXISTS (
        SELECT FROM ml_control.label_release WHERE base_dataset_id=base AND available_at>=available
    ) THEN
        RAISE EXCEPTION 'La revisión de etiquetas no corresponde al corte o difiere en observaciones';
    END IF;
    INSERT INTO ml_control.label_release(release_id,base_dataset_id,label_dataset_id,available_at,reason)
    VALUES(approval,base,labels,available,justification);
    RETURN approval;
END $$;
REVOKE ALL ON FUNCTION ml_control.approve_label_release(uuid,uuid,uuid,timestamptz,text) FROM PUBLIC;

ALTER TABLE ml_control.evaluation
    ADD COLUMN revision bigint NOT NULL DEFAULT 1,
    ADD COLUMN previous_revision bigint,
    ADD COLUMN label_release_id uuid REFERENCES ml_control.label_release,
    DROP CONSTRAINT evaluation_pkey,
    ADD PRIMARY KEY (model_id,process,as_of,candidate_id,revision),
    ADD FOREIGN KEY (model_id,process,as_of,candidate_id,previous_revision)
        REFERENCES ml_control.evaluation(model_id,process,as_of,candidate_id,revision),
    ADD CHECK ((revision=1 AND previous_revision IS NULL) OR
        (revision>1 AND previous_revision=revision-1 AND label_release_id IS NOT NULL)),
    ADD CHECK (process='M08' OR (revision=1 AND label_release_id IS NULL));

CREATE UNIQUE INDEX evaluation_label_revision ON ml_control.evaluation
    (model_id,process,as_of,candidate_id,label_release_id) NULLS NOT DISTINCT;

CREATE TABLE ml_control.evaluation_input (
    candidate_id uuid NOT NULL REFERENCES ml_control.candidate,
    as_of timestamptz NOT NULL,
    model_id text NOT NULL,
    process text NOT NULL DEFAULT 'M08' CHECK (process='M08'),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision=1),
    positions jsonb NOT NULL CHECK (jsonb_typeof(positions)='array'),
    manifest_sha256 text NOT NULL CHECK (manifest_sha256 ~ '^[0-9a-f]{64}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (candidate_id,as_of),
    FOREIGN KEY (model_id,process,as_of,candidate_id,revision)
        REFERENCES ml_control.evaluation(model_id,process,as_of,candidate_id,revision)
);

CREATE FUNCTION ml_control.check_evaluation_revision() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
DECLARE
    previous ml_control.evaluation%ROWTYPE;
    predecessor_available timestamptz;
    successor_available timestamptz;
    facts text[] := ARRAY['manifest_sha256','snapshots','dataset','artifact_sha256','policy_version','eligible',
                          'week_start','week_end','channel','prediction_coverage'];
    fact text;
BEGIN
    IF NEW.label_release_id IS NOT NULL THEN
        SELECT l.available_at INTO successor_available
        FROM ml_control.label_release l JOIN ml_control.candidate c ON c.dataset_id=l.base_dataset_id
        WHERE l.release_id=NEW.label_release_id AND c.candidate_id=NEW.candidate_id
          AND l.available_at<=NEW.as_of;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'La versión de etiquetas no corresponde al candidato o corte';
        END IF;
        IF NEW.result->>'label_version' IS DISTINCT FROM NEW.label_release_id::text THEN
            RAISE EXCEPTION 'Versión de etiquetas divergente en el resultado';
        END IF;
    END IF;
    IF NEW.previous_revision IS NOT NULL THEN
        SELECT * INTO previous FROM ml_control.evaluation
        WHERE (model_id,process,as_of,candidate_id,revision)=
              (NEW.model_id,NEW.process,NEW.as_of,NEW.candidate_id,NEW.previous_revision);
        IF NOT FOUND THEN
            RAISE EXCEPTION 'No existe el antecedente de la evaluación';
        END IF;
        SELECT available_at INTO predecessor_available FROM ml_control.label_release
        WHERE release_id=previous.label_release_id;
        IF predecessor_available IS NOT NULL AND successor_available<=predecessor_available THEN
            RAISE EXCEPTION 'La versión de etiquetas debe avanzar';
        END IF;
        FOREACH fact IN ARRAY facts LOOP
            IF NEW.result->fact IS DISTINCT FROM previous.result->fact THEN
                RAISE EXCEPTION 'La revisión debe conservar el corte congelado (%).',fact;
            END IF;
        END LOOP;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_evaluation_revision BEFORE INSERT ON ml_control.evaluation
FOR EACH ROW EXECUTE FUNCTION ml_control.check_evaluation_revision();

CREATE FUNCTION ml_control.check_evaluation_input() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
DECLARE
    baseline ml_control.evaluation%ROWTYPE;
    committed bigint;
BEGIN
    SELECT * INTO baseline FROM ml_control.evaluation
    WHERE (model_id,process,as_of,candidate_id,revision)=
          (NEW.model_id,NEW.process,NEW.as_of,NEW.candidate_id,NEW.revision);
    IF NOT FOUND OR baseline.result->>'manifest_sha256' IS DISTINCT FROM NEW.manifest_sha256 THEN
        RAISE EXCEPTION 'La selección debe corresponder a la primera evaluación publicada';
    END IF;
    SELECT count(DISTINCT (p.prediction_id,p.revision)) INTO committed
    FROM jsonb_to_recordset(NEW.positions) f(prediction_id text,revision bigint)
    JOIN ml_control.prediction p USING(prediction_id,revision)
    JOIN ml_control.batch_commit k USING(batch_id)
    WHERE p.candidate_id=NEW.candidate_id AND k.committed_at<=baseline.recorded_at
      AND p.t0<=(NEW.as_of AT TIME ZONE 'America/Lima')::date;
    IF committed<>jsonb_array_length(NEW.positions) THEN
        RAISE EXCEPTION 'La selección contiene predicciones no comprometidas al evaluar';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_evaluation_input BEFORE INSERT ON ml_control.evaluation_input
FOR EACH ROW EXECUTE FUNCTION ml_control.check_evaluation_input();

CREATE FUNCTION ml_control.protect_evaluation_version() RETURNS trigger LANGUAGE plpgsql
SET search_path=pg_catalog AS $$
BEGIN
    RAISE EXCEPTION 'El registro de evaluación publicado es inmutable';
END $$;
CREATE TRIGGER protect_evaluation_version BEFORE UPDATE OR DELETE ON ml_control.evaluation
FOR EACH ROW EXECUTE FUNCTION ml_control.protect_evaluation_version();
CREATE TRIGGER protect_evaluation_input BEFORE UPDATE OR DELETE ON ml_control.evaluation_input
FOR EACH ROW EXECUTE FUNCTION ml_control.protect_evaluation_version();
CREATE TRIGGER protect_label_release BEFORE UPDATE OR DELETE ON ml_control.label_release
FOR EACH ROW EXECUTE FUNCTION ml_control.protect_evaluation_version();

CREATE OR REPLACE VIEW ops_reporting.ml_evaluation AS SELECT * FROM ml_control.evaluation;
CREATE OR REPLACE VIEW ops_reporting.model_alert_state AS
 SELECT DISTINCT ON (e.model_id,e.process) e.model_id,e.process,e.as_of,e.candidate_id,
 e.result->>'state' AS state,e.recorded_at
 FROM ml_control.evaluation e JOIN ml_control.active a USING(model_id,candidate_id)
 ORDER BY e.model_id,e.process,e.as_of DESC,e.revision DESC;
