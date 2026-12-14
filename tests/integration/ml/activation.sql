-- Sólo se ejecuta en el motor efímero de test-activation, sin conexión al laboratorio.
CREATE SCHEMA ops_reporting;
CREATE ROLE ml_validator;
CREATE ROLE ingest;
\i /ddl/V0024__ml.sql
\i /ddl/V0025__ml_prediction.sql
\i /ddl/V0026__activation_fence.sql
\i /ddl/V0035__approval_actor.sql
GRANT USAGE ON SCHEMA ml_control TO ingest, ml_validator;
GRANT SELECT ON ALL TABLES IN SCHEMA ml_control TO ingest;
GRANT INSERT ON ml_control.activation TO ingest;
GRANT INSERT(approval_id,validation_id,reason,expected_generation) ON ml_control.approval TO ml_validator;
INSERT INTO ml_control.dataset VALUES (md5('cut')::uuid,'M01','{}','{}',sha256('cut'));
INSERT INTO ml_control.candidate VALUES (md5('candidate')::uuid,'test_model',md5('cut')::uuid,'ingest','artifact',sha256('artifact'),'{}');
INSERT INTO ml_control.validation VALUES (md5('validation')::uuid,md5('candidate')::uuid,'APPROVED','test','{}');
SET SESSION AUTHORIZATION ingest;
DO $$
BEGIN
 BEGIN
   INSERT INTO ml_control.approval (approval_id,validation_id,reason,expected_generation)
   VALUES (md5('self')::uuid,md5('validation')::uuid,'not allowed',0);
   RAISE EXCEPTION 'Self approval accepted';
 EXCEPTION WHEN insufficient_privilege THEN NULL;
 END;
END $$;
RESET SESSION AUTHORIZATION;
SET SESSION AUTHORIZATION ml_validator;
INSERT INTO ml_control.approval (approval_id,validation_id,reason,expected_generation)
VALUES (md5('decision')::uuid,md5('validation')::uuid,'fixture for test',0),
       (md5('stale')::uuid,md5('validation')::uuid,'same generation',0);
RESET SESSION AUTHORIZATION;
SET SESSION AUTHORIZATION ingest;
DO $$
BEGIN
 BEGIN
   INSERT INTO ml_control.activation VALUES ('test_model',1,md5('candidate')::uuid,md5('decision')::uuid,NULL);
   RAISE EXCEPTION 'Missing catalog evidence accepted' USING ERRCODE='23514';
 EXCEPTION WHEN raise_exception THEN NULL;
 END;
END $$;
RESET SESSION AUTHORIZATION;
INSERT INTO ml_control.governance VALUES(md5('candidate')::uuid,md5('om')::uuid,sha256('artifact'));
SET SESSION AUTHORIZATION ingest;
INSERT INTO ml_control.activation VALUES ('test_model',1,md5('candidate')::uuid,md5('decision')::uuid,NULL);
DO $$
BEGIN
 BEGIN
   INSERT INTO ml_control.activation VALUES ('test_model',2,md5('candidate')::uuid,md5('stale')::uuid,md5('candidate')::uuid);
   RAISE EXCEPTION 'Stale authorization accepted' USING ERRCODE='23514';
 EXCEPTION WHEN raise_exception THEN NULL;
 END;
 IF (SELECT count(*) FROM ml_control.activation)<>1 THEN RAISE EXCEPTION 'Incorrect activation count'; END IF;
END $$;
RESET SESSION AUTHORIZATION;
DO $$
BEGIN
 BEGIN
   UPDATE ml_control.approval SET actor=session_user;
   RAISE EXCEPTION 'Historical actor changed';
 EXCEPTION WHEN check_violation THEN NULL;
 END;
 BEGIN
   INSERT INTO ml_control.approval(approval_id,validation_id,reason,expected_generation,actor)
     VALUES(md5('spoof')::uuid,md5('validation')::uuid,'forged approval',0,'ml_validator');
   RAISE EXCEPTION 'Actor substitution permitted';
 EXCEPTION WHEN check_violation THEN NULL;
 END;
END $$;
SELECT 'PASS' AS activation_guard;
