-- D-73. Conservar cada entrega. La comparación se hace sobre el conjunto completo.
CREATE TABLE ml_control.prediction_delivery (
    receipt bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    generation uuid NOT NULL, topic text NOT NULL CHECK(topic='risk.predictions.v1'),
    partition_id integer NOT NULL, kafka_offset bigint NOT NULL,
    prediction_id text NOT NULL CHECK(prediction_id ~ '^[0-9a-f]{64}$'),
    revision bigint NOT NULL CHECK(revision>0),
    candidate_id uuid REFERENCES ml_control.candidate,
    decision_at timestamptz NOT NULL,
    decision text NOT NULL CHECK(decision IN ('PENDING_MODEL','NOT_EVALUABLE','REVIEW','PASS')),
    score numeric CHECK(score BETWEEN 0 AND 1),
    provenance bytea NOT NULL CHECK(octet_length(provenance)=32),
    policy text NOT NULL CHECK(policy='calibrated-absolute-v1'),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK((decision IN ('REVIEW','PASS'))=(score IS NOT NULL)),
    CHECK((decision='PENDING_MODEL')=(candidate_id IS NULL)),
    PRIMARY KEY(generation,topic,partition_id,kafka_offset),
    FOREIGN KEY(generation,topic,partition_id,kafka_offset)
        REFERENCES control.stream_delivery(generation,topic,partition_id,kafka_offset)
);
CREATE INDEX prediction_key ON ml_control.prediction_delivery(prediction_id,revision,receipt);
CREATE TABLE ml_control.prediction_rejection (
    generation uuid NOT NULL,topic text NOT NULL CHECK(topic='risk.predictions.v1'),
    partition_id integer NOT NULL,kafka_offset bigint NOT NULL,
    cause text NOT NULL, rejected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(generation,topic,partition_id,kafka_offset),
    FOREIGN KEY(generation,topic,partition_id,kafka_offset)
        REFERENCES control.stream_delivery(generation,topic,partition_id,kafka_offset)
);
CREATE VIEW ml_control.model_prediction_index AS
WITH received AS (
    SELECT d.*,min(receipt) OVER(PARTITION BY prediction_id,revision,generation,partition_id) first_partition
    FROM ml_control.prediction_delivery d
), aggregate_scores AS (
    SELECT prediction_id,revision,min(score) low,max(score) high,count(*) deliveries,
        count(DISTINCT provenance)>1 OR count(DISTINCT decision)>1 OR
        coalesce(max(score)-min(score)>0.000000001,false) disputed,
        (array_agg(receipt ORDER BY first_partition,kafka_offset))[1] representative
    FROM received GROUP BY prediction_id,revision
)
SELECT 'REALTIME'::text AS channel,a.prediction_id,a.revision,p.candidate_id,p.decision_at,
    CASE WHEN a.disputed THEN 'DISPUTED' ELSE p.decision END AS status,
    CASE WHEN NOT a.disputed THEN p.score END AS score,a.low,a.high,a.deliveries,
    CASE WHEN NOT a.disputed THEN p.receipt END AS representative,
    CASE WHEN NOT a.disputed THEN r.gold_snapshot_id END AS snapshot_id
FROM aggregate_scores a JOIN received p ON p.receipt=a.representative
JOIN control.stream_delivery s USING(generation,topic,partition_id,kafka_offset)
LEFT JOIN control.risk_publication r ON r.window_id=s.window_id AND r.owner='M07'
UNION ALL
SELECT 'BATCH',p.prediction_id,p.revision,p.candidate_id,b.decision_at,p.decision,
    p.score::numeric,p.score::numeric,p.score::numeric,1,NULL,k.snapshot_id
FROM ml_control.prediction p JOIN ml_control.batch_manifest b USING(batch_id)
JOIN ml_control.batch_commit k USING(batch_id);

CREATE VIEW ops_reporting.prediction_coverage AS
SELECT channel,status,count(*) identities,sum(deliveries-1) replays,
    count(*) FILTER(WHERE high>low) prediction_divergence,
    count(*) FILTER(WHERE snapshot_id IS NOT NULL AND status IN ('PASS','REVIEW')) eligible
FROM ml_control.model_prediction_index GROUP BY channel,status;
