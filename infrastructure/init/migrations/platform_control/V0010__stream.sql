CREATE TABLE control.seed_manifest (
    seed_id text PRIMARY KEY, version integer NOT NULL CHECK (version>0),
    digest text NOT NULL, counts jsonb NOT NULL, oracle jsonb NOT NULL,
    committed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE control.stream_window (
    window_id uuid PRIMARY KEY,
    dataset text NOT NULL, generation uuid NOT NULL,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    closed_at timestamptz, reason text CHECK(reason IN ('TIME','VOLUME')),
    record_count bigint NOT NULL DEFAULT 0 CHECK(record_count>=0),
    offsets jsonb NOT NULL DEFAULT '{}',
    notified_at timestamptz, consumed_at timestamptz,
    CHECK ((closed_at IS NULL) = (reason IS NULL))
);
CREATE UNIQUE INDEX stream_open ON control.stream_window(dataset,generation) WHERE closed_at IS NULL;
CREATE TABLE control.stream_delivery (
    generation uuid NOT NULL, topic text NOT NULL, partition_id integer NOT NULL CHECK(partition_id>=0),
    kafka_offset bigint NOT NULL CHECK(kafka_offset>=0), window_id uuid NOT NULL REFERENCES control.stream_window,
    manifest text NOT NULL, digest bytea NOT NULL CHECK(octet_length(digest)=32), ordinal integer NOT NULL,
    PRIMARY KEY (generation,topic,partition_id,kafka_offset)
);
CREATE INDEX deliveries_by_window ON control.stream_delivery(window_id);
