-- Referencias de la observación original por entrega, sin copiar etiquetas ni scores.
CREATE TABLE ml_control.prediction_observation (
    receipt bigint PRIMARY KEY REFERENCES ml_control.prediction_delivery(receipt),
    entity_key bytea NOT NULL CHECK(octet_length(entity_key)=32),
    feature_snapshot_id uuid NOT NULL REFERENCES ml_control.dataset,
    feature_sha256 bytea CHECK(octet_length(feature_sha256)=32),
    feature_event_time timestamptz,
    feature_available_at timestamptz,
    CHECK(
        (feature_sha256 IS NULL AND feature_event_time IS NULL AND feature_available_at IS NULL)
        OR (feature_sha256 IS NOT NULL AND feature_event_time IS NOT NULL AND feature_available_at IS NOT NULL
            AND feature_event_time<=feature_available_at)
    )
);
