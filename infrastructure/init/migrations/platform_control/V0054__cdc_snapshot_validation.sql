-- El cotejo contra snapshots y la validación de continuidad son evidencias distintas.
ALTER TABLE control.cdc_validation ADD COLUMN snapshot_records integer
    CHECK (snapshot_records BETWEEN 0 AND accepted + duplicates);
