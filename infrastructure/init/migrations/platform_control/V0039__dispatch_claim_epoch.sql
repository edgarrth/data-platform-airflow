ALTER TABLE control.transport_outbox
    ADD COLUMN claim_epoch bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT transport_outbox_claim_epoch_nonnegative CHECK (claim_epoch >= 0);
