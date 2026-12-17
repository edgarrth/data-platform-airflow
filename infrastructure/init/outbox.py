"""Outbox transaccional del simulador. El lock de PostgreSQL dura hasta el ACK de Kafka."""


def event(row, identity):
    return dict(
        row,
        event_id=f"{identity}-v{row['source_version']}",
        event_time=row["occurred_at"],
        schema_version=1,
    )


def stage(cur, seed):
    cur.execute("""INSERT INTO payments.authorizations(authorization_id,card_id,merchant_id,amount,currency,status,occurred_at)
        SELECT authorization_id,card_id,merchant_id,amount,currency,status,occurred_at FROM batch ON CONFLICT DO NOTHING""")
    cur.execute(
        """INSERT INTO payments.authorization_outbox(event_id,seed_id,authorization_id,source_version,payload)
        SELECT b.payload->>'event_id',%s,a.authorization_id,a.source_version,b.payload
        FROM batch b JOIN payments.authorizations a USING(authorization_id,card_id,merchant_id,amount,currency,status,occurred_at)
        WHERE a.source_version=(b.payload->>'source_version')::bigint ON CONFLICT DO NOTHING""",
        (seed,),
    )
    cur.execute(
        """SELECT count(*) FROM batch b LEFT JOIN payments.authorization_outbox o
        ON o.event_id=b.payload->>'event_id' AND o.payload=b.payload AND o.seed_id=%s WHERE o.event_id IS NULL""",
        (seed,),
    )
    if cur.fetchone()[0]:
        raise ValueError("La autorización y el evento no coinciden")


def deliver(db, seed, size, already_sent, publish):
    with db.transaction():
        rows = db.execute(
            """SELECT authorization_id,payload FROM payments.authorization_outbox
            WHERE seed_id=%s AND sent_at IS NULL ORDER BY event_id FOR UPDATE SKIP LOCKED""",
            (seed,),
        ).fetchall()
        # Un recibo read_committed acredita el mismo lote en caso de perder la respuesta al commit.
        if not already_sent(seed):
            if not size or len(rows) != size:
                raise ValueError("Lote incompleto o reclamado por otro publicador")
            publish(rows)
        if rows:
            result = db.execute(
                """UPDATE payments.authorization_outbox SET sent_at=clock_timestamp()
                WHERE seed_id=%s AND sent_at IS NULL AND event_id=ANY(%s)""",
                (seed, [row["event_id"] for _, row in rows]),
            )
            if result.rowcount != len(rows):
                raise ValueError("ACK fuera de la reclamación")
