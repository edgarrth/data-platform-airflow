"""Origen y oráculo restringido para las dos capturas de AT-11."""

import csv
import io
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from random import Random

HEADER = (
    "settlement_id",
    "transaction_id",
    "gross_amount",
    "fee",
    "net_amount",
    "currency",
    "business_date",
    "beneficiary_account_ref",
)


@dataclass(frozen=True)
class Payment:
    transaction_id: str
    amount: Decimal
    commission: Decimal
    included_adjustment: Decimal
    account: str = field(repr=False)


def scenario(seed=42):
    random = Random(seed)
    return {
        "s1": Payment(
            "t1",
            Decimal("102.00"),
            Decimal("2.00"),
            Decimal("10.00"),
            f"SYN-ACCT-{random.randrange(10**8):08d}",
        ),
        "s2": Payment(
            "t2",
            Decimal("204.00"),
            Decimal("4.00"),
            Decimal("0.00"),
            f"SYN-ACCT-{random.randrange(10**8):08d}",
        ),
    }


def source_csv(payments, day: date, *, changes=None) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=HEADER)
    writer.writeheader()
    for key, p in sorted(payments.items()):
        row = dict(
            zip(
                HEADER,
                (
                    key,
                    p.transaction_id,
                    p.amount,
                    p.commission,
                    p.amount - p.commission + p.included_adjustment,
                    "PEN",
                    day.isoformat(),
                    p.account,
                ),
                strict=True,
            )
        )
        row.update((changes or {}).get(key, {}))
        writer.writerow(row)
    return output.getvalue().encode("utf-8")
