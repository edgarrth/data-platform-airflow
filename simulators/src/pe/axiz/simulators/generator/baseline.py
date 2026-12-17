"""Un mismo grafo de identificadores para las cinco fuentes de laboratorio."""

import csv
import hashlib
import io
import json
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from random import Random
from zoneinfo import ZoneInfo

from .settlements import HEADER

SCALES = {"tiny": (1000, 100, 12500, 10000, 10), "small": (5000, 500, 125000, 100000, 30)}
LIMA = ZoneInfo("America/Lima")


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Baseline:
    seed: int = 42
    scale: str = "tiny"
    start: date = date(2026, 1, 1)
    days: int = 30
    scenario: str = "baseline"
    version: int = 1

    def __post_init__(self):
        if (
            self.scale not in SCALES
            or not 1 <= self.days <= 366
            or self.scenario not in ("baseline", "risk_stress_v1", "risk_concept_drift_v1")
        ):
            raise ValueError("Escenario o ventana no soportados")

    @property
    def identity(self):
        return hashlib.sha256(encode({**asdict(self), "start": self.start.isoformat()})).hexdigest()

    @property
    def counts(self):
        clients, stores, auth, payments, files = SCALES[self.scale]
        return dict(
            customers=clients,
            cards=clients,
            merchants=stores,
            terminals=2 * stores,
            authorizations=auth,
            payments=payments,
            disputes=payments // 100,
            files=files,
        )

    def events(self):
        rng = Random(self.seed)
        sizes = self.counts
        start = datetime.combine(self.start, datetime.min.time(), tzinfo=LIMA)
        for index in range(sizes["authorizations"]):
            number = index + 1
            customer = rng.randrange(sizes["customers"]) + 1
            merchant = rng.randrange(sizes["merchants"]) + 1
            instant = start + timedelta(
                seconds=(index * self.days * 86400) // sizes["authorizations"]
            )
            amount = Decimal(rng.randint(500, 150000)).scaleb(-2)
            auth = dict(
                authorization_id=f"AUTH-{number:08}",
                card_id=f"tok_{customer:06}",
                merchant_id=f"MER-{merchant:05}",
                amount=str(amount),
                currency="PEN" if number % 8 else "USD",
                occurred_at=instant.isoformat(),
                status="APPROVED" if number % 5 else "DECLINED",
                source_version=1,
            )
            payment = None
            if number % 5:
                status = (
                    "FAILED" if number % 19 == 0 else "REVERSED" if number % 37 == 0 else "CAPTURED"
                )
                payment = {
                    **auth,
                    "transaction_id": f"TX-{number:08}",
                    "status": status,
                    "business_date": instant.date().isoformat(),
                }
            yield auth, payment

    def files(self):
        total = self.counts["files"]
        buffers = [io.StringIO(newline="") for _ in range(total)]
        writers = [csv.writer(buf) for buf in buffers]
        for writer in writers:
            writer.writerow(HEADER)
        for idx, (_, payment) in enumerate(self.events()):
            if not payment or payment["status"] != "CAPTURED":
                continue
            gross = Decimal(payment["amount"])
            fee = (gross * Decimal("0.02")).quantize(Decimal("0.01"))
            writer = writers[idx * total // self.counts["authorizations"]]
            writer.writerow(
                [
                    f"SET-{idx + 1:08}",
                    payment["transaction_id"],
                    gross,
                    fee,
                    gross - fee,
                    payment["currency"],
                    payment["business_date"],
                    "SYN-ACCT-" + payment["card_id"][4:].zfill(8),
                ]
            )
        for idx, buffer in enumerate(buffers):
            day = self.start + timedelta(days=idx * self.days // total)
            yield (
                f"settlements_{day:%Y%m%d}_{self.identity[:10]}-{idx:03}.csv",
                buffer.getvalue().encode(),
            )

    def oracle(self):
        totals = {"PEN": Decimal(0), "USD": Decimal(0)}
        count = 0
        for _, payment in self.events():
            if payment and payment["status"] == "CAPTURED":
                count += 1
                gross = Decimal(payment["amount"])
                totals[payment["currency"]] += gross - (gross * Decimal("0.02")).quantize(
                    Decimal("0.01")
                )
        return dict(captures=count, net={k: str(v) for k, v in totals.items()})
