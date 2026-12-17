"""Un DAG completado por el lote no acredita la cobertura de las ventanas CDC."""

from unittest.mock import Mock

import pytest

from scripts import initial_windows

SEED = dict(payments=8, authorizations=10, customers=3, merchants=2, disputes=1)


@pytest.fixture
def rows():
    return [
        dict(
            window=str(i),
            generation="g",
            dataset=name,
            rows=n,
            quarantined=False,
            validated=n,
            closed=True,
            delivered=True,
            emitted=True,
            confirmation_run="run",
            comparison="MATCH",
        )
        for i, (name, n) in enumerate(
            [
                ("payments.events.v1", 8),
                ("cdc.pg.source.payments.authorizations", 10),
                ("cdc.pg.source.payments.customers", 3),
                ("cdc.pg.source.payments.merchants", 2),
                ("cdc.mongo.source_disputes.disputes", 1),
                ("cdc.mongo.source_disputes.investigations", 1),
            ]
        )
    ]


def test_window_requires_all_sources(rows):
    assert not initial_windows.pending(rows, SEED)
    for i, row in enumerate(rows):
        assert initial_windows.pending(rows[:i] + rows[i + 1 :], SEED) == {row["dataset"]}
    assert len(initial_windows.pending([], SEED)) == 6


def test_do_not_ignore_unclosed_fragment(rows):
    rows.append(dict(rows[0], window="fragment", closed=False))
    assert initial_windows.pending(rows, SEED) == {"payments.events.v1"}


@pytest.mark.parametrize(
    "change",
    [
        dict(window="0"),
        dict(quarantined=True),
        dict(generation="other"),
        dict(comparison="PENDING_CUT"),
        dict(validated=7),
        dict(confirmation_run=None),
    ],
)
def test_inconsistent_windows_rejected(rows, change):
    rows[1].update(change)
    with pytest.raises(ValueError):
        initial_windows.pending(rows, SEED)


def test_first_delivery_does_not_release_silver(rows, tmp_path, monkeypatch):
    import json

    d = tmp_path / "artifacts/reports/startup"
    d.mkdir(parents=True)
    (d / "ready.json").write_text(json.dumps({"seed": SEED}))
    monkeypatch.setattr(initial_windows, "ROOT", tmp_path)
    monkeypatch.setattr(initial_windows, "inspect", Mock(side_effect=[rows[:1], rows]))
    monkeypatch.setattr(initial_windows, "time", Mock(monotonic=Mock(return_value=10)))
    api = Mock()
    api.runs.return_value = []
    assert initial_windows.wait(api, ["p31", "c02"], None, 15) == rows
    initial_windows.time.sleep.assert_called_once()
