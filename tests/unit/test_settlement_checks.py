from scripts.settlement_checks import covered


def test_only_protected_settlements_reach_gold():
    audit = dict(
        receipts=dict(
            expected=10,
            captures=9218,
            seed_files=12,
            files=12,
            matched=12,
            encrypted=10,
            original_routes=["adjustments", "fees"],
        ),
        quality=dict(approved=10, projected=9218),
        fields=dict(total=9218, protected=9218),
        protected_routes=["settlements"],
        extra_dependencies=[],
    )
    assert covered(audit)
    assert not covered(dict(error="CalledProcessError"))
    assert not covered(audit | dict(extra_dependencies=["pgpy"]))
    assert not covered(audit | dict(protected_routes=["settlements", "fees"]))
    for section, field in [
        ("receipts", "encrypted"),
        ("receipts", "matched"),
        ("quality", "approved"),
        ("fields", "protected"),
        ("quality", "projected"),
    ]:
        assert not covered(audit | {section: audit[section] | {field: 0}})
