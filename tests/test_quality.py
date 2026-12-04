from olist.quality import failed_errors


def test_failed_errors_only_returns_failed_error_severity():
    results = [
        {"name": "a", "severity": "error", "passed": True},
        {"name": "b", "severity": "error", "passed": False},
        {"name": "c", "severity": "warn", "passed": False},
    ]
    assert [r["name"] for r in failed_errors(results)] == ["b"]