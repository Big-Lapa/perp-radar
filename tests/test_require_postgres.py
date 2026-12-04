import pytest

from tests.test_db import postgres_unavailable

ERROR = ConnectionRefusedError("connection refused")


@pytest.mark.parametrize("value", [None, "", "0"])
def test_database_tests_are_skipped_without_postgres(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    if value is None:
        monkeypatch.delenv("REQUIRE_POSTGRES", raising=False)
    else:
        monkeypatch.setenv("REQUIRE_POSTGRES", value)

    with pytest.raises(pytest.skip.Exception, match="connection refused"):
        postgres_unavailable(ERROR)


def test_missing_postgres_fails_the_run_when_it_is_required(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("REQUIRE_POSTGRES", "1")

    with pytest.raises(pytest.fail.Exception, match=r"REQUIRE_POSTGRES.*connection refused"):
        postgres_unavailable(ERROR)
