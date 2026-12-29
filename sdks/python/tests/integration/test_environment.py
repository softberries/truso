"""How the tests find the environment binary and a port for it. No environment is started."""

from pathlib import Path

import conftest
import pytest


def test_a_wrong_path_in_the_variable_fails(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("TRUSO_SDK_ENV", str(tmp_path / "missing"))

    with pytest.raises(pytest.fail.Exception, match="TRUSO_SDK_ENV"):
        next(conftest.running_env())


def test_a_binary_that_was_not_built_skips(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("TRUSO_SDK_ENV", raising=False)
    monkeypatch.setattr(conftest, "DEFAULT_BINARY", tmp_path / "missing")

    with pytest.raises(pytest.skip.Exception, match="cargo build"):
        next(conftest.running_env())


def test_a_port_is_outside_the_ephemeral_range_and_not_given_twice() -> None:
    ports = [conftest.free_port() for _ in range(50)]

    assert all(10_000 <= port < 30_000 for port in ports)
    assert len(set(ports)) == len(ports)
