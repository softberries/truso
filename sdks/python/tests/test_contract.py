"""The SDK against the gateway's OpenAPI document, ``sdks/openapi.json``."""

import importlib
import json
import subprocess
from collections.abc import Iterator
from enum import Enum
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

import truso

PACKAGE = Path(__file__).resolve().parents[1]
DOCUMENT: dict[str, Any] = json.loads((PACKAGE.parent / "openapi.json").read_text("utf-8"))


def operations() -> Iterator[dict[str, Any]]:
    """Every operation of the document."""
    for path_item in DOCUMENT["paths"].values():
        for operation in path_item.values():
            if isinstance(operation, dict) and "operationId" in operation:
                yield operation


def test_generated_models_are_current(tmp_path: Path) -> None:
    fresh = tmp_path / "_models.py"
    subprocess.run([PACKAGE / "scripts" / "generate.sh", fresh], check=True)

    committed = PACKAGE / "src" / "truso" / "_models.py"
    if fresh.read_bytes() != committed.read_bytes():
        pytest.fail("src/truso/_models.py is out of date: run scripts/generate.sh", pytrace=False)


def test_every_component_schema_has_a_model() -> None:
    models = importlib.import_module("truso._models")
    missing = [
        name
        for name in DOCUMENT["components"]["schemas"]
        if not (
            isinstance(model := getattr(models, name, None), type)
            and issubclass(model, (BaseModel, Enum))
        )
    ]

    assert not missing


def test_models_accept_the_documents_examples() -> None:
    error = importlib.import_module("truso._models").Error
    examples = [
        example["value"]
        for operation in operations()
        for status, response in operation["responses"].items()
        if int(status) >= 400
        for media in response.get("content", {}).values()
        for example in media.get("examples", {}).values()
    ]

    assert examples
    for value in examples:
        parsed = error.model_validate(value)
        assert parsed.error.code.value == value["error"]["code"]
        assert parsed.error.message == value["error"]["message"]


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="the client methods arrive in later M4d-2a tasks (up to Task 6)",
)
def test_every_operation_is_covered() -> None:
    covered: dict[str, str] = importlib.import_module("truso._operations").COVERED

    assert set(covered) == {operation["operationId"] for operation in operations()}
    for operation_id, dotted in covered.items():
        class_name, _, method = dotted.partition(".")
        owner = getattr(truso, class_name, None)
        assert class_name in ("Client", "Agent", "AgentType"), operation_id
        assert callable(getattr(owner, method, None)), f"{operation_id}: {dotted} is not a method"


def test_every_operation_but_the_type_stream_is_covered() -> None:
    covered: dict[str, str] = importlib.import_module("truso._operations").COVERED
    resolved = [
        dotted
        for dotted in covered.values()
        if callable(
            getattr(getattr(truso, dotted.partition(".")[0], None), dotted.partition(".")[2], None)
        )
    ]

    assert sorted(resolved) == sorted(set(covered.values()) - {"AgentType.stream"})
    assert len(resolved) == 8
