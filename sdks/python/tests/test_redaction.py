"""No generated model shows a payload, an id or a cursor in ``repr``, ``str`` or a validation error."""

import json
import re
from datetime import datetime
from enum import Enum
from types import NoneType, UnionType
from typing import Any, Literal, Union, get_args, get_origin

import pytest
from pydantic import BaseModel, RootModel, ValidationError

from truso import _models

SECRET = "SENTINEL-SECRET"
SECRET_NUMBER = 777000777
SECRET_TIME = "1977-07-07T07:07:07Z"
LEAKS = (SECRET, str(SECRET_NUMBER), "1977")

# The only fields a model may show, and the harmless values they get here.
SHOWN = {"seq": 1, "partition": 2, "offset": 3, "kind": "output", "more": True, "status": None}

MODELS = sorted(
    (
        value
        for value in vars(_models).values()
        if isinstance(value, type)
        and issubclass(value, BaseModel)
        and value.__module__ == _models.__name__
        # Pydantic also leaves each parametrized generic, "RootModel[...]", in the module.
        and "[" not in value.__name__
    ),
    key=lambda model: model.__name__,
)


def sample(annotation: Any) -> Any:
    """A valid input for ``annotation``, made of sentinels wherever the type has room for one."""
    origin, args = get_origin(annotation), get_args(annotation)
    if origin in (Union, UnionType):
        return sample(next(arg for arg in args if arg is not NoneType))
    if origin is Literal:
        return args[0]
    if origin is list:
        return [sample(args[0])]
    if annotation is Any:
        return {SECRET: SECRET}
    if isinstance(annotation, type):
        if issubclass(annotation, RootModel):
            return sample(annotation.model_fields["root"].annotation)
        if issubclass(annotation, BaseModel):
            return inputs(annotation)
        if issubclass(annotation, Enum):
            return next(iter(annotation)).value
        if issubclass(annotation, bool):
            return True
        if issubclass(annotation, int):
            return SECRET_NUMBER
        if issubclass(annotation, str):
            return SECRET
        if issubclass(annotation, datetime) or annotation.__name__ == "AwareDatetime":
            return SECRET_TIME
    raise AssertionError(f"no sample for {annotation!r}")


def inputs(model: type[BaseModel]) -> dict[str, Any]:
    """Every field of ``model``, filled."""
    values = {name: sample(field.annotation) for name, field in model.model_fields.items()}
    for name, harmless in SHOWN.items():
        if name in values and harmless is not None:
            values[name] = harmless
    return values


def instances(model: type[BaseModel]) -> list[BaseModel]:
    """One instance of ``model``; for a root model, one for each member of its union."""
    if not issubclass(model, RootModel):
        return [model.model_validate(inputs(model))]
    members = get_args(model.model_fields["root"].annotation)
    return [model.model_validate(inputs(member)) for member in members]


def bad_inputs(model: type[BaseModel]) -> list[Any]:
    """Inputs that ``model`` refuses, each carrying sentinels."""
    bad: list[Any] = [SECRET]
    if issubclass(model, RootModel):
        bad.append({"status": SECRET, "payload": SECRET})
    elif model.model_fields:
        good = inputs(model)
        # Every field of the wrong type, then each required field missing in turn.
        bad.append({name: [{SECRET: SECRET}] for name in good} | {"extra": SECRET})
        bad.extend(
            {key: value for key, value in good.items() if key != name} | {"extra": SECRET}
            for name, field in model.model_fields.items()
            if field.is_required()
        )
    return bad


def assert_no_leak(text: str) -> None:
    assert not [leak for leak in LEAKS if leak in text], text


def test_every_model_is_walked() -> None:
    names = {model.__name__ for model in MODELS}

    assert {"Output", "Record", "DeadLetter", "Accepted", "CommandDecided", "Gap"} <= names


@pytest.mark.parametrize("model", MODELS, ids=lambda model: model.__name__)
def test_a_model_shows_only_its_harmless_fields(model: type[BaseModel]) -> None:
    shown = rf"(?:{'|'.join(SHOWN)})=[^,()]+"
    pattern = rf"{model.__name__}\((?:{shown}(?:, {shown})*)?\)"

    for instance in instances(model):
        for text in (repr(instance), str(instance), f"{instance}", repr([instance])):
            assert_no_leak(text)
        assert re.fullmatch(pattern, repr(instance)), repr(instance)
        assert str(instance) == repr(instance)
        # What pretty printers (rich, devtools) read.
        assert {name for name, _ in instance.__repr_args__()} <= set(SHOWN)


@pytest.mark.parametrize("model", MODELS, ids=lambda model: model.__name__)
def test_a_validation_error_does_not_quote_the_input(model: type[BaseModel]) -> None:
    refused = 0
    for value in bad_inputs(model):
        for validate, data in (
            (model.model_validate, value),
            (model.model_validate_json, json.dumps(value)),
            (model.model_validate_json, json.dumps(value)[:-1]),
        ):
            try:
                validate(data)
            except ValidationError as error:
                refused += 1
                assert_no_leak(str(error))
                assert_no_leak(repr(error))

    assert refused


def test_redaction_leaves_the_attributes_readable() -> None:
    page = _models.OutputPage.model_validate(inputs(_models.OutputPage))

    assert page.next == SECRET
    assert page.items[0].agent_id == SECRET
    assert page.items[0].payload == {SECRET: SECRET}
    assert page.model_dump()["items"][0]["agent_id"] == SECRET
    assert repr(page) == "OutputPage(more=True)"
    assert repr(page.items[0]) == "Output(seq=1, partition=2, offset=3)"
