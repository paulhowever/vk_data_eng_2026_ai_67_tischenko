import json

from jsonschema import Draft202012Validator, FormatChecker

from . import config

_VALIDATORS = {
    name: Draft202012Validator(config.schema(name), format_checker=FormatChecker())
    for name in ("vacancy", "answer")
}


def encode(kind, message):
    _VALIDATORS[kind].validate(message)
    return json.dumps(message, ensure_ascii=False).encode("utf-8")


def decode(kind, payload):
    message = json.loads(payload.decode("utf-8"))
    _VALIDATORS[kind].validate(message)
    return message
