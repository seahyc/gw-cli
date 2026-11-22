"""Shared helpers for CLI handlers: JSON arguments and the error boundary."""

import functools
import json
from pathlib import Path

from gw.auth import (
    MissingScopeError,
    current_account,
    is_scope_error,
    missing_scope_message,
)
from gw.output import error, success


def load_json(value, what="JSON"):
    """Parse a JSON argument. `@path` reads the JSON from a file."""
    if value is None:
        return None
    text = Path(value[1:]).expanduser().read_text() if value.startswith("@") else value
    try:
        return json.loads(text)
    except json.JSONDecodeError as e:
        raise ValueError(f"Invalid {what}: {e}") from None


def run(scopes=None):
    """Decorate a handler `fn(args) -> result`: print the result, or a JSON error.

    `scopes` lists the OAuth scopes (any one suffices) the command needs. A Google
    "insufficient scopes" refusal is rewritten to name them and `gw auth login`.
    """
    def decorate(fn):
        @functools.wraps(fn)
        def wrapper(args):
            try:
                result = fn(args)
            except MissingScopeError as e:
                error(str(e))
                return
            except Exception as e:  # noqa: BLE001 - CLI boundary
                if scopes and is_scope_error(e):
                    error(missing_scope_message(scopes, current_account()))
                    return
                error(str(e))
                return
            success(result)
        return wrapper
    return decorate


def sub_action(parser):
    """The subparsers action of an existing parser (to extend a command group)."""
    import argparse
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    raise RuntimeError("parser has no subcommands")
