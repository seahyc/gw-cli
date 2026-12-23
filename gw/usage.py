"""Usage errors that say what to type instead."""

import argparse
import difflib
import sys

# `gw api <service> <resource> <method>` calls that a shorter command already covers.
NATIVE = {
    ("gmail", "users.messages", "get"): "gw gmail read MESSAGE_ID",
    ("gmail", "users.messages", "list"): "gw gmail search QUERY",
    ("gmail", "users.threads", "get"): "gw gmail read-thread THREAD_ID",
    ("calendar", "events", "list"): "gw calendar events --calendar-id ID --time-min T --time-max T [--json --series --show-deleted]",
    ("calendar", "events", "get"): "gw calendar events --calendar-id ID --event-id EVENT --json",
    ("drive", "comments", "list"): "gw comments list FILE_ID",
    ("sheets", "spreadsheets.values", "get"): "gw sheets read",
    ("sheets", "spreadsheets.values", "batchGet"): "gw sheets batch-read",
}


class Parser(argparse.ArgumentParser):
    """argparse with a suggestion under the error."""

    def error(self, message):
        hint = suggest(self, message)
        self.print_usage(sys.stderr)
        self.exit(2, f"{self.prog}: error: {message}\n" + (f"try: {hint}\n" if hint else ""))


def _choices(parser):
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action.choices
    return {}


def _flags(parser):
    return [o for a in parser._actions for o in a.option_strings if o.startswith("--") and o != "--help"]


def suggest(parser, message):
    if message.startswith("unrecognized arguments: "):
        words = message.split(": ", 1)[1].split()
        flag = next((w.split("=")[0] for w in words if w.startswith("--")), None)
        if flag:
            close = difflib.get_close_matches(flag, _flags(parser), 1, 0.5)
            return f"{parser.prog} {close[0]} ..." if close else f"{parser.prog} --help"
        ids = [f for f in _flags(parser) if f.endswith("-id")]
        return f"{parser.prog} {ids[0]} {words[0]}" if ids else f"{parser.prog} --help"
    if "invalid choice: '" in message:
        wrong = message.split("invalid choice: '", 1)[1].split("'", 1)[0]
        close = difflib.get_close_matches(wrong, list(_choices(parser)), 1, 0.5)
        return f"{parser.prog} {close[0]} --help" if close else f"{parser.prog} --help"
    return f"{parser.prog} --help"


def parse(parser, argv):
    """parse_args, reporting leftover arguments against the subcommand they were given to."""
    args, extra = parser.parse_known_args(argv)
    if extra:
        sub = parser
        for word in argv:
            sub = _choices(sub).get(word, sub)
        sub.error("unrecognized arguments: " + " ".join(extra))
    return args
