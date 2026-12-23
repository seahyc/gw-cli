import contextlib
import io
import unittest

from gw import usage
from gw.cli.api import split_path


def build():
    parser = usage.Parser(prog="gw")
    sub = parser.add_subparsers(dest="service")
    events = sub.add_parser("events")
    events.add_argument("--max-results")
    perms = sub.add_parser("perms")
    perms.add_argument("--file-id")
    return parser


def stderr_of(argv):
    out = io.StringIO()
    with contextlib.redirect_stderr(out), contextlib.suppress(SystemExit):
        usage.parse(build(), argv)
    return out.getvalue()


class UsageHints(unittest.TestCase):
    def test_wrong_flag_bare_id_and_wrong_command(self):
        self.assertIn("try: gw events --max-results", stderr_of(["events", "--max-result-count", "2"]))
        self.assertIn("try: gw perms --file-id abc123", stderr_of(["perms", "abc123"]))
        self.assertIn("try: gw events --help", stderr_of(["event"]))

    def test_api_path_words(self):
        self.assertEqual(split_path(["spreadsheets", "values", "batch-get"]), ("spreadsheets.values", "batchGet"))
        self.assertEqual(split_path(["files", "list"]), ("files", "list"))


if __name__ == "__main__":
    unittest.main()
