import csv
import io
import json
import os
import subprocess
import sys
import unittest
from concurrent.futures import Future
from contextlib import chdir, redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import duckdb

from manage_dfir import parsing
from manage_dfir.catalog import import_result
from manage_dfir.cli import main
from manage_dfir.config import get_parsers, make_parser


class WorkflowTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.evidence = self.root / "evidence"
        self.env = self.evidence / ".venv"
        self.env.mkdir(parents=True)
        self.target = self.root / "capture one"
        for subdir in ("etc", "sys", "var/log"):
            (self.target / subdir).mkdir(parents=True)
        (self.target / "etc/hostname").write_text("lake-test", encoding="ascii")
        self.messages = self.target / "var/log/messages"
        self.messages.write_text("2024-04-02T10:00:01.000000+00:00 host svc[7]: from-target\n")
        self.description = self.evidence / "description.jsonl"
        self.lake = self.evidence / "lake"
        self.database = self.evidence / "work/data.duckdb"

    def cli(self, *args):
        with patch.object(sys, "prefix", str(self.env)), chdir(self.root):
            return main(list(args))

    def init(self):
        self.assertEqual(self.cli("init", "-t", self.target.name), 0)

    def query(self, sql):
        with duckdb.connect(str(self.database), read_only=True) as con:
            return con.execute(sql).fetchall()

    def test_explicit_init_is_required_even_when_a_conventional_directory_exists(self):
        (self.evidence / "01_target").mkdir()
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                self.cli("init")
            self.assertEqual(error.exception.code, 2)
            self.assertEqual(self.cli("run", "walkfs"), 1)
            self.assertEqual(self.cli("triage"), 1)
            self.description.write_text('{"base":{"os":"linux"}}\n')
            self.assertEqual(self.cli("triage"), 1)
        self.init()
        saved = self.description.read_bytes()
        self.assertEqual(json.loads(saved)["target"], str(self.target))
        with redirect_stderr(io.StringIO()):
            self.assertEqual(self.cli("init", "-t", "missing.raw"), 1)
        self.assertEqual(self.description.read_bytes(), saved)
        for args in (("sigma",), ("parse_triage",), ("parse",), ("run", "walkfs", "--category", "x"),
                     ("triage", "-t", str(self.target))):
            with self.subTest(args=args), redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
                self.cli(*args)

    def test_triage_and_run_use_the_same_lake_and_loader(self):
        (self.evidence / "parsers.py").write_text(
            "PARSERS = {'linux': [{'name': 'messages', 'pinned_columns': ['service']}, 'walkfs']}"
        )
        self.init()
        with patch.dict(os.environ, {"DFIR_PROCESSES": "2"}):
            self.assertEqual(self.cli("triage"), 0)
        self.assertEqual({p.name for p in self.lake.iterdir()}, {"walkfs.jsonl", "messages.jsonl"})
        self.assertEqual(self.query("SELECT service, extra->>'message', typeof(ts) FROM messages"),
                         [("svc", "from-target", "TIMESTAMP")])
        self.assertGreater(self.query("SELECT count(*) FROM walkfs")[0][0], 0)
        self.assertEqual(self.cli("run", "messages"), 0)
        self.assertEqual(self.query("SELECT count(*), min(typeof(extra)) FROM messages"), [(1, "JSON")])
        ssh = self.target / "etc/ssh"
        ssh.mkdir()
        (ssh / "sshd_config").write_text("Port 2222\n")
        self.assertEqual(self.cli("run", "opensshd.config"), 0)
        self.assertTrue((self.lake / "opensshd.config.jsonl").is_file())
        self.assertGreater(self.query("SELECT count(*) FROM opensshd_config")[0][0], 0)
        with (self.evidence / "99_logs/00_parsing_log.csv").open(newline="") as f:
            self.assertEqual([r["load_status"] for r in csv.DictReader(f)], ["loaded", "loaded"])

    def test_empty_success_leaves_no_result_and_clears_a_stale_result(self):
        self.init()
        previous = self.messages.read_text()
        self.messages.write_text("")
        self.assertEqual(self.cli("run", "messages"), 0)
        self.assertFalse((self.lake / "messages.jsonl").exists())
        self.assertFalse(self.database.exists())
        self.messages.write_text(previous)
        self.assertEqual(self.cli("run", "messages"), 0)
        self.messages.write_text("")
        self.assertEqual(self.cli("run", "messages"), 0)
        self.assertFalse((self.lake / "messages.jsonl").exists())
        self.assertEqual(self.query("SHOW TABLES"), [])

    def test_each_success_is_committed_before_consuming_the_next_result(self):
        parsers = [make_parser(self.evidence, name) for name in ("one", "two", "three")]
        self.lake.mkdir()
        parsers[1].output.write_text('{"ts":"2024-01-01","value":"previous"}\n')
        import_result(self.evidence, parsers[1], empty=False)
        parsers[1].output.write_text('{"ts":"2024-01-01","value":"stale-file"}\n')

        def submit(func, parser, evidence, target, logs):
            future = Future()
            outcome = parsing._outcome(parser, evidence)
            if parser.name == "two":
                outcome.status = "error"
            else:
                parser.output.write_text('{"ts":"2024-04-02","value":"fresh"}\n')
            future.set_result(outcome)
            return future

        def completions(futures):
            first, failed, last = futures
            yield first
            self.assertEqual(self.query('SELECT value FROM "one"'), [("fresh",)])
            yield failed
            self.assertEqual(self.query('SELECT value FROM "two"'), [("previous",)])
            yield last

        with patch.object(parsing, "ProcessPoolExecutor") as pool, patch.object(parsing, "as_completed", completions):
            pool.return_value.__enter__.return_value.submit.side_effect = submit
            self.assertEqual(parsing.run_parsers(self.evidence, parsers, self.target), 1)
        self.assertEqual(self.query('SELECT value FROM "three"'), [("fresh",)])

    def test_partial_parse_and_import_failure_preserve_the_last_committed_table(self):
        parser = make_parser(self.evidence, "messages")
        self.lake.mkdir()
        previous = '{"ts":"2024-01-01","message":"previous"}\n'
        parser.output.write_text(previous)
        import_result(self.evidence, parser, empty=False)
        logs = self.evidence / "99_logs"
        logs.mkdir()

        def partial(name, path, stream, log):
            stream.write("partial")
            raise ValueError("failed after writing")

        with patch.object(parsing, "_run_dissect", partial):
            result = parsing._run_parser(parser, self.evidence, self.target, logs)
        self.assertEqual(result.status, "error")
        self.assertEqual(parser.output.read_text(), previous)
        parser.output.write_text("malformed-json\n")
        future = Future()
        future.set_result(parsing._outcome(parser, self.evidence))
        result = parsing._finish_parser(future, parser, self.evidence, logs)
        self.assertEqual((result.status, result.load_status), ("error", "error"))
        self.assertEqual(self.query("SELECT message FROM messages"), [("previous",)])

    def test_legacy_configuration_uses_only_dissect_functions_and_rejects_collisions(self):
        path = self.evidence / "parsers.py"
        path.write_text("PARSERS = {'linux': {'dissectable': [{'category': 'old', 'functions': "
                        "[{'name': 'browser.history'}]}], 'non_dissectable': [{'name':'previous-tool'}]}}")
        self.assertEqual(get_parsers(self.evidence, "linux", None), [make_parser(self.evidence, "browser.history")])
        path.write_text("PARSERS = {'linux': ['a.b', 'a_b']}")
        with self.assertRaisesRegex(ValueError, "DuckDB table"):
            get_parsers(self.evidence, "linux", None)
        with self.assertRaises(ValueError):
            make_parser(self.evidence, "../escape")

    def test_second_cli_process_is_excluded_until_the_first_exits(self):
        self.init()
        wait_config = self.evidence / "wait.py"
        wait_config.write_text("import sys\nprint('locked', flush=True)\nsys.stdin.readline()\nPARSERS={'linux': []}\n")
        code = ("import sys; from manage_dfir.cli import main; sys.prefix=sys.argv[1]; "
                "raise SystemExit(main(sys.argv[2:]))")
        cmd = [sys.executable, "-c", code, str(self.env), "triage", "--config", str(wait_config)]
        with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as proc:
            try:
                self.assertEqual(proc.stdout.readline().strip(), "locked")
                for args in (("init", "-t", str(self.target)), ("triage",), ("run", "walkfs"), ("load",)):
                    with self.subTest(args=args), redirect_stderr(io.StringIO()):
                        self.assertEqual(self.cli(*args), 75)
            finally:
                proc.communicate("\n", timeout=20)
            self.assertEqual(proc.returncode, 0)
        self.assertEqual(self.cli("init", "-t", self.target.name), 0)


if __name__ == "__main__":
    unittest.main()
