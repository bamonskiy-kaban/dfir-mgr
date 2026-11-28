"""Run Dissect functions and import each completed result from the parent process."""

import csv
import json
import logging
import multiprocessing
import os
import time
import traceback
from concurrent.futures import Future, ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import asdict, dataclass, fields
from pathlib import Path

from .catalog import import_result
from .config import EXCLUDE_KEYS, Parser
from .utils import staged_file


@dataclass
class Outcome:
    parser: str
    output: str
    status: str = "ok"
    seconds: float = 0
    load_status: str = "skipped"
    load_seconds: float = 0
    log: str = ""
    detail: str = ""



_worker_stop = None


def _init_dissect_worker(stop):
    global _worker_stop
    _worker_stop = stop


def _check_stop():
    if _worker_stop is not None and _worker_stop.is_set():
        raise InterruptedError("Parsing interrupted")


def _encode_event(event, packer, encode):
    payload = packer.pack_obj(event)
    if not payload.get("ts"):
        payload["ts"] = "1970-01-01T00:00:00.000000"
    return encode(payload) + "\n"


def _write_records(records, output):
    from flow.record import JsonRecordPacker, iter_timestamped_records
    from flow.record.stream import RecordFieldRewriter

    packer = JsonRecordPacker(pack_descriptors=False)
    encode = json.JSONEncoder(default=packer.pack_obj).encode
    rewriter = RecordFieldRewriter(exclude=EXCLUDE_KEYS)
    for index, record in enumerate(records):
        if index % 1024 == 0:
            _check_stop()
        for event in iter_timestamped_records(record):
            rec = rewriter.rewrite(event)
            output.write(_encode_event(rec, packer, encode))


def _run_dissect(name, target_path, output, log):
    from dissect.target import Target

    _check_stop()
    handler = logging.StreamHandler(log)
    handler.setLevel(logging.WARNING)
    handler.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))
    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    try:
        with redirect_stdout(log), redirect_stderr(log):
            target = Target.open(target_path)
            plugin, function = target.get_function(name)
            record_function = getattr(function, "__output__", None) in ("record", "yield")
            if not callable(function) or (function is not plugin and not record_function):
                raise ValueError(f"Dissect function {name!r} must return records")
            _write_records(function(), output)
    finally:
        root_logger.removeHandler(handler)
        handler.close()


def _outcome(parser, evidence):
    return Outcome(parser.name, str(parser.output.relative_to(evidence)))


def _run_parser(parser: Parser, evidence: Path, target_path: Path, log_dir: Path) -> Outcome:
    from dissect.target.exceptions import UnsupportedPluginError

    started = time.monotonic()
    log_path = log_dir / f"{parser.name}.log"
    outcome = _outcome(parser, evidence)
    with log_path.open("w", encoding="utf-8", errors="backslashreplace") as log:
        try:
            with staged_file(parser.output) as staging:
                with staging.open("w", encoding="utf-8", newline="\n") as stream:
                    _run_dissect(parser.name, target_path, stream, log)
                _check_stop()
                if staging.stat().st_size == 0:
                    outcome.status = "empty"
                    outcome.detail = "Parser produced no records"
                else:
                    staging.replace(parser.output)
        except UnsupportedPluginError as exc:
            outcome.status = "unsupported"
            outcome.detail = str(exc.__cause__ or exc)
            print(outcome.detail, file=log)
        except Exception as exc:
            outcome.status = "error"
            outcome.detail = str(exc)
            traceback.print_exc(file=log)

    if log_path.stat().st_size:
        outcome.log = str(log_path.relative_to(evidence))
        if outcome.status == "ok":
            outcome.status = "diagnostics"
            outcome.detail = "Dissect logged diagnostic messages"
    else:
        log_path.unlink()
    outcome.seconds = round(time.monotonic() - started, 3)
    return outcome


def _finish_parser(future, parser, evidence, log_dir):
    try:
        outcome = future.result()
    except Exception as exc:
        outcome = _outcome(parser, evidence)
        outcome.status = "error"
        outcome.detail = str(exc)
    if outcome.status in {"ok", "diagnostics", "empty"}:
        started = time.monotonic()
        try:
            outcome.load_status = import_result(evidence, parser, empty=outcome.status == "empty")
        except Exception as exc:
            outcome.status = "error"
            outcome.load_status = "error"
            outcome.detail = f"DuckDB import failed: {exc}"
            path = log_dir / f"{parser.name}.log"
            with path.open("a", encoding="utf-8", errors="backslashreplace") as log:
                traceback.print_exc(file=log)
            outcome.log = str(path.relative_to(evidence))
        outcome.load_seconds = round(time.monotonic() - started, 3)
    detail = f" ({outcome.detail})" if outcome.status in {"error", "unsupported"} else ""
    print(f"[{outcome.status}] {parser.name}: DuckDB {outcome.load_status}{detail}", flush=True)
    return outcome


def run_parsers(evidence: Path, parsers: list[Parser], target_path: Path, *, single: bool = False) -> int:
    try:
        jobs = int(os.environ.get("DFIR_PROCESSES", "8"))
        if jobs < 1:
            raise ValueError
    except ValueError as exc:
        raise ValueError("DFIR_PROCESSES must be a positive integer") from exc

    log_dir = evidence / "99_logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    outcomes = {}
    if parsers:
        context = multiprocessing.get_context("spawn")
        stop = context.Event()
        with ProcessPoolExecutor(
            max_workers=min(jobs, len(parsers)), mp_context=context,
            initializer=_init_dissect_worker, initargs=(stop,), max_tasks_per_child=1,
        ) as pool:
            futures = {}
            try:
                for parser in parsers:
                    try:
                        future = pool.submit(_run_parser, parser, evidence, target_path, log_dir)
                    except BrokenProcessPool as exc:
                        future = Future()
                        future.set_exception(exc)
                    futures[future] = parser
                for future in as_completed(futures):
                    parser = futures[future]
                    outcomes[parser.name] = _finish_parser(future, parser, evidence, log_dir)
            except BaseException:
                stop.set()
                for future in futures:
                    future.cancel()
                raise

    summary = log_dir / ("00_run_log.csv" if single else "00_parsing_log.csv")
    with staged_file(summary) as staging:
        with staging.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=[field.name for field in fields(Outcome)])
            writer.writeheader()
            writer.writerows(asdict(outcomes[parser.name]) for parser in parsers)
        staging.replace(summary)
    print(summary)
    failed = {"error", "unsupported"} if single else {"error"}
    return int(any(outcome.status in failed for outcome in outcomes.values()))
