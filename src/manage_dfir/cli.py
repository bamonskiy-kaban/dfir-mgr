"""Console entry points and dispatch."""

import argparse
import errno
import sys
from contextlib import chdir, contextmanager
from pathlib import Path


class EnvironmentBusy(Exception):
    pass


@contextmanager
def environment_lock(environment: Path):
    path = environment / ".manage-dfir.lock"
    with path.open("a+b") as lock:
        if sys.platform == "win32":
            import msvcrt

            lock.seek(0)
            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                if exc.errno not in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    raise
                raise EnvironmentBusy from exc
        else:
            import fcntl

            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise EnvironmentBusy from exc
        yield


def main(argv: list[str] | None = None) -> int:
    from .config import get_parsers, make_parser
    from .description import check_target, init_evidence, read_description
    from .parsing import run_parsers
    from .catalog import load_timeline

    parser = argparse.ArgumentParser(prog="dfir", description="Process a local Evidence directory")
    config_help = "PARSERS configuration file, relative to the Evidence root"
    parser.add_argument("--config", type=Path, help=config_help)
    commands = parser.add_subparsers(dest="command", required=True)
    init = commands.add_parser("init", help="Collect host metadata and remember the target")
    init.add_argument("-t", "--target", required=True, type=Path, help="Evidence directory or disk image")
    commands.add_parser("triage", help="Run the Dissect functions configured for the target OS")
    run = commands.add_parser("run", help="Run one Dissect function and import its records")
    run.add_argument("function", help="Dissect function name, e.g. walkfs or browser.history")
    commands.add_parser("timeline", help="Creates common timeline VIEW in database as union of all valid gf_* tables")
    args = parser.parse_args(argv)

    try:
        if sys.prefix == sys.base_prefix:
            raise ValueError("Run dfir from a virtual environment created inside the Evidence directory")
        environment = Path(sys.prefix)
        evidence = environment.parent.resolve()
        target = args.target.expanduser().resolve() if args.command == "init" else None
        with environment_lock(environment), chdir(evidence):
            if args.command == "init":
                init_evidence(evidence, check_target(target))
                return 0

            if args.command == "timeline":
                load_timeline(evidence)
                return 0

            target, os_name = read_description(evidence)
            single = args.command == "run"
            parsers = get_parsers(evidence, os_name, require_profile=not single)
            check_target(target)
            if single:
                parser = make_parser(evidence, args.function)
                for configured in parsers:
                    if configured.name == parser.name:
                        parser = configured
                        break
                    if configured.table_name.casefold() == parser.table_name.casefold():
                        raise ValueError(f"{parser.name!r} would overwrite the table for {configured.name!r}")
                parsers = [parser]
            return run_parsers(evidence, parsers, target, single=single)
    except EnvironmentBusy:
        print("dfir: another dfir command is running in this virtual environment", file=sys.stderr)
        return 75
    except KeyboardInterrupt:
        print("dfir: interrupted", file=sys.stderr)
        return 130
    except Exception as exc:
        print(f"dfir: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
