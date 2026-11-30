import tempfile
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def staged_file(output: Path):
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".dfir-", dir=output.parent) as directory:
        yield Path(directory) / output.name


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def table_name(table: str) -> str:
    return f"gf_{table}"


def view_name(table: str) -> str:
    return f"view_{table}"


def get_database(evidence: Path):
    return evidence / "work" / "artifacts.duckdb"