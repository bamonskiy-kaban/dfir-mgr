import tempfile
from contextlib import contextmanager
from pathlib import Path


@contextmanager
def staged_file(output: Path):
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".dfir-", dir=output.parent) as directory:
        yield Path(directory) / output.name


def identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
