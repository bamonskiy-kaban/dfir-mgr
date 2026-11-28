"""Materialize Dissect JSONL outputs as DuckDB tables."""

import sys
from pathlib import Path

from .config import Parser
from .utils import identifier, literal


def _dissect_table(connection, parser, table):
    path = parser.output.resolve().as_posix()
    schema = connection.execute(
        f"""DESCRIBE SELECT * FROM read_ndjson(
            {literal(path)}, records = true, maximum_depth = 2,
            map_inference_threshold = -1, field_appearance_threshold = 0, sample_size = -1
        )"""
    ).fetchall()
    column_types = ", ".join(f"{identifier(row[0])}: 'VARCHAR'" for row in schema)

    connection.execute(f"""
        CREATE OR REPLACE TABLE {table} AS
        SELECT CASE WHEN regexp_matches(substr(ts, 11), '[Zz+-]')
                THEN timezone('UTC', TRY_CAST(ts AS TIMESTAMPTZ))
                ELSE TRY_CAST(ts AS DATETIME)
            END AS "ts", * EXCLUDE(ts)
        FROM read_ndjson({literal(path)}, columns = {{{column_types}}})
    """)


def _dissect_compact_table(connection, parser, table):
    path = parser.output.resolve().as_posix()
    columns = ["ts_description", *parser.pinned_columns]

    excluded = ", ".join(
        literal(name) for name in ["ts", *columns]
    )

    select_columns = [
        """
        CASE
            WHEN regexp_matches(substr(raw_ts, 11), '[Zz+-]')
            THEN timezone('UTC', TRY_CAST(raw_ts AS TIMESTAMPTZ))
            ELSE TRY_CAST(raw_ts AS TIMESTAMP)
        END AS ts
        """
    ]

    select_columns.extend(
        f"json_extract_string(doc, {literal(name)}) AS {identifier(name)}"
        for name in columns
    )

    select_columns.append(
        f"""
        to_json(
            map_from_entries(
                list_filter(
                    map_entries(CAST(doc AS MAP(VARCHAR, JSON))),
                    lambda x: x.key NOT IN ({excluded})
                )
            )
        ) AS extra
        """
    )

    projection = ",\n".join(select_columns)

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {table} AS
        WITH source AS (
            SELECT
                json AS doc,
                json_extract_string(json, 'ts') AS raw_ts
            FROM read_ndjson_objects({literal(path)})
        )
        SELECT
            {projection}
        FROM source
        """
    )


def import_result(evidence: Path, parser: Parser, *, empty: bool) -> str:
    """The coordinator is the only process that opens the catalog for writing."""
    import duckdb

    database = evidence / "work" / "data.duckdb"
    table = identifier(parser.table_name)
    if empty:
        if database.is_file():
            with duckdb.connect(str(database)) as connection:
                connection.execute(f"DROP TABLE IF EXISTS {table}")
        parser.output.unlink(missing_ok=True)
        return "empty"

    database.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database)) as connection:
        if parser.pinned_columns:
            _dissect_compact_table(connection, parser, table)
        else:
            _dissect_table(connection, parser, table)
    return "loaded"
