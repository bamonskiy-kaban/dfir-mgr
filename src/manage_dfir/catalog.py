from pathlib import Path

from .config import Parser
from .utils import literal, table_name, view_name, get_database


def _pinned_columns_view(connection, parser, table):
    projection = ", ".join(f"extra.{col}" for col in parser.pinned_columns)
    connection.execute(
        f"""
        CREATE OR REPLACE VIEW {view_name(table)} AS 
        SELECT 
            ts,
            ts_description,
            {projection},
            extra
        FROM {table_name(table)}
        """
    )


def _dissect_compact_table(connection, parser, table):
    path = parser.output.resolve().as_posix()
    exclude_columns = [
        'ts',
        'ts_description'
    ]
    to_exclude = ", ".join(literal(name) for name in exclude_columns)

    connection.execute(
        f"""
        CREATE OR REPLACE TABLE {table_name(table)} AS
        WITH source AS (
            SELECT
                json AS doc,
                json_extract_string(json, 'ts') AS raw_ts,
                json_extract_string(json, 'ts_description') AS ts_description
            FROM read_ndjson_objects({literal(path)})
        )
        SELECT
            CASE
                WHEN regexp_matches(substr(raw_ts, 11), '[Zz+-]')
                THEN timezone('UTC', TRY_CAST(raw_ts AS TIMESTAMPTZ))
                ELSE TRY_CAST(raw_ts AS TIMESTAMP)
            END AS ts,
            ts_description,
            to_json(
                map_from_entries(
                    list_filter(
                        map_entries(CAST(doc AS MAP(VARCHAR, JSON))),
                        lambda x: x.key NOT IN ({to_exclude})
                    )
                )
            ) AS extra
        FROM source
        """
    )


def load_timeline(evidence: Path):
    import duckdb

    database = get_database(evidence)
    if not database.is_file():
        raise ValueError(f"Database file [{database.as_posix()}] is not presented")

    with duckdb.connect(str(database)) as connection:
        tables = [row[0] for row in connection.execute('SHOW TABLES').fetchall()]
        gf_tables = [table for table in tables if table.startswith('gf_')]
        if not gf_tables:
            raise ValueError(f"No valid timeline tables in DB [{database.as_posix()}]")

        select_statements = [f'SELECT ts, ts_description, {literal(t.replace('gf_', '').replace('_', '.'))} AS type, extra FROM "{t}"' for t in gf_tables]
        union_query = " UNION ALL BY NAME ".join(select_statements)
        connection.execute(f"CREATE OR REPLACE VIEW view_timeline AS {union_query} ORDER BY ts")


def import_result(evidence: Path, parser: Parser, *, empty: bool) -> str:
    import duckdb

    database = get_database(evidence)
    if empty:
        if database.is_file():
            with duckdb.connect(str(database)) as connection:
                connection.execute(f"DROP TABLE IF EXISTS {table_name(parser.table_name)}")
        parser.output.unlink(missing_ok=True)
        return "empty"

    database.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(database)) as connection:
        _dissect_compact_table(connection, parser, parser.table_name)
        if parser.pinned_columns:
            _pinned_columns_view(connection, parser, parser.table_name)
    return "loaded"
