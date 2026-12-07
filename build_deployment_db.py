#!/usr/bin/env python3
"""Build a compact Streamlit deployment SQLite snapshot from the full TCTop40 DB.

The full working database is never modified. By default this script only audits
what it would do. Use --write to create the deployment copy, and --replace to
replace an existing deployment copy.

All objects whose names or owning table names begin with ``listenbrainz_`` are
removed from the copy. All other tables and data are retained.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Iterable

LB_PREFIX = "listenbrainz_"
DEFAULT_SOURCE = Path("db/tctop40.sqlite")
DEFAULT_OUTPUT = Path("db/deployment/tctop40.sqlite")
DEFAULT_MAX_MIB = 95.0  # keep a safety margin below GitHub's 100 MiB hard limit


def qident(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def connect_readonly(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise FileNotFoundError(f"SQLite source database not found: {path}")
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def lb_objects(conn: sqlite3.Connection) -> list[tuple[str, str, str]]:
    rows = conn.execute(
        """
        SELECT type, name, tbl_name
        FROM sqlite_schema
        WHERE (name GLOB 'listenbrainz_*' OR tbl_name GLOB 'listenbrainz_*')
          AND type IN ('trigger', 'view', 'index', 'table')
        ORDER BY CASE type
            WHEN 'trigger' THEN 1
            WHEN 'view' THEN 2
            WHEN 'index' THEN 3
            WHEN 'table' THEN 4
            ELSE 5
        END, name
        """
    ).fetchall()
    # sqlite_sequence is deliberately not selected; SQLite maintains its rows
    # when AUTOINCREMENT tables are dropped.
    return [(str(t), str(n), str(owner)) for t, n, owner in rows]


def table_names(conn: sqlite3.Connection) -> list[str]:
    return [
        str(row[0])
        for row in conn.execute(
            "SELECT name FROM sqlite_schema WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' "
            "AND name NOT GLOB 'listenbrainz_*' ORDER BY name"
        )
    ]


def row_counts(conn: sqlite3.Connection, names: Iterable[str]) -> dict[str, int]:
    result: dict[str, int] = {}
    for name in names:
        result[name] = int(
            conn.execute(f"SELECT COUNT(*) FROM {qident(name)}").fetchone()[0]
        )
    return result


def schema_fingerprint(conn: sqlite3.Connection) -> dict[tuple[str, str], tuple[str, str]]:
    rows = conn.execute(
        """
        SELECT type, name, tbl_name, COALESCE(sql, '')
        FROM sqlite_schema
        WHERE name NOT GLOB 'listenbrainz_*'
          AND tbl_name NOT GLOB 'listenbrainz_*'
          AND name NOT GLOB 'sqlite_autoindex*'
          AND name NOT LIKE 'sqlite_%'
        ORDER BY type, name
        """
    ).fetchall()
    return {(str(t), str(n)): (str(owner), str(sql)) for t, n, owner, sql in rows}


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_snapshot(source: Path, output: Path, max_mib: float, replace: bool) -> None:
    source = source.expanduser().resolve()
    output = output.expanduser().resolve()

    if source == output:
        raise ValueError("Source and output paths must be different.")
    if not source.is_file():
        raise FileNotFoundError(f"Source database not found: {source}")
    if output.exists() and not replace:
        raise FileExistsError(
            f"Output already exists: {output}\n"
            "Use --replace to replace this generated deployment snapshot."
        )

    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(
        prefix=f".{output.name}.", suffix=".tmp.sqlite", dir=output.parent
    )
    os.close(fd)
    temp_path = Path(temp_name)

    try:
        src = connect_readonly(source)
        try:
            selected = lb_objects(src)
            keep_tables = table_names(src)
            before_counts = row_counts(src, keep_tables)
            before_schema = schema_fingerprint(src)
            source_size = source.stat().st_size
            source_page_size = int(src.execute("PRAGMA page_size").fetchone()[0])
            lb_table_names = sorted(
                name for typ, name, _ in selected if typ == "table"
            )
            lb_rows = {}
            for name in lb_table_names:
                lb_rows[name] = int(
                    src.execute(f"SELECT COUNT(*) FROM {qident(name)}").fetchone()[0]
                )

            if not lb_table_names:
                print("NOTE: No ListenBrainz tables were found; the source may already be deployment-ready.")

            dst = sqlite3.connect(temp_path)
            try:
                src.backup(dst)
            finally:
                dst.close()
        finally:
            src.close()

        dst = sqlite3.connect(temp_path)
        try:
            dst.execute("PRAGMA foreign_keys=OFF")
            for obj_type, name, owner in selected:
                # SQLite owns autoindexes for table constraints; dropping the
                # parent table removes them automatically.
                if obj_type == "index" and name.startswith("sqlite_autoindex"):
                    continue
                dst.execute(f"DROP {obj_type.upper()} IF EXISTS {qident(name)}")
            dst.commit()
            dst.execute("VACUUM")

            integrity = str(dst.execute("PRAGMA integrity_check").fetchone()[0])
            if integrity.lower() != "ok":
                raise RuntimeError(f"Deployment snapshot integrity check failed: {integrity}")

            leftovers = lb_objects(dst)
            if leftovers:
                raise RuntimeError(f"ListenBrainz objects remain in snapshot: {leftovers}")

            after_tables = table_names(dst)
            if after_tables != keep_tables:
                raise RuntimeError(
                    "Non-ListenBrainz table set changed during export. "
                    f"Before={keep_tables}; after={after_tables}"
                )

            after_counts = row_counts(dst, after_tables)
            count_diffs = {
                name: (before_counts[name], after_counts[name])
                for name in keep_tables
                if before_counts[name] != after_counts[name]
            }
            if count_diffs:
                raise RuntimeError(f"Non-ListenBrainz table row counts changed: {count_diffs}")

            after_schema = schema_fingerprint(dst)
            if before_schema != after_schema:
                keys = sorted(set(before_schema) | set(after_schema))
                schema_diffs = [
                    key for key in keys
                    if before_schema.get(key) != after_schema.get(key)
                ]
                raise RuntimeError(f"Non-ListenBrainz schema changed: {schema_diffs}")
        finally:
            dst.close()

        output_size = temp_path.stat().st_size
        limit_bytes = int(max_mib * 1024 * 1024)
        if output_size > limit_bytes:
            raise RuntimeError(
                f"Snapshot is {output_size / 1048576:.2f} MiB, above the configured "
                f"{max_mib:.1f} MiB safety ceiling. Do not push this file to regular Git."
            )

        os.replace(temp_path, output)

        print("=== DEPLOYMENT SNAPSHOT CREATED ===")
        print(f"Source:                   {source}")
        print(f"Output:                   {output}")
        print(f"Source size:              {source_size / 1048576:,.2f} MiB")
        print(f"Deployment size:          {output.stat().st_size / 1048576:,.2f} MiB")
        print(f"SQLite page size:         {source_page_size:,} bytes")
        print(f"Non-ListenBrainz tables:  {len(keep_tables)}")
        print(f"ListenBrainz tables cut:  {len(lb_table_names)}")
        print(f"ListenBrainz rows cut:    {sum(lb_rows.values()):,}")
        for name in lb_table_names:
            print(f"  {name}: {lb_rows[name]:,} rows")
        print("Non-ListenBrainz row counts and schema: verified unchanged")
        print("SQLite integrity check:  ok")
        print(f"SHA-256:                  {sha256_file(output)}")
        print("The source database was not modified.")
    finally:
        temp_path.unlink(missing_ok=True)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Build a Streamlit deployment DB without ListenBrainz tables."
    )
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE,
                        help=f"Full working database (default: {DEFAULT_SOURCE})")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT,
                        help=f"Deployment snapshot path (default: {DEFAULT_OUTPUT})")
    parser.add_argument("--max-mib", type=float, default=DEFAULT_MAX_MIB,
                        help=f"Refuse output larger than this size in MiB (default: {DEFAULT_MAX_MIB})")
    parser.add_argument("--write", action="store_true",
                        help="Create the deployment snapshot; otherwise only report the planned operation.")
    parser.add_argument("--replace", action="store_true",
                        help="Allow replacing an existing generated deployment snapshot (requires --write).")
    args = parser.parse_args()

    try:
        if args.max_mib <= 0:
            raise ValueError("--max-mib must be greater than zero.")
        source = args.source.expanduser().resolve()
        output = args.output.expanduser().resolve()
        if source == output:
            raise ValueError("Source and output paths must be different.")
        if not source.is_file():
            raise FileNotFoundError(f"Source database not found: {source}")

        if not args.write:
            conn = connect_readonly(source)
            try:
                objects = lb_objects(conn)
                tables = table_names(conn)
                print("=== DRY RUN — NO FILES CREATED OR MODIFIED ===")
                print(f"Source: {source}")
                print(f"Planned output: {output}")
                print(f"Source size: {source.stat().st_size / 1048576:,.2f} MiB")
                print(f"Non-ListenBrainz tables to retain: {len(tables)}")
                print("ListenBrainz objects to remove from the COPY:")
                if objects:
                    for typ, name, owner in objects:
                        print(f"  {typ}: {name} (owner: {owner})")
                else:
                    print("  None found")
                print("The source DB will not be changed.")
                if output.exists() and not args.replace:
                    print(f"NOTE: output already exists; use --replace with --write to refresh it: {output}")
                print("To create the snapshot, add --write.")
            finally:
                conn.close()
            return 0

        build_snapshot(source, output, args.max_mib, args.replace)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
