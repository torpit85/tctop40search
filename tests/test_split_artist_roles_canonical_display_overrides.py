#!/usr/bin/env python3
"""Safe integration test for approved canonical display overrides.

This test copies the supplied database to a temporary directory and only runs
split_artist_roles.py against that disposable copy. It never writes the source DB.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path


def q(conn: sqlite3.Connection, sql: str, params=()):
    return conn.execute(sql, params).fetchone()[0]


def snapshot(path: Path) -> dict:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    schema_rows = list(conn.execute(
        "SELECT type, name, COALESCE(sql, '') FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type, name"
    ))
    schema_signature = hashlib.sha256(
        repr([tuple(row) for row in schema_rows]).encode("utf-8")
    ).hexdigest()
    result = {
        "schema_signature": schema_signature,
        "canonical_count": q(conn, "SELECT COUNT(*) FROM canonical_song"),
        "entry_count": q(conn, "SELECT COUNT(*) FROM entry"),
        "alias_count": q(conn, "SELECT COUNT(*) FROM song_alias"),
        "archive_count": q(conn, "SELECT COUNT(*) FROM canonical_song_alias_archive"),
        "targets": {},
        "integrity": q(conn, "PRAGMA integrity_check"),
        "foreign_key_violations": len(list(conn.execute("PRAGMA foreign_key_check"))),
    }
    for group_key in ("coast||paul riordan||", "tear it up||james swift||"):
        row = conn.execute(
            """
            SELECT canonical_song_id, canonical_title, canonical_artist,
                   canonical_title_key, canonical_artist_key, canonical_group_key
            FROM canonical_song
            WHERE canonical_group_key=?
            """,
            (group_key,),
        ).fetchone()
        result["targets"][group_key] = dict(row) if row else None
    result["wcw_entry_count"] = q(
        conn, "SELECT COUNT(*) FROM entry WHERE full_artist_display='WCW'"
    )
    conn.close()
    return result


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-db", required=True, type=Path)
    parser.add_argument("--patched-script", required=True, type=Path)
    parser.add_argument("--display-overrides", required=True, type=Path)
    args = parser.parse_args()

    if not args.source_db.is_file():
        raise SystemExit(f"Database not found: {args.source_db}")
    if not args.patched_script.is_file():
        raise SystemExit(f"Patched script not found: {args.patched_script}")
    if not args.display_overrides.is_file():
        raise SystemExit(f"Override CSV not found: {args.display_overrides}")

    original = snapshot(args.source_db)
    work_dir = Path(tempfile.mkdtemp(prefix="tctop40_display_override_"))
    test_db = work_dir / "tctop40_disposable_test.sqlite"
    shutil.copy2(args.source_db, test_db)

    cmd = [
        sys.executable, str(args.patched_script),
        "--db", str(test_db),
        "--display-overrides", str(args.display_overrides),
    ]
    run = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    if run.returncode != 0:
        print(run.stdout)
        print(run.stderr, file=sys.stderr)
        raise SystemExit(f"Preserving-ID integration test failed: exit {run.returncode}")

    after = snapshot(test_db)
    expected = {
        "coast||paul riordan||": ("Coast", "Paul Riordan"),
        "tear it up||james swift||": ("Tear It Up", "James Swift"),
    }

    for key, (title, artist) in expected.items():
        row = after["targets"][key]
        assert row is not None, f"Missing canonical group {key}"
        assert row["canonical_song_id"] == original["targets"][key]["canonical_song_id"], (
            f"Canonical ID changed for {key}: "
            f"{original['targets'][key]['canonical_song_id']} -> "
            f"{row['canonical_song_id']}"
        )
        assert (row["canonical_title"], row["canonical_artist"]) == (title, artist), (
            f"Wrong display for {key}: {row}"
        )
        assert row["canonical_group_key"] == key
        assert row["canonical_title_key"] == key.split("||")[0]
        assert row["canonical_artist_key"] == key.split("||")[1]

    for count_name in ("canonical_count", "entry_count", "alias_count", "archive_count", "wcw_entry_count"):
        assert original[count_name] == after[count_name], (
            f"{count_name} changed: {original[count_name]} -> {after[count_name]}"
        )
    assert after["integrity"] == "ok"
    assert after["foreign_key_violations"] == 0

    # Negative safety test: force rebuild must be refused before any write because
    # the database contains other tables that reference canonical song IDs.
    before_force_attempt = snapshot(test_db)
    force_cmd = cmd + ["--force-rebuild-canonical"]
    force_run = subprocess.run(force_cmd, capture_output=True, text=True, timeout=300)
    after_force_attempt = snapshot(test_db)
    assert force_run.returncode != 0, (
        "Expected force rebuild to fail closed because the corrected canonical group keys "
        "are reconstructed from raw chart labels."
    )
    assert before_force_attempt == after_force_attempt, (
        "Force rebuild failure did not roll back to the pre-attempt database state."
    )

    print(json.dumps({
        "result": "PASS",
        "source_db": str(args.source_db),
        "disposable_test_db": str(test_db),
        "preserving_id_cli_exit": run.returncode,
        "preserving_id_output": run.stdout,
        "before": original,
        "after_preserving_id_refresh": after,
        "force_rebuild": "REFUSED BEFORE WRITE AS EXPECTED; pre/post database snapshots are identical",
        "force_rebuild_error_tail": force_run.stderr[-1000:],
        "source_db_modified": False,
    }, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
