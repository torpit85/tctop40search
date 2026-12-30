#!/usr/bin/env python3
from __future__ import annotations

import argparse
import csv
import datetime as dt
import re
import shutil
import sqlite3
from pathlib import Path


DEFAULT_DB = Path("db/tctop40.sqlite")

FEAT_SPLIT_RE = re.compile(r"\s+(?:featuring|feat\.?|ft\.?|f/)\s+", re.IGNORECASE)


def normalize_spaces(value: str | None) -> str:
    value = (value or "").replace("\u2018", "'").replace("\u2019", "'").replace("\u201c", '"').replace("\u201d", '"')
    return re.sub(r"\s+", " ", value.strip())


def normalize_title_key(value: str | None) -> str:
    value = normalize_spaces(value).lower()
    value = value.replace("&", " and ")
    value = value.replace("'", "")
    value = re.sub(r"[^a-z0-9]+", " ", value)
    value = re.sub(r"\s+", " ", value)
    return value.strip()


def normalize_artist_key(value: str | None) -> str:
    value = normalize_spaces(value).lower()
    value = value.replace("&", " and ")
    value = value.replace("'", "")
    value = re.sub(r"\b(featuring|feat\.?|ft\.?|f/)\b", " feat ", value)
    value = re.sub(r"[^a-z0-9;,/+()& -]+", " ", value)
    value = re.sub(r"\s+", " ", value)
    return value.strip()


def resolve_song_bucket_key(value: str | None) -> str:
    text = normalize_spaces(value).lower()
    if not text:
        return ""

    text = text.replace("\u2018", "'").replace("\u2019", "'")
    text = text.replace("\u201c", '"').replace("\u201d", '"')

    prev = None
    while text != prev:
        prev = text

        # Strip trailing "from ..." labels
        text = re.sub(r'\s*-\s*from\s+"[^"]+"\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*-\s*from\s+'[^']+'\s*$", "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*-\s*from\s+[^-()]+\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s+from\s+"[^"]+"\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s+from\s+'[^']+'\s*$", "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s+from\s+[^-()]+\s*$', "", text, flags=re.IGNORECASE)

        # Explicit soundtrack/source-style parentheticals
        text = re.sub(r'\s*\((original gangstas)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\((from [^)]*)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\((music from [^)]*)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\(([^)]*soundtrack[^)]*)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\(([^)]*motion picture[^)]*)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\(([^)]*film[^)]*)\)\s*$', "", text, flags=re.IGNORECASE)
        text = re.sub(r'\s*\(([^)]*movie[^)]*)\)\s*$', "", text, flags=re.IGNORECASE)

    text = re.sub(r"\s+", " ", text).strip(" -")
    return text


def artist_family_tokens(lead_key: str, featured_key: str) -> set[str]:
    text = " ".join(part for part in [lead_key or "", featured_key or ""] if part).strip()
    if not text:
        return set()
    text = text.replace(" feat ", " ")
    text = text.replace(" and ", " ")
    tokens = re.findall(r"[a-z0-9]+", text.lower())
    stop = {"the", "and", "feat", "ft", "featuring"}
    return {tok for tok in tokens if tok not in stop}


def artist_families_related(a_lead: str, a_feat: str, b_lead: str, b_feat: str) -> bool:
    a_tokens = artist_family_tokens(a_lead, a_feat)
    b_tokens = artist_family_tokens(b_lead, b_feat)
    if not a_tokens or not b_tokens:
        return False
    if a_tokens == b_tokens:
        return True
    if a_tokens & b_tokens:
        return True
    a_text = " ".join(sorted(a_tokens))
    b_text = " ".join(sorted(b_tokens))
    if a_text in b_text or b_text in a_text:
        return True
    return False


def split_artist_roles(full_artist_display: str | None) -> tuple[str, str]:
    full_artist_display = normalize_spaces(full_artist_display)
    if not full_artist_display:
        return "", ""

    parts = FEAT_SPLIT_RE.split(full_artist_display, maxsplit=1)
    if len(parts) == 1:
        return full_artist_display, ""

    lead = normalize_spaces(parts[0])
    featured = normalize_spaces(parts[1])
    return lead, featured


def split_credit_people_list(value: str | None) -> str:
    text = normalize_spaces(value)
    if not text:
        return ""

    text = re.sub(r"\s*;\s*", ";", text)

    # Only treat commas as artist separators when there are multiple commas.
    if text.count(",") >= 2:
        text = re.sub(r"\s*,\s*", ";", text)

    # Preserve ampersands so group names like 'Lil Jon & The East Side Boyz'
    # stay intact. Collaboration splitting is handled by clearer textual markers.
    text = re.sub(r"\s+(?:and|x|with)\s+", ";", text, flags=re.IGNORECASE)
    text = re.sub(r"\s*\+\s*", ";", text)

    parts = [normalize_spaces(part) for part in text.split(";") if normalize_spaces(part)]
    deduped: list[str] = []
    seen: set[str] = set()
    for part in parts:
        key = part.lower()
        if key in seen:
            continue
        seen.add(key)
        deduped.append(part)
    return "; ".join(deduped)


def make_backup(db_path: Path) -> Path:
    timestamp = dt.datetime.now().strftime("%Y%m%d_%H%M%S")
    backup = db_path.with_name(f"{db_path.stem}.backup_artist_roles_{timestamp}{db_path.suffix}")
    shutil.copy2(db_path, backup)
    return backup


def ensure_column(conn: sqlite3.Connection, table: str, column: str, decl: str) -> None:
    cols = {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")


def ensure_schema(conn: sqlite3.Connection) -> None:
    for col, decl in [
        ("lead_artist_display", "TEXT"),
        ("featured_artist_display", "TEXT"),
        ("normalized_lead_artist", "TEXT"),
        ("normalized_featured_artist", "TEXT"),
    ]:
        ensure_column(conn, "entry", col, decl)

    for col, decl in [
        ("canonical_full_artist", "TEXT"),
        ("canonical_lead_artist", "TEXT"),
        ("canonical_featured_artist", "TEXT"),
    ]:
        ensure_column(conn, "canonical_song", col, decl)

    # Durable, approved display-name overrides are keyed by canonical_group_key,
    # which the preserving-ID refresh retains. No foreign key is used because
    # canonical_song is deleted/rebuilt during rollups.
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS canonical_song_display_override (
            canonical_group_key TEXT PRIMARY KEY,
            canonical_song_id INTEGER,
            canonical_title TEXT NOT NULL,
            canonical_artist TEXT NOT NULL,
            canonical_full_artist TEXT,
            canonical_lead_artist TEXT,
            canonical_featured_artist TEXT,
            source TEXT NOT NULL,
            source_url TEXT,
            rationale TEXT NOT NULL,
            approval_reference TEXT NOT NULL,
            approval_status TEXT NOT NULL CHECK (approval_status = 'APPROVED'),
            active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
        """
    )


def load_canonical_song_display_overrides(
    conn: sqlite3.Connection, override_path: Path
) -> int:
    """Load only explicitly approved canonical display overrides from a CSV registry."""
    if not override_path.exists():
        return 0

    required = {
        "canonical_group_key", "canonical_title", "canonical_artist",
        "source", "rationale", "approval_reference", "approval_status",
    }
    with override_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(
                f"Display override file is missing required columns: {sorted(missing)}"
            )

        rows = []
        for line_number, row in enumerate(reader, start=2):
            approval_status = (row.get("approval_status") or "").strip().upper()
            active_text = (row.get("active") or "1").strip()
            if active_text not in {"0", "1"}:
                raise ValueError(
                    f"Invalid active flag on display override CSV line {line_number}: {active_text!r}"
                )
            if approval_status != "APPROVED":
                raise ValueError(
                    f"Refusing non-approved display override on CSV line {line_number}."
                )

            key = (row.get("canonical_group_key") or "").strip()
            title = (row.get("canonical_title") or "").strip()
            artist = (row.get("canonical_artist") or "").strip()
            if not key or not title or not artist:
                raise ValueError(
                    f"Display override CSV line {line_number} has an empty key/title/artist."
                )

            rows.append({
                "canonical_group_key": key,
                "canonical_song_id": int(row["canonical_song_id"]) if (row.get("canonical_song_id") or "").strip() else None,
                "canonical_title": title,
                "canonical_artist": artist,
                "canonical_full_artist": (row.get("canonical_full_artist") or artist).strip(),
                "canonical_lead_artist": (row.get("canonical_lead_artist") or artist).strip(),
                "canonical_featured_artist": (row.get("canonical_featured_artist") or "").strip(),
                "source": (row.get("source") or "").strip(),
                "source_url": (row.get("source_url") or "").strip(),
                "rationale": (row.get("rationale") or "").strip(),
                "approval_reference": (row.get("approval_reference") or "").strip(),
                "approval_status": approval_status,
                "active": int(active_text),
            })

    if len({row["canonical_group_key"] for row in rows}) != len(rows):
        raise ValueError("Duplicate canonical_group_key values in display override CSV.")

    conn.executemany(
        """
        INSERT INTO canonical_song_display_override (
            canonical_group_key, canonical_song_id, canonical_title, canonical_artist,
            canonical_full_artist, canonical_lead_artist, canonical_featured_artist,
            source, source_url, rationale, approval_reference, approval_status, active
        ) VALUES (
            :canonical_group_key, :canonical_song_id, :canonical_title, :canonical_artist,
            :canonical_full_artist, :canonical_lead_artist, :canonical_featured_artist,
            :source, :source_url, :rationale, :approval_reference, :approval_status, :active
        )
        ON CONFLICT(canonical_group_key) DO UPDATE SET
            canonical_song_id = excluded.canonical_song_id,
            canonical_title = excluded.canonical_title,
            canonical_artist = excluded.canonical_artist,
            canonical_full_artist = excluded.canonical_full_artist,
            canonical_lead_artist = excluded.canonical_lead_artist,
            canonical_featured_artist = excluded.canonical_featured_artist,
            source = excluded.source,
            source_url = excluded.source_url,
            rationale = excluded.rationale,
            approval_reference = excluded.approval_reference,
            approval_status = excluded.approval_status,
            active = excluded.active,
            updated_at = CURRENT_TIMESTAMP
        """,
        rows,
    )
    return len(rows)


def apply_canonical_song_display_overrides(conn: sqlite3.Connection) -> int:
    """Reapply approved display overrides after either canonical rollup path."""
    overrides = conn.execute(
        """
        SELECT canonical_group_key, canonical_title, canonical_artist,
               canonical_full_artist, canonical_lead_artist, canonical_featured_artist
        FROM canonical_song_display_override
        WHERE active = 1 AND approval_status = 'APPROVED'
        ORDER BY canonical_group_key
        """
    ).fetchall()

    applied = 0
    for row in overrides:
        key = row["canonical_group_key"]
        match_count = conn.execute(
            "SELECT COUNT(*) FROM canonical_song WHERE canonical_group_key = ?",
            (key,),
        ).fetchone()[0]
        if match_count != 1:
            raise RuntimeError(
                f"Approved display override {key!r} matched {match_count} canonical rows; "
                "refusing to continue."
            )

        conn.execute(
            """
            UPDATE canonical_song
            SET canonical_title = ?,
                canonical_artist = ?,
                canonical_full_artist = ?,
                canonical_lead_artist = ?,
                canonical_featured_artist = ?
            WHERE canonical_group_key = ?
            """
            ,
            (row["canonical_title"], row["canonical_artist"], row["canonical_full_artist"],
             row["canonical_lead_artist"], row["canonical_featured_artist"], key),
        )
        applied += 1
    return applied


def populate_artist_role_columns(conn: sqlite3.Connection) -> int:
    rows = conn.execute(
        """
        SELECT entry_id, song_title_display, full_artist_display
        FROM entry
        ORDER BY entry_id
        """
    ).fetchall()

    updated = 0
    for entry_id, song_title_display, full_artist_display in rows:
        lead, featured = split_artist_roles(full_artist_display)
        lead = split_credit_people_list(lead)
        featured = split_credit_people_list(featured)
        norm_title = normalize_title_key(song_title_display)
        norm_full = normalize_artist_key(full_artist_display)
        norm_lead = normalize_artist_key(lead)
        norm_featured = normalize_artist_key(featured)
        conn.execute(
            """
            UPDATE entry
            SET normalized_song_title = ?,
                normalized_full_artist = ?,
                lead_artist_display = ?,
                featured_artist_display = ?,
                normalized_lead_artist = ?,
                normalized_featured_artist = ?
            WHERE entry_id = ?
            """,
            (norm_title, norm_full, lead, featured, norm_lead, norm_featured, entry_id),
        )
        updated += 1
    return updated


def rebuild_canonical_from_song_title_latest_artist(conn: sqlite3.Connection) -> None:
    """Resolve by cleaned song bucket, but keep separate unrelated artist families within a title bucket."""
    raw_rows = conn.execute(
        """
        SELECT
            e.entry_id,
            e.normalized_song_title,
            e.normalized_lead_artist,
            e.normalized_featured_artist,
            cw.chart_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE COALESCE(e.normalized_song_title, '') <> ''
        ORDER BY cw.chart_date DESC, e.entry_id DESC
        """
    ).fetchall()

    bucket_clusters: dict[str, list[dict[str, str]]] = {}
    entry_assignments: list[tuple[int, str, int]] = []

    for entry_id, normalized_song_title, normalized_lead_artist, normalized_featured_artist, _chart_date in raw_rows:
        bucket_key = resolve_song_bucket_key(normalized_song_title)
        if not bucket_key:
            continue

        lead_key = normalize_spaces(normalized_lead_artist or "")
        featured_key = normalize_spaces(normalized_featured_artist or "")

        clusters = bucket_clusters.setdefault(bucket_key, [])
        cluster_index = None

        for idx, cluster in enumerate(clusters):
            if artist_families_related(
                lead_key,
                featured_key,
                cluster["lead_key"],
                cluster["featured_key"],
            ):
                cluster_index = idx
                break

        if cluster_index is None:
            clusters.append({
                "lead_key": lead_key,
                "featured_key": featured_key,
            })
            cluster_index = len(clusters) - 1

        entry_assignments.append((entry_id, bucket_key, cluster_index))

    group_to_id: dict[str, int] = {}
    next_id = 1
    updates: list[tuple[int, str, str, str, int]] = []

    for entry_id, bucket_key, cluster_index in sorted(entry_assignments, key=lambda x: x[0]):
        cluster = bucket_clusters[bucket_key][cluster_index]
        lead_key = cluster["lead_key"]
        featured_key = cluster["featured_key"]
        artist_key = lead_key if not featured_key else f"{lead_key} feat {featured_key}"
        group_key = f"{bucket_key}||{lead_key}||{featured_key}"
        if group_key not in group_to_id:
            group_to_id[group_key] = next_id
            next_id += 1
        canonical_song_id = group_to_id[group_key]
        updates.append((canonical_song_id, bucket_key, artist_key, group_key, entry_id))

    conn.execute(
        """
        UPDATE entry
        SET canonical_song_id = NULL,
            canonical_title_key = NULL,
            canonical_artist_key = NULL,
            canonical_group_key = NULL
        """
    )

    conn.executemany(
        """
        UPDATE entry
        SET canonical_song_id = ?,
            canonical_title_key = ?,
            canonical_artist_key = ?,
            canonical_group_key = ?
        WHERE entry_id = ?
        """,
        updates,
    )



def _entry_keys_from_row(row: sqlite3.Row) -> tuple[str, str, str, str, str]:
    """Return bucket/title/artist/group keys for an entry row."""
    norm_title = normalize_spaces(row["normalized_song_title"] or "")
    norm_full = normalize_spaces(row["normalized_full_artist"] or "")
    norm_lead = normalize_spaces(row["normalized_lead_artist"] or "")
    norm_featured = normalize_spaces(row["normalized_featured_artist"] or "")
    bucket_key = resolve_song_bucket_key(norm_title)
    artist_key = norm_lead if not norm_featured else f"{norm_lead} feat {norm_featured}"
    group_key = f"{bucket_key}||{norm_lead}||{norm_featured}"
    alias_display_key = f"{norm_title}||{norm_full}"
    return bucket_key, artist_key, group_key, alias_display_key, norm_full


def _next_canonical_song_id(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COALESCE(MAX(canonical_song_id), 0) + 1 FROM canonical_song").fetchone()
    return int(row[0] or 1)


def assign_missing_canonical_ids(conn: sqlite3.Connection) -> tuple[int, int]:
    """Assign canonical IDs only to entries that do not already have one.

    Existing canonical_song_id values are preserved so manual song merges are not undone.
    New rows first try song_alias exact matching, then canonical_group_key exact matching,
    then same-title-bucket artist-family matching. Only unmatched songs get new IDs.
    """
    alias_lookup: dict[str, int] = {}
    if "song_alias" in {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}:
        for alias_display_key, canonical_song_id in conn.execute(
            """
            SELECT alias_display_key, canonical_song_id
            FROM song_alias
            WHERE COALESCE(alias_display_key, '') <> ''
              AND canonical_song_id IS NOT NULL
            ORDER BY alias_id
            """
        ):
            alias_lookup.setdefault(normalize_spaces(alias_display_key), int(canonical_song_id))

    group_lookup: dict[str, tuple[int, str, str]] = {}
    for row in conn.execute(
        """
        SELECT canonical_song_id, canonical_title_key, canonical_artist_key, canonical_group_key
        FROM canonical_song
        WHERE COALESCE(canonical_group_key, '') <> ''
        ORDER BY canonical_song_id
        """
    ):
        group_key = normalize_spaces(row["canonical_group_key"])
        group_lookup.setdefault(group_key, (int(row["canonical_song_id"]), row["canonical_artist_key"] or "", group_key))

    bucket_clusters: dict[str, list[dict[str, object]]] = {}
    existing_rows = conn.execute(
        """
        SELECT
            e.canonical_song_id,
            e.normalized_song_title,
            e.normalized_full_artist,
            e.normalized_lead_artist,
            e.normalized_featured_artist,
            e.canonical_title_key,
            e.canonical_artist_key,
            e.canonical_group_key,
            MAX(cw.chart_date) AS last_chart_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.canonical_song_id IS NOT NULL
          AND COALESCE(e.normalized_song_title, '') <> ''
        GROUP BY
            e.canonical_song_id,
            e.normalized_song_title,
            e.normalized_full_artist,
            e.normalized_lead_artist,
            e.normalized_featured_artist,
            e.canonical_title_key,
            e.canonical_artist_key,
            e.canonical_group_key
        ORDER BY last_chart_date DESC
        """
    ).fetchall()

    for row in existing_rows:
        bucket_key = resolve_song_bucket_key(row["normalized_song_title"])
        if not bucket_key:
            continue
        lead_key = normalize_spaces(row["normalized_lead_artist"] or "")
        featured_key = normalize_spaces(row["normalized_featured_artist"] or "")
        artist_key = lead_key if not featured_key else f"{lead_key} feat {featured_key}"
        group_key = normalize_spaces(row["canonical_group_key"] or f"{bucket_key}||{lead_key}||{featured_key}")
        bucket_clusters.setdefault(bucket_key, []).append({
            "canonical_song_id": int(row["canonical_song_id"]),
            "lead_key": lead_key,
            "featured_key": featured_key,
            "artist_key": artist_key,
            "group_key": group_key,
        })

    missing_rows = conn.execute(
        """
        SELECT
            entry_id,
            song_title_display,
            full_artist_display,
            lead_artist_display,
            featured_artist_display,
            normalized_song_title,
            normalized_full_artist,
            normalized_lead_artist,
            normalized_featured_artist
        FROM entry
        WHERE canonical_song_id IS NULL
          AND COALESCE(normalized_song_title, '') <> ''
        ORDER BY entry_id
        """
    ).fetchall()

    created = 0
    assigned = 0
    next_id = _next_canonical_song_id(conn)

    for row in missing_rows:
        bucket_key, artist_key, group_key, alias_display_key, _norm_full = _entry_keys_from_row(row)
        if not bucket_key:
            continue

        canonical_song_id: int | None = None
        target_group_key = group_key
        target_artist_key = artist_key

        if alias_display_key in alias_lookup:
            canonical_song_id = alias_lookup[alias_display_key]
        elif group_key in group_lookup:
            canonical_song_id, target_artist_key, target_group_key = group_lookup[group_key]
        else:
            for cluster in bucket_clusters.get(bucket_key, []):
                if artist_families_related(
                    normalize_spaces(row["normalized_lead_artist"] or ""),
                    normalize_spaces(row["normalized_featured_artist"] or ""),
                    str(cluster["lead_key"]),
                    str(cluster["featured_key"]),
                ):
                    canonical_song_id = int(cluster["canonical_song_id"])
                    target_group_key = str(cluster["group_key"])
                    target_artist_key = str(cluster["artist_key"])
                    break

        if canonical_song_id is None:
            canonical_song_id = next_id
            next_id += 1
            created += 1
            bucket_clusters.setdefault(bucket_key, []).append({
                "canonical_song_id": canonical_song_id,
                "lead_key": normalize_spaces(row["normalized_lead_artist"] or ""),
                "featured_key": normalize_spaces(row["normalized_featured_artist"] or ""),
                "artist_key": artist_key,
                "group_key": group_key,
            })
            group_lookup[group_key] = (canonical_song_id, artist_key, group_key)

        conn.execute(
            """
            UPDATE entry
            SET canonical_song_id = ?,
                canonical_title_key = ?,
                canonical_artist_key = ?,
                canonical_group_key = ?
            WHERE entry_id = ?
            """,
            (canonical_song_id, bucket_key, target_artist_key, target_group_key, row["entry_id"]),
        )
        alias_lookup.setdefault(alias_display_key, canonical_song_id)
        assigned += 1

    return assigned, created


def refresh_canonical_song_table_preserving_ids(conn: sqlite3.Connection) -> None:
    """Refresh canonical_song and song_alias rollups without changing entry canonical IDs."""
    conn.execute("DELETE FROM canonical_song")
    conn.execute("DELETE FROM song_alias")

    conn.execute(
        """
        INSERT INTO canonical_song (
            canonical_song_id,
            canonical_title,
            canonical_artist,
            canonical_title_key,
            canonical_artist_key,
            canonical_group_key,
            entry_count,
            alias_count,
            first_chart_date,
            last_chart_date,
            canonical_full_artist,
            canonical_lead_artist,
            canonical_featured_artist
        )
        WITH latest_per_id AS (
            SELECT
                e.canonical_song_id,
                e.entry_id,
                e.song_title_display,
                e.full_artist_display,
                e.lead_artist_display,
                e.featured_artist_display,
                e.canonical_title_key,
                e.canonical_artist_key,
                e.canonical_group_key,
                ROW_NUMBER() OVER (
                    PARTITION BY e.canonical_song_id
                    ORDER BY cw.chart_date DESC, e.entry_id DESC
                ) AS rn
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id IS NOT NULL
        )
        SELECT
            e.canonical_song_id,
            MAX(CASE WHEN lpi.rn = 1 THEN lpi.song_title_display END) AS canonical_title,
            MAX(CASE WHEN lpi.rn = 1 THEN lpi.full_artist_display END) AS canonical_artist,
            COALESCE(MAX(CASE WHEN lpi.rn = 1 THEN lpi.canonical_title_key END), MAX(e.canonical_title_key), '') AS canonical_title_key,
            COALESCE(MAX(CASE WHEN lpi.rn = 1 THEN lpi.canonical_artist_key END), MAX(e.canonical_artist_key), '') AS canonical_artist_key,
            COALESCE(MAX(CASE WHEN lpi.rn = 1 THEN lpi.canonical_group_key END), MAX(e.canonical_group_key), '') AS canonical_group_key,
            COUNT(*) AS entry_count,
            COUNT(DISTINCT e.normalized_song_title || '||' || COALESCE(e.normalized_full_artist, '')) AS alias_count,
            MIN(cw.chart_date) AS first_chart_date,
            MAX(cw.chart_date) AS last_chart_date,
            MAX(CASE WHEN lpi.rn = 1 THEN lpi.full_artist_display END) AS canonical_full_artist,
            MAX(CASE WHEN lpi.rn = 1 THEN lpi.lead_artist_display END) AS canonical_lead_artist,
            MAX(CASE WHEN lpi.rn = 1 THEN lpi.featured_artist_display END) AS canonical_featured_artist
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        JOIN latest_per_id lpi
          ON lpi.canonical_song_id = e.canonical_song_id
        WHERE e.canonical_song_id IS NOT NULL
        GROUP BY e.canonical_song_id
        ORDER BY e.canonical_song_id
        """
    )

    conn.execute(
        """
        INSERT INTO song_alias (
            alias_song_title,
            alias_artist,
            alias_title_key,
            alias_artist_key,
            alias_group_key,
            alias_display_key,
            canonical_song_id,
            entry_count,
            week_count,
            first_chart_date,
            last_chart_date
        )
        WITH alias_rows AS (
            SELECT
                e.song_title_display,
                e.full_artist_display,
                e.normalized_song_title,
                e.normalized_full_artist,
                e.canonical_group_key,
                e.normalized_song_title || '||' || e.normalized_full_artist AS alias_display_key,
                e.canonical_song_id,
                e.chart_week_id,
                cw.chart_date,
                e.entry_id
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id IS NOT NULL
              AND e.normalized_song_title IS NOT NULL
              AND e.normalized_song_title <> ''
              AND e.normalized_full_artist IS NOT NULL
              AND e.normalized_full_artist <> ''
        ),
        latest_alias AS (
            SELECT
                alias_display_key,
                song_title_display,
                full_artist_display,
                canonical_group_key,
                canonical_song_id,
                ROW_NUMBER() OVER (
                    PARTITION BY alias_display_key, canonical_song_id
                    ORDER BY chart_date DESC, entry_id DESC
                ) AS rn
            FROM alias_rows
        )
        SELECT
            MAX(CASE WHEN la.rn = 1 THEN la.song_title_display END) AS alias_song_title,
            MAX(CASE WHEN la.rn = 1 THEN la.full_artist_display END) AS alias_artist,
            ar.normalized_song_title AS alias_title_key,
            ar.normalized_full_artist AS alias_artist_key,
            MAX(CASE WHEN la.rn = 1 THEN la.canonical_group_key END) AS alias_group_key,
            ar.alias_display_key,
            ar.canonical_song_id,
            COUNT(*) AS entry_count,
            COUNT(DISTINCT ar.chart_week_id) AS week_count,
            MIN(ar.chart_date) AS first_chart_date,
            MAX(ar.chart_date) AS last_chart_date
        FROM alias_rows ar
        JOIN latest_alias la
          ON la.alias_display_key = ar.alias_display_key
         AND la.canonical_song_id = ar.canonical_song_id
        GROUP BY
            ar.alias_display_key,
            ar.normalized_song_title,
            ar.normalized_full_artist,
            ar.canonical_song_id
        ORDER BY
            MAX(CASE WHEN la.rn = 1 THEN la.full_artist_display END),
            MAX(CASE WHEN la.rn = 1 THEN la.song_title_display END)
        """
    )


def rebuild_canonical_song_table(conn: sqlite3.Connection) -> None:
    conn.execute("DELETE FROM canonical_song")
    conn.execute("DELETE FROM song_alias")

    conn.execute(
        """
        INSERT INTO canonical_song (
            canonical_song_id,
            canonical_title,
            canonical_artist,
            canonical_title_key,
            canonical_artist_key,
            canonical_group_key,
            entry_count,
            alias_count,
            first_chart_date,
            last_chart_date,
            canonical_full_artist,
            canonical_lead_artist,
            canonical_featured_artist
        )
        WITH latest_per_group AS (
            SELECT
                e.canonical_group_key,
                e.entry_id,
                e.song_title_display,
                e.full_artist_display,
                e.lead_artist_display,
                e.featured_artist_display,
                ROW_NUMBER() OVER (
                    PARTITION BY e.canonical_group_key
                    ORDER BY cw.chart_date DESC, e.entry_id DESC
                ) AS rn
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_group_key IS NOT NULL
              AND e.canonical_group_key <> ''
        )
        SELECT
            MIN(e.canonical_song_id) AS canonical_song_id,
            MAX(CASE WHEN lpg.rn = 1 THEN lpg.song_title_display END) AS canonical_title,
            MAX(CASE WHEN lpg.rn = 1 THEN lpg.full_artist_display END) AS canonical_artist,
            MAX(e.canonical_title_key) AS canonical_title_key,
            MAX(e.canonical_artist_key) AS canonical_artist_key,
            e.canonical_group_key,
            COUNT(*) AS entry_count,
            COUNT(DISTINCT e.normalized_song_title || '||' || COALESCE(e.normalized_full_artist, '')) AS alias_count,
            MIN(cw.chart_date) AS first_chart_date,
            MAX(cw.chart_date) AS last_chart_date,
            MAX(CASE WHEN lpg.rn = 1 THEN lpg.full_artist_display END) AS canonical_full_artist,
            MAX(CASE WHEN lpg.rn = 1 THEN lpg.lead_artist_display END) AS canonical_lead_artist,
            MAX(CASE WHEN lpg.rn = 1 THEN lpg.featured_artist_display END) AS canonical_featured_artist
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        JOIN latest_per_group lpg
          ON lpg.canonical_group_key = e.canonical_group_key
        WHERE e.canonical_group_key IS NOT NULL
          AND e.canonical_group_key <> ''
        GROUP BY e.canonical_group_key
        ORDER BY MIN(e.canonical_song_id)
        """
    )

    conn.execute(
        """
        INSERT INTO song_alias (
            alias_song_title,
            alias_artist,
            alias_title_key,
            alias_artist_key,
            alias_group_key,
            alias_display_key,
            canonical_song_id,
            entry_count,
            week_count,
            first_chart_date,
            last_chart_date
        )
        WITH alias_rows AS (
            SELECT
                e.song_title_display,
                e.full_artist_display,
                e.normalized_song_title,
                e.normalized_full_artist,
                e.canonical_group_key,
                e.normalized_song_title || '||' || e.normalized_full_artist AS alias_display_key,
                e.canonical_song_id,
                e.chart_week_id,
                cw.chart_date,
                e.entry_id
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.normalized_song_title IS NOT NULL
              AND e.normalized_song_title <> ''
              AND e.normalized_full_artist IS NOT NULL
              AND e.normalized_full_artist <> ''
        ),
        latest_alias AS (
            SELECT
                alias_display_key,
                song_title_display,
                full_artist_display,
                canonical_group_key,
                ROW_NUMBER() OVER (
                    PARTITION BY alias_display_key
                    ORDER BY chart_date DESC, entry_id DESC
                ) AS rn
            FROM alias_rows
        )
        SELECT
            MAX(CASE WHEN la.rn = 1 THEN la.song_title_display END) AS alias_song_title,
            MAX(CASE WHEN la.rn = 1 THEN la.full_artist_display END) AS alias_artist,
            ar.normalized_song_title AS alias_title_key,
            ar.normalized_full_artist AS alias_artist_key,
            MAX(CASE WHEN la.rn = 1 THEN la.canonical_group_key END) AS alias_group_key,
            ar.alias_display_key,
            MIN(ar.canonical_song_id) AS canonical_song_id,
            COUNT(*) AS entry_count,
            COUNT(DISTINCT ar.chart_week_id) AS week_count,
            MIN(ar.chart_date) AS first_chart_date,
            MAX(ar.chart_date) AS last_chart_date
        FROM alias_rows ar
        JOIN latest_alias la
          ON la.alias_display_key = ar.alias_display_key
        GROUP BY
            ar.alias_display_key,
            ar.normalized_song_title,
            ar.normalized_full_artist
        ORDER BY
            MAX(CASE WHEN la.rn = 1 THEN la.full_artist_display END),
            MAX(CASE WHEN la.rn = 1 THEN la.song_title_display END)
        """
    )


def rederive_markers(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        UPDATE entry
        SET derived_is_debut = 0,
            derived_is_top_debut = 0,
            derived_is_reentry = 0,
            derived_marker = NULL
        """
    )

    chart_weeks = conn.execute(
        "SELECT chart_week_id, chart_date FROM chart_week ORDER BY chart_date, chart_week_id"
    ).fetchall()

    seen: set[int] = set()
    previous_week_songs: set[int] = set()

    for chart_week_id, _chart_date in chart_weeks:
        rows = conn.execute(
            """
            SELECT entry_id, position, canonical_song_id
            FROM entry
            WHERE chart_week_id = ?
            ORDER BY position, entry_id
            """,
            (chart_week_id,),
        ).fetchall()

        week_song_ids = {row[2] for row in rows if row[2] is not None}
        debut_rows: list[tuple[int, int]] = []

        for entry_id, position, canonical_song_id in rows:
            if canonical_song_id is None:
                continue
            if canonical_song_id not in seen:
                conn.execute(
                    "UPDATE entry SET derived_is_debut = 1, derived_marker = 'DEBUT' WHERE entry_id = ?",
                    (entry_id,),
                )
                debut_rows.append((position, entry_id))
                seen.add(canonical_song_id)
            elif canonical_song_id not in previous_week_songs:
                conn.execute(
                    "UPDATE entry SET derived_is_reentry = 1, derived_marker = 'RE-ENTRY' WHERE entry_id = ?",
                    (entry_id,),
                )

        if debut_rows:
            _best_position, best_entry_id = min(debut_rows)
            conn.execute(
                """
                UPDATE entry
                SET derived_is_top_debut = 1,
                    derived_marker = 'TOP DEBUT'
                WHERE entry_id = ?
                """,
                (best_entry_id,),
            )

        previous_week_songs = week_song_ids



def assert_force_rebuild_safe(conn: sqlite3.Connection) -> None:
    """Refuse destructive ID rebuilds when other tables reference canonical IDs."""
    protected_tables = {"entry", "canonical_song", "song_alias", "canonical_song_display_override"}
    blockers: list[tuple[str, int]] = []
    table_rows = conn.execute(
        """
        SELECT name
        FROM sqlite_master
        WHERE type = 'table'
          AND name NOT LIKE 'sqlite_%'
        ORDER BY name
        """
    ).fetchall()

    for (table_name,) in table_rows:
        if table_name in protected_tables:
            continue
        escaped_name = table_name.replace('"', '""')
        columns = {
            row[1] for row in conn.execute(f'PRAGMA table_info("{escaped_name}")')
        }
        if "canonical_song_id" not in columns:
            continue
        count = conn.execute(
            f'SELECT COUNT(*) FROM "{escaped_name}" WHERE canonical_song_id IS NOT NULL'
        ).fetchone()[0]
        if count:
            blockers.append((table_name, int(count)))

    if blockers:
        detail = ", ".join(f"{name}={count:,}" for name, count in blockers)
        raise SystemExit(
            "--force-rebuild-canonical refused: existing tables contain canonical_song_id "
            f"references ({detail}). This option can renumber IDs and orphan related metadata. "
            "Use the preserving-ID refresh path, or prepare a separately reviewed full remapping migration."
        )


def print_preview(conn: sqlite3.Connection, limit: int) -> None:
    rows = conn.execute(
        """
        SELECT entry_id, full_artist_display, lead_artist_display, featured_artist_display
        FROM entry
        WHERE full_artist_display IS NOT NULL
          AND TRIM(full_artist_display) <> ''
        ORDER BY entry_id
        LIMIT ?
        """,
        (limit,),
    ).fetchall()

    print("Preview of split artist roles:")
    for entry_id, full_credit, lead, featured in rows:
        print(f"{entry_id}: full={full_credit!r} | lead={lead!r} | featured={featured!r}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Split full artist credits into lead/featured roles and safely assign canonical IDs "
            "to new/unmatched entries without undoing manual canonical-song merges."
        )
    )
    parser.add_argument("--db", type=Path, default=DEFAULT_DB, help="Path to SQLite database")
    parser.add_argument("--display-overrides", type=Path, default=Path("db/canonical_song_display_overrides.csv"), help="CSV registry of approved canonical display overrides")
    parser.add_argument("--dry-run", action="store_true", help="Preview splits without writing changes")
    parser.add_argument("--preview-limit", type=int, default=25, help="How many rows to show in dry-run preview")
    parser.add_argument(
        "--roles-only",
        action="store_true",
        help="Only populate lead/featured artist columns; do not assign missing canonical IDs or refresh rollups",
    )
    parser.add_argument(
        "--force-rebuild-canonical",
        action="store_true",
        help="DANGER: rebuild all canonical IDs from scratch using song title + artist-family logic. This can undo manual merges.",
    )
    args = parser.parse_args()

    db_path = args.db.resolve()
    if not db_path.exists():
        raise SystemExit(f"Database not found: {db_path}")

    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row

    try:
        if not args.dry_run and args.force_rebuild_canonical:
            assert_force_rebuild_safe(conn)

        ensure_schema(conn)

        if args.dry_run:
            conn.execute("BEGIN")
            updated = populate_artist_role_columns(conn)
            print_preview(conn, args.preview_limit)
            conn.rollback()
            print(f"\nDry run only. No changes were written. Rows examined: {updated}")
            return

        backup = make_backup(db_path)
        print(f"Backup created: {backup}")

        with conn:
            updated = populate_artist_role_columns(conn)
            assigned = 0
            created = 0
            display_overrides_loaded = 0
            display_overrides_applied = 0
            if args.roles_only:
                pass
            else:
                display_overrides_loaded = load_canonical_song_display_overrides(
                    conn, args.display_overrides
                )
                if args.force_rebuild_canonical:
                    rebuild_canonical_from_song_title_latest_artist(conn)
                    rebuild_canonical_song_table(conn)
                    display_overrides_applied = apply_canonical_song_display_overrides(conn)
                    rederive_markers(conn)
                else:
                    assigned, created = assign_missing_canonical_ids(conn)
                    refresh_canonical_song_table_preserving_ids(conn)
                    display_overrides_applied = apply_canonical_song_display_overrides(conn)
                    rederive_markers(conn)

        print(f"Updated entry rows: {updated}")
        if not args.roles_only:
            print(f"Approved canonical display overrides loaded: {display_overrides_loaded}")
            print(f"Approved canonical display overrides applied: {display_overrides_applied}")
        if args.roles_only:
            print("Canonical song tables were left unchanged.")
        elif args.force_rebuild_canonical:
            print("Canonical song identity was rebuilt from scratch.")
            canonical_songs = conn.execute("SELECT COUNT(*) FROM canonical_song").fetchone()[0]
            aliases = conn.execute("SELECT COUNT(*) FROM song_alias").fetchone()[0]
            print(f"Canonical songs: {canonical_songs}")
            print(f"Song aliases: {aliases}")
        else:
            print(f"Missing canonical IDs assigned: {assigned}")
            print(f"New canonical songs created: {created}")
            canonical_songs = conn.execute("SELECT COUNT(*) FROM canonical_song").fetchone()[0]
            aliases = conn.execute("SELECT COUNT(*) FROM song_alias").fetchone()[0]
            print(f"Canonical songs: {canonical_songs}")
            print(f"Song aliases: {aliases}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
