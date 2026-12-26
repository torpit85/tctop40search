from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sqlite3
import re
import math
import html
import tempfile
from pathlib import Path
from typing import Iterable

import pandas as pd
import streamlit as st

# Keep Streamlit Community Cloud from retaining too many large pandas objects.
# The app can always recompute these from SQLite, so bounded caches are safer than
# unlimited in-memory caches for long-running/mobile sessions.
CACHE_TTL_SECONDS = 60 * 60
CACHE_MAX_ENTRIES = 24

def _fold_quotes(text: str) -> str:
    text = (text or "")
    return (
        text.replace("\u2018", "'")
        .replace("\u2019", "'")
        .replace("\u201c", '"')
        .replace("\u201d", '"')
    )


def normalize_search_text(text: object) -> str:
    text = _fold_quotes("" if text is None else str(text))
    text = text.lower().strip()
    text = re.sub(r"\s+", " ", text)
    return text


ARTIST_KEY_ALIASES = {
    "dino of h-town": "dino conner",
    "dino of conner": "dino conner",
    "jake": "jake&papa",
    "papa": "jake&papa",
    "jake & papa": "jake&papa",
    "jake and papa": "jake&papa",
    "jake+papa": "jake&papa",
    "jake/papa": "jake&papa",
    "jake; papa": "jake&papa",
    "epic rap battles": "epic rap battles of history",
    "epic battles of history": "epic rap battles of history",
    "erb": "epic rap battles of history",
}

PREFERRED_ARTIST_DISPLAY = {
    "dino conner": "Dino Conner",
    "jake&papa": "Jake&Papa",
}


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_artist_key_override_map() -> dict[str, str]:
    if not Path(DB_PATH).exists():
        return {}
    conn = sqlite3.connect(str(DB_PATH))
    try:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "artist_key_override" not in tables:
            return {}
        rows = conn.execute(
            "SELECT source_artist_key, target_artist_key FROM artist_key_override WHERE COALESCE(source_artist_key, '') <> '' AND COALESCE(target_artist_key, '') <> ''"
        ).fetchall()
        return {normalize_search_text(src): normalize_search_text(dst) for src, dst in rows if src and dst}
    finally:
        conn.close()


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_artist_display_override_map() -> dict[str, str]:
    if not Path(DB_PATH).exists():
        return {}
    conn = sqlite3.connect(str(DB_PATH))
    try:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "artist_key_override" not in tables:
            return {}
        rows = conn.execute(
            "SELECT target_artist_key, preferred_display FROM artist_key_override WHERE COALESCE(target_artist_key, '') <> '' AND COALESCE(preferred_display, '') <> ''"
        ).fetchall()
        out: dict[str, str] = {}
        for target, display in rows:
            key = normalize_search_text(target)
            if key and display:
                out[key] = str(display)
        return out
    finally:
        conn.close()


def _follow_artist_key_override_chain(key: str) -> str:
    overrides = load_artist_key_override_map()
    seen: set[str] = set()
    cur = normalize_search_text(key)
    while cur in overrides and cur not in seen:
        seen.add(cur)
        nxt = normalize_search_text(overrides[cur])
        if not nxt or nxt == cur:
            break
        cur = nxt
    return cur


def resolve_artist_key_alias(artist_key: object) -> object:
    if artist_key is None or (isinstance(artist_key, float) and pd.isna(artist_key)):
        return artist_key
    key = normalize_search_text(artist_key)
    key = ARTIST_KEY_ALIASES.get(key, key)
    key = _follow_artist_key_override_chain(key)
    return key


def preferred_artist_display(artist_key: object, fallback: object = "") -> str:
    key = resolve_artist_key_alias(artist_key)
    if key is None or (isinstance(key, float) and pd.isna(key)):
        return "" if fallback is None else str(fallback)
    key = normalize_search_text(key)
    display_overrides = load_artist_display_override_map()
    preferred = display_overrides.get(key) or PREFERRED_ARTIST_DISPLAY.get(key)
    if preferred:
        return preferred
    return "" if fallback is None else str(fallback)


def artist_key_and_display(artist_key: object, fallback_display: object = "") -> tuple[object, str]:
    """Resolve an artist key and preferred display name in one place."""
    resolved_key = resolve_artist_key_alias(artist_key)
    if resolved_key is None or (isinstance(resolved_key, float) and pd.isna(resolved_key)):
        return resolved_key, "" if fallback_display is None else str(fallback_display)
    resolved_key = normalize_search_text(resolved_key)
    return resolved_key, preferred_artist_display(resolved_key, fallback_display)


def apply_artist_display_overrides(df: pd.DataFrame, key_col: str = "artist_key", display_col: str = "artist") -> pd.DataFrame:
    """Return a copy with resolved artist keys and preferred display names."""
    if df.empty or key_col not in df.columns:
        return df
    out = df.copy()
    out[key_col] = out[key_col].map(resolve_artist_key_alias).replace("", pd.NA)
    if display_col in out.columns:
        display_overrides = load_artist_display_override_map()

        def _display_for_row(r: pd.Series) -> str:
            key = r.get(key_col)
            fallback = r.get(display_col, "")
            if key is None or (isinstance(key, float) and pd.isna(key)):
                return "" if fallback is None else str(fallback)
            key = normalize_search_text(key)
            preferred = display_overrides.get(key) or PREFERRED_ARTIST_DISPLAY.get(key)
            return preferred or ("" if fallback is None else str(fallback))

        out[display_col] = out.apply(_display_for_row, axis=1)
    return out


BASE_DIR = Path(__file__).resolve().parent
DB_CANDIDATES = [
    BASE_DIR / 'db' / 'tctop40.sqlite',
    BASE_DIR / 'db' / 'torreys_corner_top40.sqlite',
    BASE_DIR / 'tctop40.sqlite',
    BASE_DIR / 'torreys_corner_top40.sqlite',
]

# Streamlit Community Cloud can point to a compact deployment snapshot while
# local development continues to use the full master database by default.
try:
    _deployment_db_setting = str(st.secrets.get("deployment_db_path", "") or "").strip()
except Exception:
    _deployment_db_setting = ""

if _deployment_db_setting:
    _deployment_db_configured_path = Path(_deployment_db_setting).expanduser()
    DB_PATH = (
        _deployment_db_configured_path
        if _deployment_db_configured_path.is_absolute()
        else BASE_DIR / _deployment_db_configured_path
    )
else:
    DB_PATH = next((path for path in DB_CANDIDATES if path.exists()), DB_CANDIDATES[0])

st.set_page_config(page_title="Torrey's Corner Top 40 Search Engine", layout="wide")
st.caption(f"Using database: {DB_PATH}")

@st.cache_resource
def get_connection() -> sqlite3.Connection:
    if not Path(DB_PATH).exists():
        raise FileNotFoundError(f'Database not found: {DB_PATH}')
    conn = sqlite3.connect(str(DB_PATH), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn


@st.cache_resource(ttl=300)
def get_listenbrainz_connection() -> sqlite3.Connection:
    """Download and open the private ListenBrainz forecast artifact from R2 read-only.

    Streamlit Community Cloud's local filesystem is treated as an ephemeral cache.
    The object is keyed by its uploader-provided SHA-256 metadata, downloaded only
    when that version is not already cached, and verified before SQLite opens it.
    """
    try:
        cfg = st.secrets["listenbrainz_r2"]
    except Exception as exc:
        raise RuntimeError(
            "ListenBrainz R2 credentials are not configured. Add the [listenbrainz_r2] "
            "section to Streamlit Community Cloud App Settings > Secrets."
        ) from exc

    required = ("endpoint_url", "bucket_name", "object_key", "access_key_id", "secret_access_key")
    missing = [name for name in required if not str(cfg.get(name, "")).strip()]
    if missing:
        raise RuntimeError(
            "The [listenbrainz_r2] Streamlit secrets section is missing: " + ", ".join(missing)
        )

    try:
        import boto3
    except ImportError as exc:
        raise RuntimeError(
            "The ListenBrainz R2 reader requires boto3. Add boto3 to requirements.txt and redeploy."
        ) from exc

    client = boto3.client(
        "s3",
        endpoint_url=str(cfg["endpoint_url"]).strip(),
        aws_access_key_id=str(cfg["access_key_id"]).strip(),
        aws_secret_access_key=str(cfg["secret_access_key"]).strip(),
        region_name=str(cfg.get("region_name", "auto") or "auto").strip(),
    )
    bucket = str(cfg["bucket_name"]).strip()
    object_key = str(cfg["object_key"]).strip()

    try:
        head = client.head_object(Bucket=bucket, Key=object_key)
    except Exception as exc:
        raise RuntimeError(
            "Could not read the ListenBrainz artifact metadata from R2. Check the bucket, "
            "object key, endpoint, and read-only token scope."
        ) from exc

    remote_size = int(head.get("ContentLength", 0) or 0)
    remote_sha = str((head.get("Metadata") or {}).get("sha256", "")).lower()
    if remote_size <= 0:
        raise RuntimeError("The ListenBrainz R2 object is empty or has an invalid size.")
    if not re.fullmatch(r"[0-9a-f]{64}", remote_sha):
        raise RuntimeError("The ListenBrainz R2 object is missing valid SHA-256 metadata.")

    cache_dir = Path(tempfile.gettempdir()) / "tctop40-listenbrainz-cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    cache_path = cache_dir / f"listenbrainz_forecast_{remote_sha}.sqlite"

    def _sha256_file(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        return digest.hexdigest()

    needs_download = not cache_path.is_file() or cache_path.stat().st_size != remote_size
    if needs_download:
        temporary_path = cache_dir / f".{remote_sha}.download"
        temporary_path.unlink(missing_ok=True)
        try:
            client.download_file(bucket, object_key, str(temporary_path))
            if temporary_path.stat().st_size != remote_size:
                raise RuntimeError("Downloaded ListenBrainz artifact size does not match R2 metadata.")
            if _sha256_file(temporary_path) != remote_sha:
                raise RuntimeError("Downloaded ListenBrainz artifact SHA-256 does not match R2 metadata.")
            os.chmod(temporary_path, 0o600)
            os.replace(temporary_path, cache_path)
        finally:
            temporary_path.unlink(missing_ok=True)
    elif _sha256_file(cache_path) != remote_sha:
        # A same-name cache file that fails checksum validation is never trusted.
        cache_path.unlink(missing_ok=True)
        temporary_path = cache_dir / f".{remote_sha}.download"
        temporary_path.unlink(missing_ok=True)
        try:
            client.download_file(bucket, object_key, str(temporary_path))
            if temporary_path.stat().st_size != remote_size or _sha256_file(temporary_path) != remote_sha:
                raise RuntimeError("Re-downloaded ListenBrainz artifact failed size or SHA-256 verification.")
            os.chmod(temporary_path, 0o600)
            os.replace(temporary_path, cache_path)
        finally:
            temporary_path.unlink(missing_ok=True)

    uri = cache_path.resolve().as_uri() + "?mode=ro"
    conn = sqlite3.connect(uri, uri=True, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        integrity = conn.execute("PRAGMA integrity_check").fetchone()
        if not integrity or str(integrity[0]).lower() != "ok":
            raise RuntimeError("The downloaded ListenBrainz SQLite artifact failed integrity_check.")
        tables = {
            row[0]
            for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        }
        required_tables = {
            "listenbrainz_import_batch",
            "listenbrainz_track_alias",
            "listenbrainz_track_reject",
            "listenbrainz_weekly_track_play",
        }
        missing_tables = required_tables - tables
        if missing_tables:
            raise RuntimeError(
                "The ListenBrainz artifact is missing required tables: " + ", ".join(sorted(missing_tables))
            )
        if "listenbrainz_listen" in tables:
            raise RuntimeError("The R2 model artifact unexpectedly contains raw individual listens.")
    except Exception:
        conn.close()
        raise
    return conn


def make_fts_query(user_text: str) -> str:
    user_text = (user_text or '').strip()
    if not user_text:
        return ''
    return '"' + user_text.replace('"', '""') + '"'


def artist_role_config(role_mode: str) -> dict[str, str]:
    mapping = {
        "Full credit": {
            "norm_col": "normalized_full_artist",
            "display_col": "full_artist_display",
            "label": "full credit",
        },
        "Lead artist": {
            "norm_col": "normalized_lead_artist",
            "display_col": "lead_artist_display",
            "label": "lead artist",
        },
        "Featured artist": {
            "norm_col": "normalized_featured_artist",
            "display_col": "featured_artist_display",
            "label": "featured artist",
        },
    }
    return mapping[role_mode]



ENTRY_STATS_CTE = """
WITH ordered_weeks AS (
    SELECT
        chart_week_id,
        chart_date,
        LAG(chart_week_id) OVER (ORDER BY chart_date, chart_week_id) AS prev_chart_week_id
    FROM chart_week
),
entry_keyed AS (
    SELECT
        e.entry_id,
        e.chart_week_id,
        e.position,
        e.canonical_song_id,
        ow.chart_date,
        ow.prev_chart_week_id,
        CASE
            WHEN COALESCE(TRIM(e.normalized_song_title), '') <> ''
             AND COALESCE(TRIM(e.normalized_full_artist), '') <> ''
            THEN LOWER(TRIM(REPLACE(COALESCE(e.normalized_song_title, ''), '.', '')))
              || '||'
              || LOWER(TRIM(REPLACE(COALESCE(e.normalized_full_artist, ''), '.', '')))
            ELSE 'entry:' || e.entry_id
        END AS fallback_song_key,
        ROW_NUMBER() OVER (
            PARTITION BY e.canonical_song_id
            ORDER BY ow.chart_date, e.position, e.entry_id
        ) AS canonical_weeks_on_chart,
        ROW_NUMBER() OVER (
            PARTITION BY
                CASE
                    WHEN COALESCE(TRIM(e.normalized_song_title), '') <> ''
                     AND COALESCE(TRIM(e.normalized_full_artist), '') <> ''
                    THEN LOWER(TRIM(REPLACE(COALESCE(e.normalized_song_title, ''), '.', '')))
                      || '||'
                      || LOWER(TRIM(REPLACE(COALESCE(e.normalized_full_artist, ''), '.', '')))
                    ELSE 'entry:' || e.entry_id
                END
            ORDER BY ow.chart_date, e.position, e.entry_id
        ) AS fallback_weeks_on_chart
    FROM entry e
    JOIN ordered_weeks ow ON ow.chart_week_id = e.chart_week_id
),
entry_stats AS (
    SELECT
        cur.entry_id,
        cur.chart_date,
        cur.prev_chart_week_id,
        CASE
            WHEN cur.canonical_song_id IS NOT NULL THEN COALESCE(MIN(prev_canon.position), MIN(prev_fallback.position))
            ELSE MIN(prev_fallback.position)
        END AS last_week_position,
        CASE
            WHEN cur.canonical_song_id IS NOT NULL THEN cur.canonical_weeks_on_chart
            ELSE cur.fallback_weeks_on_chart
        END AS weeks_on_chart
    FROM entry_keyed cur
    LEFT JOIN entry_keyed prev_canon
      ON cur.canonical_song_id IS NOT NULL
     AND prev_canon.chart_week_id = cur.prev_chart_week_id
     AND prev_canon.canonical_song_id = cur.canonical_song_id
    LEFT JOIN entry_keyed prev_fallback
      ON prev_fallback.chart_week_id = cur.prev_chart_week_id
     AND prev_fallback.fallback_song_key = cur.fallback_song_key
    GROUP BY
        cur.entry_id,
        cur.chart_date,
        cur.prev_chart_week_id,
        cur.canonical_song_id,
        cur.canonical_weeks_on_chart,
        cur.fallback_weeks_on_chart
)
"""


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_chart_dates() -> list[str]:
    conn = get_connection()
    rows = conn.execute(
        "SELECT chart_date FROM chart_week ORDER BY chart_date DESC"
    ).fetchall()
    return [row[0] for row in rows]


def nearest_chart_date(selected_date: str, available_dates: list[str]) -> tuple[str | None, bool]:
    if not available_dates:
        return None, False
    ordered = sorted(available_dates)
    if selected_date in set(ordered):
        return selected_date, False
    prior = [d for d in ordered if d <= selected_date]
    if prior:
        return prior[-1], True
    return ordered[0], True


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_overview() -> dict[str, object]:
    conn = get_connection()
    min_date, max_date, weeks = conn.execute(
        "SELECT MIN(chart_date), MAX(chart_date), COUNT(*) FROM chart_week"
    ).fetchone()
    entries = conn.execute("SELECT COUNT(*) FROM entry").fetchone()[0]
    table_names = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if 'canonical_song' in table_names:
        unique_songs = conn.execute("SELECT COUNT(*) FROM canonical_song").fetchone()[0]
    else:
        unique_songs = conn.execute(
            "SELECT COUNT(DISTINCT normalized_song_title || '||' || normalized_full_artist) FROM entry "
            "WHERE normalized_song_title <> '' AND normalized_full_artist <> ''"
        ).fetchone()[0]

    unique_full_artists = conn.execute(
        "SELECT COUNT(DISTINCT normalized_full_artist) FROM entry WHERE COALESCE(normalized_full_artist, '') <> ''"
    ).fetchone()[0]
    unique_lead_artists = conn.execute(
        "SELECT COUNT(DISTINCT normalized_lead_artist) FROM entry WHERE COALESCE(normalized_lead_artist, '') <> ''"
    ).fetchone()[0]

    return {
        "min_date": min_date,
        "max_date": max_date,
        "weeks": weeks,
        "entries": entries,
        "unique_songs": unique_songs,
        "unique_full_artists": unique_full_artists,
        "unique_lead_artists": unique_lead_artists,
    }


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def marker_counts() -> dict[str, int]:
    conn = get_connection()
    row = conn.execute(
        """
        SELECT
            SUM(CASE WHEN derived_is_debut = 1 THEN 1 ELSE 0 END) AS debuts,
            SUM(CASE WHEN derived_is_top_debut = 1 THEN 1 ELSE 0 END) AS top_debuts,
            SUM(CASE WHEN derived_is_reentry = 1 THEN 1 ELSE 0 END) AS reentries
        FROM entry
        """
    ).fetchone()
    return {
        "debuts": int(row["debuts"] or 0),
        "top_debuts": int(row["top_debuts"] or 0),
        "reentries": int(row["reentries"] or 0),
    }


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def run_search(query: str, limit: int, marker_filter: str) -> pd.DataFrame:
    conn = get_connection()
    where_sql = "WHERE entry_fts MATCH ?"
    params: list[object] = [make_fts_query(query)]

    if marker_filter == "DEBUT":
        where_sql += " AND e.derived_is_debut = 1"
    elif marker_filter == "TOP DEBUT":
        where_sql += " AND e.derived_is_top_debut = 1"
    elif marker_filter == "RE-ENTRY":
        where_sql += " AND e.derived_is_reentry = 1"

    params.append(limit)

    sql = ENTRY_STATS_CTE + f"""
        SELECT
            cw.chart_date,
            e.position,
            es.last_week_position,
            es.weeks_on_chart,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            e.canonical_song_id,
            cw.row_count,
            cw.source_file
        FROM entry_fts f
        JOIN entry e ON e.entry_id = f.rowid
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        {where_sql}
        ORDER BY cw.chart_date DESC, e.position ASC
        LIMIT ?
    """
    return pd.read_sql_query(sql, conn, params=params)


def _coerce_chart_date_value(value: object) -> str:
    """Return a SQLite-safe YYYY-MM-DD string for chart date parameters."""
    if isinstance(value, pd.Timestamp):
        return value.strftime("%Y-%m-%d")
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    text = "" if value is None else str(value).strip()
    # Handles numpy.datetime64 / Timestamp-like string forms such as 2026-05-12T00:00:00.
    return text[:10]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_chart(chart_date: str) -> tuple[pd.DataFrame, dict[str, object] | None]:
    chart_date = _coerce_chart_date_value(chart_date)
    conn = get_connection()

    # Be tolerant of older deployed DBs that may not have every chart_week metadata column.
    chart_week_cols = {row[1] for row in conn.execute("PRAGMA table_info(chart_week)").fetchall()}
    select_cols = ["chart_date"]
    for col in ["chart_id", "source_file", "source_zip", "row_count", "notes"]:
        if col in chart_week_cols:
            select_cols.append(col)

    meta_row = conn.execute(
        f"SELECT {', '.join(select_cols)} FROM chart_week WHERE chart_date = ?",
        (chart_date,),
    ).fetchone()
    if meta_row is None:
        return pd.DataFrame(), None

    meta = dict(meta_row)
    meta.setdefault("chart_id", meta.get("chart_week_id", ""))
    meta.setdefault("source_file", "")
    meta.setdefault("source_zip", "")
    meta.setdefault("row_count", None)
    meta.setdefault("notes", "")

    sql = ENTRY_STATS_CTE + """
        ,
        keyed_entries AS (
            SELECT
                entry_id,
                chart_week_id,
                chart_date,
                position,
                canonical_song_id,
                CASE
                    WHEN canonical_song_id IS NOT NULL THEN 'cs:' || canonical_song_id
                    ELSE 'fb:' || fallback_song_key
                END AS song_identity
            FROM entry_keyed
        ),
        keyed_entries_to_selected_week AS (
            SELECT *
            FROM keyed_entries
            WHERE chart_date <= ?
        ),
        song_peak AS (
            SELECT
                song_identity,
                MIN(position) AS peak_position
            FROM keyed_entries_to_selected_week
            GROUP BY song_identity
        ),
        peak_first AS (
            SELECT
                ke.song_identity,
                MIN(ke.chart_date) AS week_hit_peak
            FROM keyed_entries_to_selected_week ke
            JOIN song_peak sp
              ON sp.song_identity = ke.song_identity
             AND sp.peak_position = ke.position
            GROUP BY ke.song_identity
        )
        SELECT
            e.entry_id,
            e.position,
            es.last_week_position,
            CASE
                WHEN es.last_week_position IS NOT NULL THEN es.last_week_position - e.position
                ELSE NULL
            END AS movement,
            es.weeks_on_chart,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            sp.peak_position,
            pf.week_hit_peak,
            e.canonical_song_id,
            cur_keyed.song_identity,
            e.raw_slug AS slug
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        LEFT JOIN keyed_entries cur_keyed ON cur_keyed.entry_id = e.entry_id
        LEFT JOIN song_peak sp ON sp.song_identity = cur_keyed.song_identity
        LEFT JOIN peak_first pf ON pf.song_identity = cur_keyed.song_identity
        WHERE cw.chart_date = ?
        ORDER BY e.position
        """
    df = pd.read_sql_query(sql, conn, params=(chart_date, chart_date))
    df = _attach_momentum_awards_to_chart_df(df, chart_date)
    return df, meta



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def canonical_song_matches(term: str, limit: int = 100) -> pd.DataFrame:
    conn = get_connection()
    like = f"%{term.strip().lower()}%"
    sql = """
        SELECT
            cs.canonical_song_id,
            cs.canonical_title,
            COALESCE(cs.canonical_full_artist, cs.canonical_artist) AS canonical_artist,
            COALESCE(cs.canonical_lead_artist, cs.canonical_artist) AS canonical_lead_artist,
            COALESCE(cs.canonical_featured_artist, '') AS canonical_featured_artist,
            COUNT(DISTINCT e.entry_id) AS chart_weeks,
            MIN(cw.chart_date) AS first_date,
            MAX(cw.chart_date) AS last_date
        FROM canonical_song cs
        LEFT JOIN entry e ON e.canonical_song_id = cs.canonical_song_id
        LEFT JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE LOWER(cs.canonical_title) LIKE ?
           OR LOWER(COALESCE(cs.canonical_full_artist, cs.canonical_artist)) LIKE ?
           OR LOWER(COALESCE(cs.canonical_lead_artist, cs.canonical_artist)) LIKE ?
           OR LOWER(cs.canonical_title || ' ' || COALESCE(cs.canonical_full_artist, cs.canonical_artist)) LIKE ?
        GROUP BY
            cs.canonical_song_id,
            cs.canonical_title,
            cs.canonical_artist,
            cs.canonical_full_artist,
            cs.canonical_lead_artist,
            cs.canonical_featured_artist
        ORDER BY last_date DESC, chart_weeks DESC, canonical_title, canonical_artist
        LIMIT ?
    """
    df = pd.read_sql_query(sql, conn, params=(like, like, like, like, limit))
    if not df.empty:
        placeholders = ",".join("?" for _ in df["canonical_song_id"].tolist())
        peaks = pd.read_sql_query(
            f"""
            SELECT canonical_song_id, MIN(position) AS peak
            FROM entry
            WHERE canonical_song_id IN ({placeholders})
            GROUP BY canonical_song_id
            """,
            conn,
            params=df["canonical_song_id"].tolist(),
        )
        df = df.merge(peaks, on="canonical_song_id", how="left")
        df = df[
            [
                "canonical_song_id",
                "canonical_title",
                "canonical_artist",
                "canonical_lead_artist",
                "canonical_featured_artist",
                "chart_weeks",
                "peak",
                "first_date",
                "last_date",
            ]
        ]
    return df


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def canonical_song_history(canonical_song_id: int) -> tuple[pd.DataFrame, dict[str, object] | None, pd.DataFrame]:
    conn = get_connection()
    stats_row = conn.execute(
        """
        SELECT
            cs.canonical_song_id,
            cs.canonical_title AS song,
            COALESCE(cs.canonical_full_artist, cs.canonical_artist) AS artist,
            COALESCE(cs.canonical_lead_artist, cs.canonical_artist) AS lead_artist,
            COALESCE(cs.canonical_featured_artist, '') AS featured_artist,
            COUNT(DISTINCT e.entry_id) AS chart_weeks,
            ROUND(AVG(e.position), 2) AS avg_position,
            MIN(cw.chart_date) AS first_date,
            MAX(cw.chart_date) AS last_date,
            MIN(e.position) AS peak,
            COUNT(DISTINCT sa.alias_display_key) AS alias_count
        FROM canonical_song cs
        LEFT JOIN entry e ON e.canonical_song_id = cs.canonical_song_id
        LEFT JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN song_alias sa ON sa.canonical_song_id = cs.canonical_song_id
        WHERE cs.canonical_song_id = ?
        GROUP BY
            cs.canonical_song_id,
            cs.canonical_title,
            cs.canonical_artist,
            cs.canonical_full_artist,
            cs.canonical_lead_artist,
            cs.canonical_featured_artist
        """,
        (canonical_song_id,),
    ).fetchone()
    if stats_row is None or stats_row["song"] is None:
        return pd.DataFrame(), None, pd.DataFrame()

    sql = ENTRY_STATS_CTE + """
        SELECT
            cw.chart_date,
            e.position,
            es.last_week_position,
            es.weeks_on_chart,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            cw.row_count,
            cw.source_file
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        WHERE e.canonical_song_id = ?
        ORDER BY cw.chart_date
        """
    history = pd.read_sql_query(sql, conn, params=(canonical_song_id,))

    aliases = pd.read_sql_query(
        """
        SELECT
            alias_song_title AS song,
            alias_artist AS artist,
            COALESCE(NULLIF(week_count, 0), entry_count, 0) AS chart_weeks,
            week_count,
            first_chart_date AS first_date,
            last_chart_date AS last_date
        FROM song_alias
        WHERE canonical_song_id = ?
        ORDER BY last_date DESC, week_count DESC, song, artist
        """,
        conn,
        params=(canonical_song_id,),
    )
    return history, dict(stats_row), aliases

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def artist_matches(term: str, role_mode: str, limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["normalized_artist", "display_artist", "chart_weeks", "first_date", "last_date", "peak"])

    credits = build_artist_credit_rows(chart)
    if role_mode == "Lead artist":
        credits = credits.loc[credits["artist_role_mode"] == "Lead"].copy()
    elif role_mode == "Featured artist":
        credits = credits.loc[credits["artist_role_mode"] == "Featured"].copy()

    if credits.empty:
        return pd.DataFrame(columns=["normalized_artist", "display_artist", "chart_weeks", "first_date", "last_date", "peak"])

    term_norm = normalize_search_text(term)
    if term_norm:
        credits = credits.loc[
            credits["artist_key"].fillna("").astype(str).str.contains(re.escape(term_norm), regex=True)
            | credits["artist"].fillna("").astype(str).str.lower().str.contains(re.escape(term_norm), regex=True)
        ].copy()

    if credits.empty:
        return pd.DataFrame(columns=["normalized_artist", "display_artist", "chart_weeks", "first_date", "last_date", "peak"])

    out = (
        credits.groupby(["artist_key"], dropna=True)
        .agg(
            chart_weeks=("entry_id", "nunique"),
            first_date=("chart_date", "min"),
            last_date=("chart_date", "max"),
            peak=("position", "min"),
            display_artist=("artist", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
        )
        .reset_index()
        .rename(columns={"artist_key": "normalized_artist"})
    )
    out["display_artist"] = out.apply(
        lambda r: preferred_artist_display(r["normalized_artist"], r["display_artist"]),
        axis=1,
    )
    return out.sort_values(["chart_weeks", "last_date", "display_artist"], ascending=[False, False, True]).head(limit)



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def artist_history(normalized_artist: str, role_mode: str) -> tuple[pd.DataFrame, dict[str, object] | None, pd.DataFrame]:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(), None, pd.DataFrame()

    credits = build_artist_credit_rows(chart)
    if role_mode == "Lead artist":
        credits = credits.loc[credits["artist_role_mode"] == "Lead"].copy()
    elif role_mode == "Featured artist":
        credits = credits.loc[credits["artist_role_mode"] == "Featured"].copy()

    if credits.empty:
        return pd.DataFrame(), None, pd.DataFrame()

    normalized_artist = resolve_artist_key_alias(normalized_artist)
    credits = credits.loc[credits["artist_key"] == normalized_artist].copy()
    if credits.empty:
        return pd.DataFrame(), None, pd.DataFrame()

    artist_name = credits["artist"].dropna().astype(str)
    fallback_artist = artist_name.mode().iloc[0] if not artist_name.empty else normalized_artist
    display_artist = preferred_artist_display(normalized_artist, fallback_artist)

    song_peaks_for_stats = credits.groupby("song_key", dropna=True)["position"].min()
    stats = {
        "artist": display_artist,
        "chart_weeks": int(credits["entry_id"].nunique()),
        "distinct_songs": int(credits["song_key"].nunique()),
        "num1_songs": int((song_peaks_for_stats == 1).sum()),
        "top10_songs": int((song_peaks_for_stats <= 10).sum()),
        "peak": int(credits["position"].min()),
        "first_date": pd.to_datetime(credits["chart_date"]).min().strftime("%Y-%m-%d"),
        "last_date": pd.to_datetime(credits["chart_date"]).max().strftime("%Y-%m-%d"),
    }

    history = (
        credits.sort_values(["chart_date", "position", "entry_id"])
        .drop_duplicates(subset=["entry_id"])
        [["chart_date", "position", "last_week_position", "weeks_on_chart", "title", "artist", "lead_artist", "featured_artist", "derived_marker"]]
        .rename(columns={"title": "song"})
        .copy()
    )

    # Group by song_key only so already-merged canonical songs do not split back out
    # just because an old entry used different title casing/punctuation.
    # Week Hit Peak is the earliest chart week when the song reached its best artist-history rank.
    song_peak_dates = (
        credits.sort_values(["song_key", "position", "chart_date", "entry_id"])
        .drop_duplicates(subset=["song_key"], keep="first")
        [["song_key", "chart_date"]]
        .rename(columns={"chart_date": "week_hit_peak"})
    )
    songs = (
        credits.groupby(["song_key"], dropna=True)
        .agg(
            song=("title", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            chart_weeks=("entry_id", "nunique"),
            first_date=("chart_date", "min"),
            last_date=("chart_date", "max"),
            peak=("position", "min"),
        )
        .reset_index()
        .merge(song_peak_dates, on="song_key", how="left")
        .sort_values(["peak", "chart_weeks", "last_date", "song"], ascending=[True, False, False, True])
        [["song", "chart_weeks", "first_date", "last_date", "peak", "week_hit_peak"]]
    )

    return history, stats, songs



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_special_entries(kind: str, limit: int, artist_credit_mode: str = "Lead") -> pd.DataFrame:
    conn = get_connection()

    if kind == "Biggest climbers":
        sql = ENTRY_STATS_CTE + """
            SELECT
                cw.chart_date,
                e.position,
                es.last_week_position,
                es.weeks_on_chart,
                (es.last_week_position - e.position) AS improvement,
                e.song_title_display AS song,
                e.full_artist_display AS artist,
                e.lead_artist_display AS lead_artist,
                e.featured_artist_display AS featured_artist,
                e.derived_marker
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            JOIN entry_stats es ON es.entry_id = e.entry_id
            WHERE es.last_week_position IS NOT NULL
              AND es.last_week_position > e.position
            ORDER BY improvement DESC, cw.chart_date DESC, e.position ASC
            LIMIT ?
        """
        return pd.read_sql_query(sql, conn, params=(limit,))

    if kind == "Biggest drops off the chart":
        chart = load_analytics_base()
        if chart.empty or "dropped_out_next_week" not in chart.columns:
            return pd.DataFrame(columns=[
                "Final Chart Week", "Next Chart Week", "Last Position", "Off-Chart Position",
                "Drop", "Song", "Artist", "Lead Artist", "Featured Artist", "Weeks On Chart", "Marker"
            ])
        dropouts = chart.loc[chart["dropped_out_next_week"].fillna(False)].copy()
        if dropouts.empty:
            return pd.DataFrame(columns=[
                "Final Chart Week", "Next Chart Week", "Last Position", "Off-Chart Position",
                "Drop", "Song", "Artist", "Lead Artist", "Featured Artist", "Weeks On Chart", "Marker"
            ])

        chart_size_by_week = (
            chart.groupby("chart_date", dropna=False)["position"]
            .max()
            .rename("chart_size")
        )
        dropouts["chart_size"] = pd.to_numeric(dropouts["chart_date"].map(chart_size_by_week), errors="coerce")
        dropouts["off_chart_position"] = dropouts["chart_size"] + 1
        dropouts["drop"] = dropouts["off_chart_position"] - pd.to_numeric(dropouts["position"], errors="coerce")
        for col in ["position", "off_chart_position", "drop", "weeks_on_chart"]:
            if col in dropouts.columns:
                dropouts[col] = pd.to_numeric(dropouts[col], errors="coerce").round(0).astype("Int64")

        out = dropouts.sort_values(
            ["drop", "chart_date", "position", "title"],
            ascending=[False, False, True, True],
        ).head(limit).copy()
        out["chart_date"] = pd.to_datetime(out["chart_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        out["next_chart_date"] = pd.to_datetime(out["next_chart_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        out = out.rename(columns={
            "chart_date": "Final Chart Week",
            "next_chart_date": "Next Chart Week",
            "position": "Last Position",
            "off_chart_position": "Off-Chart Position",
            "drop": "Drop",
            "title": "Song",
            "artist": "Artist",
            "lead_artist": "Lead Artist",
            "featured_artist": "Featured Artist",
            "weeks_on_chart": "Weeks On Chart",
            "derived_marker": "Marker",
        })
        cols = [
            "Final Chart Week", "Next Chart Week", "Last Position", "Off-Chart Position",
            "Drop", "Song", "Artist", "Lead Artist", "Featured Artist", "Weeks On Chart", "Marker"
        ]
        return out[[c for c in cols if c in out.columns]]

    if kind == "Artists with most Top 10 weeks":
        result_columns = [
            "Artist", "Credit Mode", "Top 10 Weeks", "Distinct Songs", "First Date", "Last Date", "Best Peak"
        ]
        chart = load_analytics_base()
        credits = build_artist_credit_rows(chart)
        if credits.empty:
            return pd.DataFrame(columns=result_columns)

        credit_mode = artist_credit_mode if artist_credit_mode in {"All", "Lead", "Featured"} else "Lead"
        top10 = credits.loc[pd.to_numeric(credits["position"], errors="coerce") <= 10].copy()
        if credit_mode in {"Lead", "Featured"}:
            top10 = top10.loc[top10["artist_role_mode"] == credit_mode].copy()

        if top10.empty:
            return pd.DataFrame(columns=result_columns)

        def _credit_mode_summary(values: pd.Series) -> str:
            roles = [str(v) for v in values.dropna().unique().tolist() if str(v).strip()]
            if not roles:
                return credit_mode
            roles = sorted(set(roles), key=lambda role: {"Lead": 0, "Featured": 1}.get(role, 99))
            return " + ".join(roles)

        out = (
            top10.groupby("artist_key", dropna=True)
            .agg(
                artist=("artist", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
                credit_mode=("artist_role_mode", _credit_mode_summary),
                top_10_weeks=("entry_id", "nunique"),
                distinct_songs=("song_key", "nunique"),
                first_date=("chart_date", "min"),
                last_date=("chart_date", "max"),
                best_peak=("position", "min"),
            )
            .reset_index()
        )
        out["artist"] = out.apply(lambda r: preferred_artist_display(r["artist_key"], r["artist"]), axis=1)
        out = (
            out.drop(columns=["artist_key"])
            .sort_values(["top_10_weeks", "best_peak", "last_date", "artist"], ascending=[False, True, False, True])
            .head(limit)
            .rename(columns={
                "artist": "Artist",
                "credit_mode": "Credit Mode",
                "top_10_weeks": "Top 10 Weeks",
                "distinct_songs": "Distinct Songs",
                "first_date": "First Date",
                "last_date": "Last Date",
                "best_peak": "Best Peak",
            })
        )
        return out[[c for c in result_columns if c in out.columns]]

    conditions = {
        "#1 hits": "e.position = 1",
        "Top 10 hits": "e.position <= 10",
        "Debut weeks": "e.derived_is_debut = 1",
        "Top 5 debuts": "e.derived_is_top_debut = 1 AND e.position <= 5",
        "Top debuts": "e.derived_is_top_debut = 1",
        "Re-entries": "e.derived_is_reentry = 1",
    }
    sql = ENTRY_STATS_CTE + f"""
        SELECT
            cw.chart_date,
            e.position,
            es.last_week_position,
            es.weeks_on_chart,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            e.canonical_song_id,
            cw.row_count
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        WHERE {conditions[kind]}
        ORDER BY cw.chart_date DESC, e.position ASC
        LIMIT ?
    """
    return pd.read_sql_query(sql, conn, params=(limit,))


def render_kpis(items: Iterable[tuple[str, object]]) -> None:
    items = list(items)
    cols = st.columns(len(items))
    for col, (label, value) in zip(cols, items):
        col.metric(label, value)


def _format_chart_date_for_display(value: object) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "—"
    try:
        return pd.to_datetime(value).strftime("%Y-%m-%d")
    except Exception:
        text = "" if value is None else str(value).strip()
        return text[:10] if text else "—"


def _metric_html(label: str, value: object, subtext: str | None = None, value_font: str = "1.7rem") -> str:
    value_text = html.escape("—" if value is None else str(value))
    subtext_html = ""
    if subtext:
        subtext_text = str(subtext)
        # Streak metrics use subtext like "(2025-10-07 - 2025-10-28) / 12".
        # Keep the date range small, but render the slash + total at the same size
        # as the main streak number so the total figure reads as part of the metric.
        if ") / " in subtext_text:
            date_text, total_text = subtext_text.split(") / ", 1)
            date_text = date_text + ")"
            subtext_html = (
                '<span style="font-size:0.72rem; color:rgba(49,51,63,0.68); '
                'font-weight:400; margin-left:0.18rem; white-space:normal;">'
                f'{html.escape(date_text)}</span>'
                f'<span style="font-size:{value_font}; color:inherit; font-weight:400; margin-left:0.18rem;">'
                f'/ {html.escape(total_text)}</span>'
            )
        elif subtext_text.startswith("/ "):
            subtext_html = (
                f'<span style="font-size:{value_font}; color:inherit; font-weight:400; margin-left:0.18rem;">'
                f'{html.escape(subtext_text)}</span>'
            )
        else:
            subtext_html = (
                '<span style="font-size:0.72rem; color:rgba(49,51,63,0.68); '
                'font-weight:400; margin-left:0.18rem; white-space:normal;">'
                f'{html.escape(subtext_text)}</span>'
            )
    return (
        '<div style="line-height:1.15; padding-top:0.1rem; min-height:4.2rem;">'
        f'<div style="font-size:0.82rem; color:rgba(49,51,63,0.72); margin-bottom:0.32rem; white-space:normal;">{html.escape(label)}</div>'
        f'<div style="font-size:{value_font}; font-weight:400; white-space:normal; overflow-wrap:anywhere;">{value_text}{subtext_html}</div>'
        '</div>'
    )


def _top_streak_summary(history: pd.DataFrame, max_position: int) -> dict[str, object]:
    if history.empty or "chart_date" not in history.columns or "position" not in history.columns:
        return {"longest": 0, "total": 0, "start": None, "end": None}

    df = history[["chart_date", "position"]].copy()
    df["chart_date"] = pd.to_datetime(df["chart_date"], errors="coerce")
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df = df.dropna(subset=["chart_date", "position"]).sort_values("chart_date").reset_index(drop=True)
    if df.empty:
        return {"longest": 0, "total": 0, "start": None, "end": None}

    all_dates = pd.to_datetime(pd.Series(load_chart_dates()), errors="coerce").dropna().sort_values().tolist()
    prev_available = {all_dates[i]: all_dates[i - 1] for i in range(1, len(all_dates))}

    longest = 0
    longest_start = None
    longest_end = None
    current = 0
    current_start = None
    previous_song_date = None
    total = int(df["position"].le(max_position).sum())

    for row in df.itertuples(index=False):
        chart_dt = row.chart_date
        qualifies = float(row.position) <= max_position
        follows_previous_chart = (
            previous_song_date is not None
            and prev_available.get(chart_dt) == previous_song_date
        )
        if qualifies:
            if current > 0 and follows_previous_chart:
                current += 1
            else:
                current = 1
                current_start = chart_dt
            if current > longest:
                longest = current
                longest_start = current_start
                longest_end = chart_dt
        else:
            current = 0
            current_start = None
        previous_song_date = chart_dt

    return {
        "longest": int(longest),
        "total": int(total),
        "start": longest_start,
        "end": longest_end,
    }


def _streak_metric_parts(streak: dict[str, object]) -> tuple[str, str | None]:
    longest = int(streak.get("longest") or 0)
    total = int(streak.get("total") or 0)
    if longest <= 0:
        return "0", f"/ {total}"
    start = _format_chart_date_for_display(streak.get("start"))
    end = _format_chart_date_for_display(streak.get("end"))
    return str(longest), f"({start} - {end}) / {total}"



ANALYTICS_SECTIONS = [
    "Overview",
    "Movement",
    "Longevity",
    "Artists",
    "Years & Eras",
    "No. 1 Leadership Patterns",
    "Records & Outliers",
]

YEAR_TYPE_WEEKDAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]
YEAR_TYPE_LABELS = [
    f"{kind} year starting {weekday}"
    for kind in ["Common", "Leap"]
    for weekday in YEAR_TYPE_WEEKDAYS
]


def _safe_int(value: object) -> int | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    try:
        return int(value)
    except Exception:
        return None


def _fmt_rank(value: object) -> str:
    iv = _safe_int(value)
    return f"#{iv}" if iv is not None else "—"


def _escape_streamlit_caption_text(value: object) -> str:
    """Escape markdown/KaTeX trigger characters in short Streamlit captions."""
    text = "" if value is None else str(value)
    return text.replace("\\", "\\\\").replace("$", "\\$").replace("`", "\\`")


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_analytics_base() -> pd.DataFrame:
    conn = get_connection()
    sql = ENTRY_STATS_CTE + """
        SELECT
            e.entry_id,
            cw.chart_date,
            e.chart_week_id,
            e.position,
            es.last_week_position,
            es.weeks_on_chart,
            e.song_title_display AS title,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            e.derived_is_debut,
            e.derived_is_reentry,
            e.canonical_song_id,
            e.normalized_song_title,
            e.normalized_full_artist,
            e.normalized_lead_artist,
            e.normalized_featured_artist
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        ORDER BY cw.chart_date, e.position
    """
    df = pd.read_sql_query(sql, conn)
    if df.empty:
        return df
    df["chart_date"] = pd.to_datetime(df["chart_date"])
    df["year"] = df["chart_date"].dt.year
    df["month"] = df["chart_date"].dt.month
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df["last_week_position"] = pd.to_numeric(df["last_week_position"], errors="coerce")
    df["weeks_on_chart"] = pd.to_numeric(df["weeks_on_chart"], errors="coerce")
    df["derived_is_debut"] = pd.to_numeric(df["derived_is_debut"], errors="coerce").fillna(0).astype(int)
    df["derived_is_reentry"] = pd.to_numeric(df["derived_is_reentry"], errors="coerce").fillna(0).astype(int)
    df["song_key"] = df["canonical_song_id"].apply(lambda x: f"cs_{int(x)}" if pd.notna(x) else None)
    fallback_song_key = (
        df["normalized_song_title"].fillna("").astype(str).str.strip().str.lower()
        + "||"
        + df["normalized_full_artist"].fillna("").astype(str).str.strip().str.lower()
    )
    df["song_key"] = df["song_key"].fillna(fallback_song_key)
    df["artist_key"] = df["normalized_lead_artist"].fillna("").astype(str).str.strip().str.lower()
    df.loc[df["artist_key"] == "", "artist_key"] = df["normalized_full_artist"].fillna("").astype(str).str.strip().str.lower()
    df["artist_key"] = df["artist_key"].replace("", pd.NA)
    df["artist_key"] = df["artist_key"].map(resolve_artist_key_alias)
    df["is_debut"] = df["derived_is_debut"].eq(1)
    df["is_reentry"] = df["derived_is_reentry"].eq(1)
    df["has_prior_rank"] = df["last_week_position"].notna() & ~df["is_debut"] & ~df["is_reentry"]
    df["move"] = pd.NA
    df.loc[df["has_prior_rank"], "move"] = df.loc[df["has_prior_rank"], "last_week_position"] - df.loc[df["has_prior_rank"], "position"]
    df["move"] = pd.to_numeric(df["move"], errors="coerce")
    df["abs_move"] = df["move"].abs()
    df["is_up"] = df["move"] > 0
    df["is_down"] = df["move"] < 0
    df["is_hold"] = df["move"] == 0
    df["top20_flag"] = df["position"] <= 20
    df["top10_flag"] = df["position"] <= 10
    df["top5_flag"] = df["position"] <= 5
    df["num1_flag"] = df["position"] == 1

    ordered_dates = sorted(df["chart_date"].dropna().unique())
    next_map = {ordered_dates[i]: ordered_dates[i + 1] for i in range(len(ordered_dates) - 1)}
    df["next_chart_date"] = df["chart_date"].map(next_map)
    next_lookup = df[["song_key", "chart_date", "position", "top10_flag", "top20_flag", "top5_flag"]].rename(
        columns={
            "chart_date": "next_chart_date",
            "position": "next_position",
            "top10_flag": "next_top10_flag",
            "top20_flag": "next_top20_flag",
            "top5_flag": "next_top5_flag",
        }
    )
    df = df.merge(next_lookup, on=["song_key", "next_chart_date"], how="left")
    df["present_next_week"] = df["next_position"].notna()
    df["dropped_out_next_week"] = df["next_chart_date"].notna() & ~df["present_next_week"]
    df["entered_top10_this_week"] = df["top10_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 10)
    df["entered_top20_this_week"] = df["top20_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 20)
    df["entered_top5_this_week"] = df["top5_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 5)
    df["exited_top10_this_week"] = df["has_prior_rank"] & (df["last_week_position"] <= 10) & (df["position"] > 10)
    return df


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_showing_life_events(start_date: dt.date | None = None, end_date: dt.date | None = None) -> pd.DataFrame:
    """Find Showing Life Gain events and evaluate the strict Showing Life feat.

    A Showing Life Gain occurs during a song's initial uninterrupted run, at least
    five chart weeks after debut, when the song moves directly from #31-40 to #1-10.

    A strict Showing Life additionally requires:
      - debut at #11-40;
      - an initial peak of #6-24 before the first collapse into #31-40;
      - the overall ultimate peak is reached within five chart weeks of the gain;
      - the Showing Life Gain occurs before or during the song's ultimate peak.

    The full chart history is used to evaluate each song, while start/end dates
    filter which Showing Life Gain events are displayed.
    """
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()

    needed = [
        "song_key", "chart_date", "position", "title", "artist",
        "derived_is_debut", "derived_is_reentry",
    ]
    work = chart[[c for c in needed if c in chart.columns]].copy()
    if work.empty:
        return pd.DataFrame()

    for col in ["position", "derived_is_debut", "derived_is_reentry"]:
        work[col] = pd.to_numeric(work[col], errors="coerce")
    work["derived_is_debut"] = work["derived_is_debut"].fillna(0).astype(int)
    work["derived_is_reentry"] = work["derived_is_reentry"].fillna(0).astype(int)
    work = work.sort_values(["song_key", "chart_date", "position", "title"]).reset_index(drop=True)

    rows: list[dict[str, object]] = []

    for song_key, group in work.groupby("song_key", sort=False):
        group = group.sort_values(["chart_date", "position", "title"]).reset_index(drop=True)
        if group.empty:
            continue

        debut_idx_list = group.index[group["derived_is_debut"].eq(1)].tolist()
        debut_idx = debut_idx_list[0] if debut_idx_list else 0
        debut_date = group.loc[debut_idx, "chart_date"]
        debut_position = int(group.loc[debut_idx, "position"])

        reentry_idx_list = group.index[group["derived_is_reentry"].eq(1)].tolist()
        first_reentry_idx = reentry_idx_list[0] if reentry_idx_list else None

        # A Showing Life Gain must occur before the song's first re-entry.
        initial_run_end = first_reentry_idx - 1 if first_reentry_idx is not None else len(group) - 1
        if initial_run_end < 5:
            continue
        initial_run = group.iloc[: initial_run_end + 1].copy()

        # At least five chart weeks following debut means the sixth chart
        # appearance or later.
        for idx in range(5, len(initial_run)):
            current = initial_run.iloc[idx]
            previous = initial_run.iloc[idx - 1]

            if not (
                pd.notna(previous["position"])
                and 31 <= float(previous["position"]) <= 40
                and pd.notna(current["position"])
                and 1 <= float(current["position"]) <= 10
            ):
                continue

            # Find the first collapse into #31-40 after the song has first
            # established itself above the bottom third. The best rank before
            # that collapse is the initial peak for this feat.
            collapse_idx = None
            had_above_bottom = False
            for j in range(idx + 1):
                pos_value = initial_run.iloc[j]["position"]
                if pd.isna(pos_value):
                    continue
                pos_value = float(pos_value)
                if pos_value <= 30:
                    had_above_bottom = True
                elif had_above_bottom and 31 <= pos_value <= 40:
                    collapse_idx = j
                    break

            if collapse_idx is None or collapse_idx <= 0:
                continue

            pre_collapse = initial_run.iloc[:collapse_idx]
            initial_peak = int(pre_collapse["position"].min())
            initial_peak_row = pre_collapse.loc[pre_collapse["position"].idxmin()]

            overall_peak = int(group["position"].min())
            ultimate_peak_dates = group.loc[group["position"].eq(overall_peak), "chart_date"].tolist()
            ultimate_peak_date = min(ultimate_peak_dates)
            event_window_dates = initial_run.iloc[idx : min(idx + 6, len(initial_run))]["chart_date"].tolist()
            ultimate_peak_within_5 = bool(set(ultimate_peak_dates).intersection(event_window_dates))

            showing_life_date = current["chart_date"]
            gain_before_or_during_ultimate_peak = showing_life_date <= ultimate_peak_date

            failures: list[str] = []
            if not 11 <= debut_position <= 40:
                failures.append("Debut outside #11–40")
            if not 6 <= initial_peak <= 24:
                failures.append("Initial peak outside #6–24")
            if not ultimate_peak_within_5:
                failures.append("Ultimate peak not within 5 weeks")
            if not gain_before_or_during_ultimate_peak:
                failures.append("Showing Life Gain occurs after ultimate peak")
            if start_date is not None and showing_life_date.date() < start_date:
                continue
            if end_date is not None and showing_life_date.date() > end_date:
                continue

            rows.append({
                "song_key": song_key,
                "song": str(current["title"]),
                "artist": str(current["artist"]),
                "debut_date": debut_date,
                "debut_position": debut_position,
                "initial_peak": initial_peak,
                "initial_peak_date": initial_peak_row["chart_date"],
                "collapse_date": initial_run.iloc[collapse_idx]["chart_date"],
                "collapse_position": int(initial_run.iloc[collapse_idx]["position"]),
                "showing_life_date": showing_life_date,
                "from_position": int(previous["position"]),
                "showing_life_position": int(current["position"]),
                "gain": int(previous["position"] - current["position"]),
                "weeks_after_debut": int(idx),
                "ultimate_peak": overall_peak,
                "ultimate_peak_date": ultimate_peak_date,
                "ultimate_peak_within_5": ultimate_peak_within_5,
                "gain_before_or_during_ultimate_peak": gain_before_or_during_ultimate_peak,
                "failures": "; ".join(failures) if failures else "",
                "fail_count": len(failures),
            })

    if not rows:
        return pd.DataFrame()

    return (
        pd.DataFrame(rows)
        .sort_values(["fail_count", "showing_life_date", "song", "artist"], ascending=[True, False, True, True])
        .reset_index(drop=True)
    )


def _momentum_debut_bonus(position: object) -> float:
    pos = _safe_int(position)
    if pos is None:
        return 0.0
    if pos == 1:
        return 30.0
    if pos <= 5:
        return 22.0
    if pos <= 10:
        return 16.0
    if pos <= 20:
        return 8.0
    return 3.0


def _momentum_reentry_bonus(position: object) -> float:
    pos = _safe_int(position)
    if pos is None:
        return 0.0
    if pos <= 10:
        return 12.0
    if pos <= 20:
        return 7.0
    return 3.0


def _momentum_hold_bonus(position: object, move: object) -> float:
    pos = _safe_int(position)
    try:
        mv = float(move)
    except Exception:
        return 0.0
    if pos is None or mv != 0:
        return 0.0
    if pos == 1:
        return 12.0
    if pos <= 3:
        return 8.0
    if pos <= 5:
        return 6.0
    if pos <= 10:
        return 4.0
    if pos <= 20:
        return 2.0
    return 0.0


def _momentum_drop_penalty(row: pd.Series) -> float:
    move = row.get("move")
    if move is None or pd.isna(move) or float(move) >= 0:
        return 0.0
    drop = abs(float(move))
    penalty = 2.0 if drop <= 3 else 5.0 if drop <= 7 else 10.0
    if bool(row.get("exited_top10_this_week", False)):
        penalty += 5.0
    if bool(row.get("has_prior_rank", False)) and row.get("last_week_position", 999) <= 5 and row.get("position", 999) > 5:
        penalty += 4.0
    return penalty


def _momentum_fatigue_penalty(row: pd.Series) -> float:
    weeks = _safe_int(row.get("weeks_on_chart")) or 0
    move = row.get("move")
    not_gaining = pd.isna(move) or float(move) <= 0
    if not not_gaining:
        return 0.0
    if weeks > 40:
        return 10.0
    if weeks > 30:
        return 6.0
    if weeks > 20:
        return 3.0
    return 0.0


def _momentum_chart_zone_weight(position: object) -> float:
    """Lower-chart gains get less movement credit until they convert into stronger chart rank."""
    pos = _safe_int(position)
    if pos is None:
        return 1.0
    if pos <= 10:
        return 1.0
    if pos <= 20:
        return 0.80
    if pos <= 30:
        return 0.55
    return 0.35


def _momentum_slow_burn_bonus_from_streak(gain_streak: object) -> float:
    streak = _safe_int(gain_streak) or 0
    if streak >= 4:
        return 8.0
    if streak == 3:
        return 5.0
    if streak == 2:
        return 3.0
    return 0.0


def _positive_streak(values: pd.Series) -> pd.Series:
    streaks: list[int] = []
    cur = 0
    for value in values.fillna(False).astype(bool):
        cur = cur + 1 if value else 0
        streaks.append(cur)
    return pd.Series(streaks, index=values.index)


def _momentum_type(row: pd.Series) -> str:
    pos = _safe_int(row.get("position")) or 999
    move = row.get("move")
    mv = 0.0 if move is None or pd.isna(move) else float(move)
    if bool(row.get("is_debut", False)):
        return "Debut Heat" if pos <= 20 else "New Arrival"
    if bool(row.get("is_reentry", False)):
        return "Rebound"
    if mv <= -8:
        return "Freefall"
    if mv < 0 and pos <= 10:
        return "Cooling Hit"
    if bool(row.get("is_hold", False)) and pos <= 10:
        return "Power Hold"
    if mv >= 5 and pos <= 10:
        return "Breakout"
    if mv > 0 and pos <= 5:
        return "Peak Threat"
    if mv > 0:
        return "Building"
    if bool(row.get("is_hold", False)):
        return "Holding"
    if mv < 0:
        return "Sliding"
    return "Stable"


def _merge_markers(base_marker: object, awards: list[str]) -> str:
    parts: list[str] = []
    marker_text = "" if base_marker is None or pd.isna(base_marker) else str(base_marker).strip()
    if marker_text and marker_text != "—":
        for part in re.split(r"\s*;\s*", marker_text):
            part = part.strip()
            if part and part not in parts:
                parts.append(part)
    for award in ["MOMENTUM IMPACT", "GREATEST GAINER"]:
        if award in awards and award not in parts:
            parts.append(award)
    return "; ".join(parts)


def _add_momentum_columns(chart: pd.DataFrame) -> pd.DataFrame:
    if chart.empty:
        return chart
    df = chart.copy().sort_values(["song_key", "chart_date", "position", "entry_id"]).reset_index(drop=True)
    df["position_score"] = ((41 - pd.to_numeric(df["position"], errors="coerce")) / 40 * 100).clip(lower=0)
    df["movement_raw"] = pd.to_numeric(df.get("move"), errors="coerce").fillna(0.0)
    df["movement_clamped"] = df["movement_raw"].clip(-15, 15)
    df["chart_zone_movement_weight"] = df["position"].map(_momentum_chart_zone_weight)
    # Apply the chart-zone movement weight only to positive movement. Lower-chart surges still count,
    # but they no longer overwhelm stronger Top 20 / Top 10 momentum before they prove staying power.
    df["movement_weighted"] = df["movement_clamped"].where(
        df["movement_clamped"] <= 0,
        df["movement_clamped"] * df["chart_zone_movement_weight"],
    )
    df["trend_raw"] = (
        df.groupby("song_key", dropna=False)["movement_raw"]
        .transform(lambda s: s.rolling(3, min_periods=1).mean())
        .fillna(0.0)
    )
    df["trend_clamped"] = df["trend_raw"].clip(-10, 10)

    # Slow Burn Bonus: only for songs whose current run began as a debut, not re-entries.
    # It does not activate until week 3+ of the run, and only after at least two straight post-debut gains.
    run_start = df["is_debut"].fillna(False) | df["is_reentry"].fillna(False)
    first_in_song = df.groupby("song_key", dropna=False).cumcount().eq(0)
    run_start = run_start | first_in_song
    df["momentum_run_id"] = run_start.groupby(df["song_key"], dropna=False).cumsum()
    run_group = ["song_key", "momentum_run_id"]
    df["momentum_run_week"] = df.groupby(run_group, dropna=False).cumcount() + 1
    df["momentum_run_debut_position"] = df.groupby(run_group, dropna=False)["position"].transform("first")
    df["momentum_run_began_as_debut"] = df.groupby(run_group, dropna=False)["is_debut"].transform("first").fillna(False).astype(bool)
    df["momentum_run_best_position_so_far"] = df.groupby(run_group, dropna=False)["position"].cummin()
    df["momentum_gain_streak"] = (
        df.groupby(run_group, dropna=False)["is_up"]
        .transform(_positive_streak)
        .fillna(0)
        .astype(int)
    )
    slow_burn_eligible = (
        df["momentum_run_began_as_debut"]
        & ~df["is_reentry"].fillna(False)
        & df["momentum_run_debut_position"].ge(30)
        & df["momentum_run_week"].ge(3)
        & df["momentum_gain_streak"].ge(2)
        & df["position"].le(df["momentum_run_best_position_so_far"] + 2)
    )
    df["slow_burn_bonus"] = 0.0
    df.loc[slow_burn_eligible, "slow_burn_bonus"] = df.loc[slow_burn_eligible, "momentum_gain_streak"].map(_momentum_slow_burn_bonus_from_streak)

    df["debut_reentry_bonus"] = 0.0
    df.loc[df["is_debut"], "debut_reentry_bonus"] = df.loc[df["is_debut"], "position"].map(_momentum_debut_bonus)
    df.loc[df["is_reentry"], "debut_reentry_bonus"] = df.loc[df["is_reentry"], "position"].map(_momentum_reentry_bonus)

    # #1 Debut Context Bonus: small extra credit for #1 debuts with added weekly/historical context.
    df["num1_debut_only_top10_debut_bonus"] = 0.0
    df["num1_debut_artist_first_num1_bonus"] = 0.0
    df["num1_debut_displacement_bonus"] = 0.0
    is_num1_debut = df["is_debut"].fillna(False) & pd.to_numeric(df["position"], errors="coerce").eq(1)

    top10_debut_counts = (
        df.loc[df["is_debut"].fillna(False) & pd.to_numeric(df["position"], errors="coerce").le(10)]
        .groupby("chart_date", dropna=False)["entry_id"]
        .transform("count")
    )
    df["top10_debut_count_this_week"] = 0
    if not top10_debut_counts.empty:
        df.loc[df["is_debut"].fillna(False) & pd.to_numeric(df["position"], errors="coerce").le(10), "top10_debut_count_this_week"] = top10_debut_counts
    df["top10_debut_count_this_week"] = (
        df.groupby("chart_date", dropna=False)["top10_debut_count_this_week"].transform("max").fillna(0).astype(int)
    )
    df.loc[is_num1_debut & df["top10_debut_count_this_week"].eq(1), "num1_debut_only_top10_debut_bonus"] = 3.0

    artist_ordered = df.sort_values(["artist_key", "chart_date", "position", "entry_id"]).copy()
    artist_ordered["prior_artist_num1_count"] = (
        artist_ordered.groupby("artist_key", dropna=False)["num1_flag"].cumsum()
        - artist_ordered["num1_flag"].astype(int)
    )
    df["prior_artist_num1_count"] = artist_ordered.sort_index()["prior_artist_num1_count"]
    df.loc[is_num1_debut & df["prior_artist_num1_count"].eq(0), "num1_debut_artist_first_num1_bonus"] = 5.0

    num1_weeks = (
        df.loc[pd.to_numeric(df["position"], errors="coerce").eq(1), ["chart_date", "song_key", "entry_id"]]
        .sort_values(["chart_date", "entry_id"])
        .drop_duplicates(subset=["chart_date"], keep="first")
        .copy()
    )
    prev_num1_streak_by_date: dict[pd.Timestamp, int] = {}
    prev_song = None
    current_streak = 0
    for row in num1_weeks.itertuples(index=False):
        chart_dt = row.chart_date
        prev_num1_streak_by_date[chart_dt] = current_streak
        if row.song_key == prev_song:
            current_streak += 1
        else:
            current_streak = 1
            prev_song = row.song_key
    df["previous_num1_reign_weeks"] = df["chart_date"].map(prev_num1_streak_by_date).fillna(0).astype(int)
    df.loc[is_num1_debut & df["previous_num1_reign_weeks"].between(3, 4), "num1_debut_displacement_bonus"] = 3.0
    df.loc[is_num1_debut & df["previous_num1_reign_weeks"].ge(5), "num1_debut_displacement_bonus"] = 6.0
    df["num1_debut_context_bonus"] = (
        df["num1_debut_only_top10_debut_bonus"]
        + df["num1_debut_artist_first_num1_bonus"]
        + df["num1_debut_displacement_bonus"]
    )

    df["hold_bonus"] = df.apply(lambda r: _momentum_hold_bonus(r.get("position"), r.get("move")), axis=1)
    df["drop_penalty"] = df.apply(_momentum_drop_penalty, axis=1)
    df["fatigue_penalty"] = df.apply(_momentum_fatigue_penalty, axis=1)
    df["raw_momentum_index_unclipped"] = (
        0.45 * df["position_score"]
        + 2.0 * df["movement_weighted"]
        + 1.5 * df["trend_clamped"]
        + df["debut_reentry_bonus"]
        + df["num1_debut_context_bonus"]
        + df["hold_bonus"]
        + df["slow_burn_bonus"]
        - df["drop_penalty"]
        - df["fatigue_penalty"]
    ).round(2)
    # Keep the existing weekly Momentum Index behavior clipped at zero, while
    # preserving the unclipped diagnostic score for cumulative/net momentum views.
    df["raw_momentum_index"] = df["raw_momentum_index_unclipped"].clip(lower=0).round(2)
    df["momentum_type"] = df.apply(_momentum_type, axis=1)

    df = df.sort_values(["song_key", "chart_date", "position", "entry_id"]).reset_index(drop=True)
    df["last_raw_momentum_index"] = df.groupby("song_key", dropna=False)["raw_momentum_index"].shift(1)
    df["last_momentum_chart_date"] = df.groupby("song_key", dropna=False)["chart_date"].shift(1)

    ordered_dates = sorted(pd.to_datetime(df["chart_date"].dropna().unique()))
    prev_date_map = {ordered_dates[i]: ordered_dates[i - 1] for i in range(1, len(ordered_dates))}
    df["previous_available_chart_date"] = df["chart_date"].map(prev_date_map)
    df["raw_momentum_change"] = (df["raw_momentum_index"] - df["last_raw_momentum_index"]).round(2)
    df["raw_momentum_pct_gain"] = (df["raw_momentum_change"] / df["last_raw_momentum_index"] * 100).round(1)
    df.loc[df["last_raw_momentum_index"].isna() | (df["last_raw_momentum_index"] <= 0), "raw_momentum_pct_gain"] = pd.NA
    df["greatest_gainer_eligible"] = (
        df["last_raw_momentum_index"].ge(10)
        & df["raw_momentum_index"].gt(df["last_raw_momentum_index"])
        & df["raw_momentum_change"].ge(10)
        & df["position"].le(25)
        & (pd.to_datetime(df["last_momentum_chart_date"]) == pd.to_datetime(df["previous_available_chart_date"]))
    )

    df["momentum_award"] = ""
    for chart_date, week in df.groupby("chart_date", sort=False):
        if week.empty:
            continue
        impact_idx = week.sort_values(["raw_momentum_index", "position"], ascending=[False, True]).index[0]
        df.loc[impact_idx, "momentum_award"] = _merge_markers(df.loc[impact_idx, "momentum_award"], ["MOMENTUM IMPACT"])
        eligible = week.loc[week["greatest_gainer_eligible"].fillna(False)].copy()
        if not eligible.empty:
            gainer_idx = eligible.sort_values(
                ["raw_momentum_pct_gain", "raw_momentum_change", "position"],
                ascending=[False, False, True],
            ).index[0]
            df.loc[gainer_idx, "momentum_award"] = _merge_markers(df.loc[gainer_idx, "momentum_award"], ["GREATEST GAINER"])

    df["derived_marker_with_momentum"] = df.apply(
        lambda r: _merge_markers(r.get("derived_marker"), [p.strip() for p in str(r.get("momentum_award", "")).split(";") if p.strip()]),
        axis=1,
    )

    max_by_week = df.groupby("chart_date")["raw_momentum_index"].transform("max")
    df["normalized_momentum_index"] = (df["raw_momentum_index"] / max_by_week.replace(0, pd.NA) * 100).round(1)
    return df.sort_values(["chart_date", "position", "entry_id"]).reset_index(drop=True)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_momentum_index_base() -> pd.DataFrame:
    return _add_momentum_columns(load_analytics_base())


def _attach_momentum_awards_to_chart_df(df: pd.DataFrame, chart_date: str) -> pd.DataFrame:
    if df.empty or "entry_id" not in df.columns:
        return df
    momentum = load_momentum_index_base()
    if momentum.empty:
        return df
    week = momentum.loc[momentum["chart_date"].dt.strftime("%Y-%m-%d") == chart_date, [
        "entry_id",
        "raw_momentum_index",
        "normalized_momentum_index",
        "last_raw_momentum_index",
        "raw_momentum_change",
        "raw_momentum_pct_gain",
        "momentum_type",
        "momentum_award",
        "derived_marker_with_momentum",
    ]].copy()
    if week.empty:
        return df
    out = df.merge(week, on="entry_id", how="left")
    if "derived_marker_with_momentum" in out.columns:
        out["derived_marker"] = out["derived_marker_with_momentum"].where(
            out["derived_marker_with_momentum"].notna(),
            out["derived_marker"],
        )
    return out



def _momentum_display_table(df: pd.DataFrame, sort_by_momentum: bool = True) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    out = df.copy()
    if sort_by_momentum:
        out = out.sort_values(["raw_momentum_index", "position"], ascending=[False, True])
    out = out.reset_index(drop=True)
    out.insert(0, "momentum_rank", range(1, len(out) + 1))
    out = out[[c for c in [
        "momentum_rank", "title", "artist", "derived_marker_with_momentum", "position",
        "last_week_position", "move", "weeks_on_chart", "raw_momentum_index",
        "normalized_momentum_index", "last_raw_momentum_index", "raw_momentum_change",
        "raw_momentum_pct_gain", "momentum_type",
    ] if c in out.columns]].copy()
    rename = {
        "momentum_rank": "Momentum Rank",
        "position": "Chart Rank",
        "title": "Song",
        "artist": "Artist",
        "derived_marker_with_momentum": "Marker",
        "last_week_position": "Last Week",
        "move": "Movement",
        "weeks_on_chart": "Weeks",
        "raw_momentum_index": "Raw Momentum Index",
        "normalized_momentum_index": "Normalized Index",
        "last_raw_momentum_index": "Last Raw Index",
        "raw_momentum_change": "Raw Change",
        "raw_momentum_pct_gain": "% Gain",
        "momentum_type": "Momentum Type",
    }
    out = out.rename(columns=rename)
    if "Movement" in out.columns:
        out["Movement"] = out["Movement"].apply(_format_movement)
    if "% Gain" in out.columns:
        out["% Gain"] = out["% Gain"].map(lambda v: "—" if pd.isna(v) else f"{float(v):+.1f}%")
    for col in ["Raw Momentum Index", "Normalized Index", "Last Raw Index", "Raw Change"]:
        if col in out.columns:
            out[col] = out[col].map(lambda v: "—" if pd.isna(v) else f"{float(v):.1f}")
    return out


def _momentum_num1_songs_display_table(df: pd.DataFrame, earliest_to_latest: bool = False) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    out = df.copy().sort_values(
        ["chart_date", "raw_momentum_index", "position", "title"],
        ascending=[earliest_to_latest, False, True, True],
    ).reset_index(drop=True)
    out = out[[c for c in [
        "chart_date", "title", "artist", "raw_momentum_index",
        "raw_momentum_change", "raw_momentum_pct_gain",
    ] if c in out.columns]].copy()
    rename = {
        "chart_date": "Chart Date",
        "title": "Song",
        "artist": "Artist",
        "raw_momentum_index": "Raw Momentum Score",
        "raw_momentum_change": "Raw Change",
        "raw_momentum_pct_gain": "% Change",
    }
    out = out.rename(columns=rename)
    if "Chart Date" in out.columns:
        out["Chart Date"] = pd.to_datetime(out["Chart Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    if "% Change" in out.columns:
        out["% Change"] = out["% Change"].map(lambda v: "—" if pd.isna(v) else f"{float(v):+.1f}%")
    if "Raw Momentum Score" in out.columns:
        out["Raw Momentum Score"] = out["Raw Momentum Score"].map(lambda v: "—" if pd.isna(v) else f"{float(v):.1f}")
    if "Raw Change" in out.columns:
        out["Raw Change"] = out["Raw Change"].map(lambda v: "—" if pd.isna(v) else f"{float(v):+.1f}")
    return out


def _momentum_raw_points_display_table(df: pd.DataFrame) -> pd.DataFrame:
    """Display the selected week's raw Momentum Index inputs, including the unclipped formula score."""
    if df.empty:
        return pd.DataFrame()
    out = df.copy().sort_values(["raw_momentum_index", "position", "title"], ascending=[False, True, True]).reset_index(drop=True)
    out.insert(0, "momentum_rank", range(1, len(out) + 1))

    def _numeric_series(col: str, default: float = 0.0) -> pd.Series:
        """Return a numeric Series aligned to out, even when an optional column is missing."""
        if col in out.columns:
            return pd.to_numeric(out[col], errors="coerce").fillna(default)
        return pd.Series(default, index=out.index, dtype="float64")

    # Be tolerant of cached/older Momentum frames that may not yet include the new
    # weighted-movement columns. This keeps the raw expander from crashing while
    # still showing the best available diagnostic values.
    if "chart_zone_movement_weight" not in out.columns:
        out["chart_zone_movement_weight"] = out.get("position", pd.Series(index=out.index)).map(_momentum_chart_zone_weight)
    if "movement_weighted" not in out.columns:
        movement_clamped = _numeric_series("movement_clamped")
        zone_weight = _numeric_series("chart_zone_movement_weight", default=1.0)
        out["movement_weighted"] = movement_clamped.where(movement_clamped <= 0, movement_clamped * zone_weight)
    if "slow_burn_bonus" not in out.columns:
        out["slow_burn_bonus"] = 0.0
    for col in [
        "num1_debut_only_top10_debut_bonus",
        "num1_debut_artist_first_num1_bonus",
        "num1_debut_displacement_bonus",
        "num1_debut_context_bonus",
    ]:
        if col not in out.columns:
            out[col] = 0.0

    out["raw_momentum_index_unclipped"] = (
        0.45 * _numeric_series("position_score")
        + 2.0 * _numeric_series("movement_weighted")
        + 1.5 * _numeric_series("trend_clamped")
        + _numeric_series("debut_reentry_bonus")
        + _numeric_series("num1_debut_context_bonus")
        + _numeric_series("hold_bonus")
        + _numeric_series("slow_burn_bonus")
        - _numeric_series("drop_penalty")
        - _numeric_series("fatigue_penalty")
    ).round(2)
    out = out[[c for c in [
        "momentum_rank",
        "title",
        "artist",
        "position_score",
        "movement_clamped",
        "chart_zone_movement_weight",
        "movement_weighted",
        "trend_clamped",
        "debut_reentry_bonus",
        "num1_debut_only_top10_debut_bonus",
        "num1_debut_artist_first_num1_bonus",
        "num1_debut_displacement_bonus",
        "num1_debut_context_bonus",
        "hold_bonus",
        "slow_burn_bonus",
        "drop_penalty",
        "fatigue_penalty",
        "raw_momentum_index_unclipped",
    ] if c in out.columns]].copy()
    rename = {
        "momentum_rank": "Momentum Rank",
        "title": "Song",
        "artist": "Artist",
        "position_score": "Raw Position Score",
        "movement_clamped": "Raw Clamped Movement",
        "chart_zone_movement_weight": "Raw Chart-Zone Movement Weight",
        "movement_weighted": "Raw Weighted Movement",
        "trend_clamped": "Raw Clamped Recent Trend",
        "debut_reentry_bonus": "Raw Debut/Re-Entry bonus",
        "num1_debut_only_top10_debut_bonus": "Raw #1 Debut Only Top 10 Debut Bonus",
        "num1_debut_artist_first_num1_bonus": "Raw #1 Debut Artist First #1 Bonus",
        "num1_debut_displacement_bonus": "Raw #1 Debut Displacement Bonus",
        "num1_debut_context_bonus": "Raw #1 Debut Context Bonus",
        "hold_bonus": "Raw Hold Bonus",
        "slow_burn_bonus": "Raw Slow Burn Bonus",
        "drop_penalty": "Raw Drop Penalty",
        "fatigue_penalty": "Raw Fatigue Penalty",
        "raw_momentum_index_unclipped": "Raw Momentum Index Score",
    }
    out = out.rename(columns=rename)
    numeric_cols = [
        "Raw Position Score",
        "Raw Clamped Movement",
        "Raw Chart-Zone Movement Weight",
        "Raw Weighted Movement",
        "Raw Clamped Recent Trend",
        "Raw Debut/Re-Entry bonus",
        "Raw #1 Debut Only Top 10 Debut Bonus",
        "Raw #1 Debut Artist First #1 Bonus",
        "Raw #1 Debut Displacement Bonus",
        "Raw #1 Debut Context Bonus",
        "Raw Hold Bonus",
        "Raw Slow Burn Bonus",
        "Raw Drop Penalty",
        "Raw Fatigue Penalty",
        "Raw Momentum Index Score",
    ]
    for col in numeric_cols:
        if col in out.columns:
            # Keep these as numeric values so Streamlit sorts negative scores correctly.
            # Formatting them as strings makes the column sort lexicographically.
            out[col] = pd.to_numeric(out[col], errors="coerce").round(1)
    return out


def _recompute_unclipped_raw_momentum(work: pd.DataFrame) -> pd.Series:
    """Rebuild the unclipped Raw MI score from the scoring inputs.

    This prevents Cumulative Momentum from silently falling back to the clipped
    weekly raw_momentum_index when Streamlit is holding an older cached
    load_momentum_index_base() frame.
    """
    def _numeric_series(col: str, default: float = 0.0) -> pd.Series:
        if col in work.columns:
            return pd.to_numeric(work[col], errors="coerce").fillna(default)
        return pd.Series(default, index=work.index, dtype="float64")

    if "movement_weighted" in work.columns:
        weighted_move = _numeric_series("movement_weighted")
    else:
        movement_clamped = _numeric_series("movement_clamped")
        if "chart_zone_movement_weight" in work.columns:
            zone_weight = _numeric_series("chart_zone_movement_weight", default=1.0)
        else:
            zone_weight = work.get("position", pd.Series(index=work.index)).map(_momentum_chart_zone_weight).fillna(1.0)
        weighted_move = movement_clamped.where(movement_clamped <= 0, movement_clamped * zone_weight)

    return (
        0.45 * _numeric_series("position_score")
        + 2.0 * weighted_move
        + 1.5 * _numeric_series("trend_clamped")
        + _numeric_series("debut_reentry_bonus")
        + _numeric_series("num1_debut_context_bonus")
        + _numeric_series("hold_bonus")
        + _numeric_series("slow_burn_bonus")
        - _numeric_series("drop_penalty")
        - _numeric_series("fatigue_penalty")
    ).round(2)


def _momentum_cumulative_table(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate song-level Cumulative Momentum Index from unclipped raw scores."""
    if df.empty:
        return pd.DataFrame()
    work = df.copy()
    # Always rebuild this from the raw scoring inputs for this view. That avoids
    # stale Streamlit cache frames falling back to clipped raw_momentum_index,
    # which would make Low Raw and -Wks incorrectly show 0.
    work["raw_momentum_index_unclipped"] = _recompute_unclipped_raw_momentum(work)
    work["raw_momentum_index_unclipped"] = pd.to_numeric(work["raw_momentum_index_unclipped"], errors="coerce").fillna(0.0)
    work["position"] = pd.to_numeric(work.get("position"), errors="coerce")
    work["chart_date"] = pd.to_datetime(work["chart_date"], errors="coerce")
    work["positive_momentum_week"] = work["raw_momentum_index_unclipped"] > 0
    work["negative_momentum_week"] = work["raw_momentum_index_unclipped"] < 0
    work["momentum_impact_week"] = work.get("momentum_award", "").astype(str).str.contains("MOMENTUM IMPACT", na=False)
    work["greatest_gainer_week"] = work.get("momentum_award", "").astype(str).str.contains("GREATEST GAINER", na=False)

    grouped = (
        work.groupby("song_key", dropna=False)
        .agg(
            Song=("title", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            Artist=("artist", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            **{
                "Cumulative Momentum Index": ("raw_momentum_index_unclipped", "sum"),
                "Weeks Counted": ("entry_id", "nunique"),
                "Avg Momentum": ("raw_momentum_index_unclipped", "mean"),
                "Peak Raw Momentum": ("raw_momentum_index_unclipped", "max"),
                "Lowest Raw Momentum": ("raw_momentum_index_unclipped", "min"),
                "Positive Weeks": ("positive_momentum_week", "sum"),
                "Negative Weeks": ("negative_momentum_week", "sum"),
                "Momentum Impact Weeks": ("momentum_impact_week", "sum"),
                "Greatest Gainer Weeks": ("greatest_gainer_week", "sum"),
                "Peak Position": ("position", "min"),
                "First Week": ("chart_date", "min"),
                "Last Week": ("chart_date", "max"),
            },
        )
        .reset_index(drop=True)
    )
    grouped = grouped.sort_values(
        ["Cumulative Momentum Index", "Peak Raw Momentum", "Peak Position", "Last Week", "Song"],
        ascending=[False, False, True, False, True],
    ).reset_index(drop=True)
    grouped.insert(0, "Rank", range(1, len(grouped) + 1))
    numeric_cols = [
        "Cumulative Momentum Index",
        "Avg Momentum",
        "Peak Raw Momentum",
        "Lowest Raw Momentum",
    ]
    for col in numeric_cols:
        grouped[col] = pd.to_numeric(grouped[col], errors="coerce").round(1)
    for col in ["Weeks Counted", "Positive Weeks", "Negative Weeks", "Momentum Impact Weeks", "Greatest Gainer Weeks", "Peak Position"]:
        grouped[col] = pd.to_numeric(grouped[col], errors="coerce").fillna(0).astype(int)
    return grouped


def _render_cumulative_momentum_view(momentum: pd.DataFrame) -> None:
    st.markdown("**Cumulative Momentum**")
    st.caption(
        "Cumulative Momentum Index sums each song's unclipped Raw Momentum Index Score "
        "from the Weekly Momentum raw data points, including negative weeks."
    )

    work = momentum.copy()
    work["chart_date"] = pd.to_datetime(work["chart_date"], errors="coerce")
    work = work.dropna(subset=["chart_date"]).copy()
    work["year"] = work["chart_date"].dt.year

    st.markdown("**View controls**")
    scope_mode = st.radio(
        "Cumulative view",
        ["By chart date", "By year"],
        horizontal=True,
        index=0,
        key="momentum_cumulative_scope_mode",
        help="By chart date shows the running cumulative leaderboard through the selected chart week. By year limits the totals to a selected calendar year or all years.",
    )

    if scope_mode == "By chart date":
        chart_date_options = sorted(work["chart_date"].dt.strftime("%Y-%m-%d").dropna().unique(), reverse=True)
        controls = st.columns([1.25, 1.0, 1.2, 1.0])
        selected_chart_date = controls[0].selectbox(
            "Chart date",
            chart_date_options,
            key="momentum_cumulative_chart_date",
        )
        min_weeks = controls[1].slider("Minimum weeks", 1, 52, 1, 1, key="momentum_cumulative_min_weeks_chart_date")
        peak_filter = controls[2].selectbox(
            "Peak filter",
            ["All", "#1", "Top 5", "Top 10", "Top 20", "Never #1", "Never Top 10"],
            key="momentum_cumulative_peak_filter_chart_date",
        )
        rows = controls[3].slider("Rows", 10, 200, 50, 10, key="momentum_cumulative_rows_chart_date")
        selected_ts = pd.to_datetime(selected_chart_date)
        work = work.loc[work["chart_date"].le(selected_ts)].copy()
        st.caption(f"Showing cumulative totals through {selected_chart_date}.")
    else:
        year_options = ["All years"] + [str(y) for y in sorted(work["year"].dropna().astype(int).unique(), reverse=True)]
        controls = st.columns([1.1, 1.0, 1.2, 1.0])
        selected_year = controls[0].selectbox("Year", year_options, key="momentum_cumulative_year")
        min_weeks = controls[1].slider("Minimum weeks", 1, 52, 1, 1, key="momentum_cumulative_min_weeks_year")
        peak_filter = controls[2].selectbox(
            "Peak filter",
            ["All", "#1", "Top 5", "Top 10", "Top 20", "Never #1", "Never Top 10"],
            key="momentum_cumulative_peak_filter_year",
        )
        rows = controls[3].slider("Rows", 10, 200, 50, 10, key="momentum_cumulative_rows_year")
        if selected_year != "All years":
            work = work.loc[work["year"].eq(int(selected_year))].copy()
        st.caption(
            "Showing cumulative totals within "
            + ("all chart years." if selected_year == "All years" else f"{selected_year}.")
        )

    if work.empty:
        st.info("No momentum rows are available for this selection.")
        return

    table = _momentum_cumulative_table(work)
    if table.empty:
        st.info("No cumulative momentum rows are available for this selection.")
        return
    table = table.loc[table["Weeks Counted"].ge(min_weeks)].copy()
    if peak_filter == "#1":
        table = table.loc[table["Peak Position"].eq(1)].copy()
    elif peak_filter == "Top 5":
        table = table.loc[table["Peak Position"].le(5)].copy()
    elif peak_filter == "Top 10":
        table = table.loc[table["Peak Position"].le(10)].copy()
    elif peak_filter == "Top 20":
        table = table.loc[table["Peak Position"].le(20)].copy()
    elif peak_filter == "Never #1":
        table = table.loc[table["Peak Position"].gt(1)].copy()
    elif peak_filter == "Never Top 10":
        table = table.loc[table["Peak Position"].gt(10)].copy()

    if table.empty:
        st.info("No cumulative momentum rows match these filters.")
        return

    table = table.sort_values(
        ["Cumulative Momentum Index", "Peak Raw Momentum", "Peak Position", "Last Week", "Song"],
        ascending=[False, False, True, False, True],
    ).reset_index(drop=True)
    table["Rank"] = range(1, len(table) + 1)
    st.caption(f"Showing {min(len(table), rows):,} of {len(table):,} cumulative song row(s).")
    _display_df(table.head(rows))


def render_momentum_index_tab() -> None:
    st.subheader("Momentum Index")
    st.caption("Measures weekly chart energy from rank strength, movement, recent trend, debut/re-entry status, strong holds, and cooling/fatigue penalties. Momentum Impact uses the highest raw score; Greatest Gainer uses the largest percentage gain in raw score from the previous available chart week.")

    with st.expander("Momentum Index explanations and calculations", expanded=False):
        st.markdown(
            """
**Raw Momentum Index** is the internal score used for Momentum awards. **Normalized Index** is only a display score that scales the week leader to 100.

**Main formula**

```text
Raw Momentum Index =
    0.45 × Position Score
  + 2.00 × Weighted Movement
  + 1.50 × Clamped Recent Trend
  + Debut/Re-entry Bonus
  + #1 Debut Context Bonus
  + Hold Bonus
  + Slow Burn Bonus
  - Drop Penalty
  - Fatigue Penalty
```

**Position Score**

```text
Position Score = ((41 - chart position) / 40) × 100
```

So #1 starts at 100.0, #10 starts at 77.5, #20 starts at 52.5, and #40 starts at 2.5 before bonuses/penalties.

**Movement and trend**

```text
Movement = last week position - current position
Clamped Movement = Movement capped from -15 to +15
Weighted Movement = Clamped Movement × Chart-Zone Movement Weight for positive moves
Recent Trend = 3-appearance rolling average of movement
Clamped Recent Trend = Recent Trend capped from -10 to +10
```

Positive movement means a song climbed. Negative movement means it fell. Debuts and re-entries do not have normal prior-rank movement, so their movement contribution starts at 0. The chart-zone weight applies only to positive movement, so lower-chart surges still count but receive less credit until they convert into stronger chart position.

**Chart-Zone Movement Weight**

| Current rank after gain | Weight |
|---:|---:|
| #1-#10 | 1.00 |
| #11-#20 | 0.80 |
| #21-#30 | 0.55 |
| #31-#40 | 0.35 |

**Debut bonus**

| Debut rank | Bonus |
|---:|---:|
| #1 | +30 |
| Top 5 | +22 |
| Top 10 | +16 |
| Top 20 | +8 |
| #21-#40 | +3 |

**#1 Debut Context Bonus**

Applies only when a song debuts at #1.

| #1 debut context | Bonus |
|---|---:|
| Only Top 10 debut that week | +3 |
| Artist's first #1 song | +5 |
| Replaces a song that had been #1 for 3-4 weeks | +3 |
| Replaces a song that had been #1 for 5+ weeks | +6 |

These bonuses stack, so a #1 debut can rise above the standard 75-point baseline when the weekly or historical context is stronger.

**Re-entry bonus**

| Re-entry rank | Bonus |
|---:|---:|
| Top 10 | +12 |
| Top 20 | +7 |
| #21-#40 | +3 |

**Hold bonus**

Only applies when a song holds the same position.

| Hold rank | Bonus |
|---:|---:|
| #1 | +12 |
| Top 3 | +8 |
| Top 5 | +6 |
| Top 10 | +4 |
| Top 20 | +2 |

**Slow Burn Bonus**

Applies only to songs whose current run began as a debut. Re-entries are excluded. The bonus does not activate until week 3 or later of the run, requires a debut at #30 or lower, at least two straight post-debut gains, and the current rank must be at or near the run's best rank so far.

| Current gain streak | Bonus |
|---:|---:|
| 2 straight gains | +3 |
| 3 straight gains | +5 |
| 4+ straight gains | +8 |

**Drop penalty**

| Drop size | Penalty |
|---:|---:|
| 1-3 positions | -2 |
| 4-7 positions | -5 |
| 8+ positions | -10 |

Extra penalties apply when a song drops out of the Top 10 or falls from the Top 5.

**Fatigue penalty**

Applies only when a longer-running song is not gaining.

| Weeks on chart | Penalty |
|---:|---:|
| 21-30 | -3 |
| 31-40 | -6 |
| 41+ | -10 |

**Awards**

- **Momentum Impact** goes to the song with the highest current-week Raw Momentum Index.
- **Greatest Gainer** goes to the eligible song with the highest positive percentage gain in Raw Momentum Index from the previous available chart week.
- Greatest Gainer requires the song to appear on both adjacent available chart weeks, have a previous raw score of at least 10, gain at least 10 raw points, and land at #25 or better.

**Normalized Index**

```text
Normalized Index = (Raw Momentum Index / highest Raw Momentum Index that week) × 100
```

This makes each week easier to scan, but awards are based on the raw score.
"""
        )

    momentum = load_momentum_index_base()
    if momentum.empty:
        st.info("No momentum rows are available.")
        return

    view = st.radio(
        "Momentum view",
        ["Weekly Momentum", "#1 Songs", "Cumulative Momentum", "Song Momentum History"],
        horizontal=True,
        key="momentum_view",
    )

    if view == "Weekly Momentum":
        dates = [d.strftime("%Y-%m-%d") for d in sorted(momentum["chart_date"].dropna().unique(), reverse=True)]
        selected_date = st.selectbox("Chart week", dates, index=0, key="momentum_chart_week")
        week = momentum.loc[momentum["chart_date"].dt.strftime("%Y-%m-%d") == selected_date].copy()
        if week.empty:
            st.info("No momentum rows are available for this week.")
            return

        impact = week.loc[week["momentum_award"].astype(str).str.contains("MOMENTUM IMPACT", na=False)].head(1)
        gainer = week.loc[week["momentum_award"].astype(str).str.contains("GREATEST GAINER", na=False)].head(1)
        cols = st.columns(2)
        if not impact.empty:
            r = impact.iloc[0]
            cols[0].metric("Momentum Impact", _song_artist_label_from_row({"song": r["title"], "artist": r["artist"]}), f"Raw {r['raw_momentum_index']:.1f}")
        else:
            cols[0].metric("Momentum Impact", "—")
        if not gainer.empty:
            r = gainer.iloc[0]
            pct = r.get("raw_momentum_pct_gain")
            delta = "" if pd.isna(pct) else f"{float(pct):+.1f}%"
            cols[1].metric("Greatest Gainer", _song_artist_label_from_row({"song": r["title"], "artist": r["artist"]}), delta)
        else:
            cols[1].metric("Greatest Gainer", "—")

        rows = st.slider("Rows", 10, 40, 40, 5, key="momentum_rows_weekly")
        st.markdown("**Weekly Momentum ranking**")
        _display_df(_momentum_display_table(week).head(rows))

        with st.expander("Weekly Momentum raw data points", expanded=False):
            st.caption("Raw scoring inputs for the selected chart week. The Raw Momentum Index Score shown here is the unclipped formula result, so it can go below zero for diagnostic purposes.")
            _display_df(_momentum_raw_points_display_table(week))
        return

    if view == "#1 Songs":
        st.markdown("**#1 Songs**")
        st.caption("Songs with the highest raw Momentum Index score for each chart week.")
        leaders = (
            momentum.sort_values(["chart_date", "raw_momentum_index", "position", "title"], ascending=[True, False, True, True])
            .drop_duplicates(subset=["chart_date"], keep="first")
            .copy()
        )
        if leaders.empty:
            st.info("No Momentum Index #1 song rows are available.")
            return
        leaders["year"] = leaders["chart_date"].dt.year
        year_options = ["All years"] + [str(y) for y in sorted(leaders["year"].dropna().astype(int).unique(), reverse=True)]
        selected_year = st.selectbox("Year", year_options, key="momentum_num1_year")
        earliest_to_latest = selected_year != "All years"
        if selected_year != "All years":
            leaders = leaders.loc[leaders["year"].eq(int(selected_year))].copy()
        st.caption(f"Showing {len(leaders):,} weekly Momentum Index #1 song row(s).")
        _display_df(_momentum_num1_songs_display_table(leaders, earliest_to_latest=earliest_to_latest))
        return

    if view == "Cumulative Momentum":
        _render_cumulative_momentum_view(momentum)
        return

    st.markdown("**Song Momentum History**")
    term = st.text_input("Search song or artist", key="momentum_song_search")
    if not term.strip():
        st.info("Search for a song or artist to view its momentum history.")
        return
    matches = canonical_song_matches(term.strip(), limit=100)
    if matches.empty:
        st.info("No canonical song matches found.")
        return
    options = {
        f"{r.canonical_title} — {r.canonical_artist} ({int(r.chart_weeks)} weeks)": int(r.canonical_song_id)
        for r in matches.itertuples(index=False)
    }
    selected_label = st.selectbox("Canonical song", list(options.keys()), key="momentum_song_select")
    selected_id = options[selected_label]
    hist = momentum.loc[momentum["canonical_song_id"].fillna(-1).astype(int) == selected_id].copy()
    if hist.empty:
        st.info("No momentum history is available for this canonical song.")
        return
    hist = hist.sort_values("chart_date")
    render_kpis([
        ("Peak raw index", f"{hist['raw_momentum_index'].max():.1f}"),
        ("Average raw index", f"{hist['raw_momentum_index'].mean():.1f}"),
        ("Weeks", len(hist)),
        ("Peak chart rank", _fmt_rank(hist["position"].min())),
    ])
    display = _momentum_display_table(hist.sort_values("chart_date"), sort_by_momentum=False)
    if "Momentum Rank" in display.columns:
        display = display.drop(columns=["Momentum Rank"])
    display.insert(0, "Chart Date", hist["chart_date"].dt.strftime("%Y-%m-%d").tolist())
    _display_df(display)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_analytics_base_range(start_date: dt.date, end_date: dt.date) -> pd.DataFrame:
    """
    Load Analytics chart rows for the selected date range, plus one following chart week.

    The extra following chart week lets the app calculate next-week fields such as
    dropped_out_next_week for the final selected week without returning the entire
    chart history to pandas.
    """
    conn = get_connection()
    sql = ENTRY_STATS_CTE + """
        SELECT
            e.entry_id,
            cw.chart_date,
            e.chart_week_id,
            e.position,
            es.last_week_position,
            es.weeks_on_chart,
            e.song_title_display AS title,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker,
            e.derived_is_debut,
            e.derived_is_reentry,
            e.canonical_song_id,
            e.normalized_song_title,
            e.normalized_full_artist,
            e.normalized_lead_artist,
            e.normalized_featured_artist
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        WHERE DATE(cw.chart_date) >= DATE(?)
          AND DATE(cw.chart_date) <= DATE(
                COALESCE(
                    (
                        SELECT MIN(cw2.chart_date)
                        FROM chart_week cw2
                        WHERE DATE(cw2.chart_date) > DATE(?)
                    ),
                    ?
                )
          )
        ORDER BY cw.chart_date, e.position
    """
    df = pd.read_sql_query(
        sql,
        conn,
        params=(start_date.isoformat(), end_date.isoformat(), end_date.isoformat()),
    )
    if df.empty:
        return df
    df["chart_date"] = pd.to_datetime(df["chart_date"])
    df["year"] = df["chart_date"].dt.year
    df["month"] = df["chart_date"].dt.month
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df["last_week_position"] = pd.to_numeric(df["last_week_position"], errors="coerce")
    df["weeks_on_chart"] = pd.to_numeric(df["weeks_on_chart"], errors="coerce")
    df["derived_is_debut"] = pd.to_numeric(df["derived_is_debut"], errors="coerce").fillna(0).astype(int)
    df["derived_is_reentry"] = pd.to_numeric(df["derived_is_reentry"], errors="coerce").fillna(0).astype(int)
    df["song_key"] = df["canonical_song_id"].apply(lambda x: f"cs_{int(x)}" if pd.notna(x) else None)
    fallback_song_key = (
        df["normalized_song_title"].fillna("").astype(str).str.strip().str.lower()
        + "||"
        + df["normalized_full_artist"].fillna("").astype(str).str.strip().str.lower()
    )
    df["song_key"] = df["song_key"].fillna(fallback_song_key)
    df["artist_key"] = df["normalized_lead_artist"].fillna("").astype(str).str.strip().str.lower()
    df.loc[df["artist_key"] == "", "artist_key"] = df["normalized_full_artist"].fillna("").astype(str).str.strip().str.lower()
    df["artist_key"] = df["artist_key"].replace("", pd.NA)
    df["artist_key"] = df["artist_key"].map(resolve_artist_key_alias)
    df["is_debut"] = df["derived_is_debut"].eq(1)
    df["is_reentry"] = df["derived_is_reentry"].eq(1)
    df["has_prior_rank"] = df["last_week_position"].notna() & ~df["is_debut"] & ~df["is_reentry"]
    df["move"] = pd.NA
    df.loc[df["has_prior_rank"], "move"] = df.loc[df["has_prior_rank"], "last_week_position"] - df.loc[df["has_prior_rank"], "position"]
    df["move"] = pd.to_numeric(df["move"], errors="coerce")
    df["abs_move"] = df["move"].abs()
    df["is_up"] = df["move"] > 0
    df["is_down"] = df["move"] < 0
    df["is_hold"] = df["move"] == 0
    df["top20_flag"] = df["position"] <= 20
    df["top10_flag"] = df["position"] <= 10
    df["top5_flag"] = df["position"] <= 5
    df["num1_flag"] = df["position"] == 1

    ordered_dates = sorted(df["chart_date"].dropna().unique())
    next_map = {ordered_dates[i]: ordered_dates[i + 1] for i in range(len(ordered_dates) - 1)}
    df["next_chart_date"] = df["chart_date"].map(next_map)
    next_lookup = df[["song_key", "chart_date", "position", "top10_flag", "top20_flag", "top5_flag"]].rename(
        columns={
            "chart_date": "next_chart_date",
            "position": "next_position",
            "top10_flag": "next_top10_flag",
            "top20_flag": "next_top20_flag",
            "top5_flag": "next_top5_flag",
        }
    )
    df = df.merge(next_lookup, on=["song_key", "next_chart_date"], how="left")
    df["present_next_week"] = df["next_position"].notna()
    df["dropped_out_next_week"] = df["next_chart_date"].notna() & ~df["present_next_week"]
    df["entered_top10_this_week"] = df["top10_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 10)
    df["entered_top20_this_week"] = df["top20_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 20)
    df["entered_top5_this_week"] = df["top5_flag"] & df["has_prior_rank"] & (df["last_week_position"] > 5)
    df["exited_top10_this_week"] = df["has_prior_rank"] & (df["last_week_position"] <= 10) & (df["position"] > 10)

    keep_mask = (df["chart_date"].dt.date >= start_date) & (df["chart_date"].dt.date <= end_date)
    return df.loc[keep_mask].copy()



def _split_credit_people(norm_value: object, display_value: object) -> list[tuple[str, str]]:
    norm_text = "" if norm_value is None else str(norm_value).strip()
    display_text = "" if display_value is None else str(display_value).strip()
    if not norm_text and not display_text:
        return []

    norm_parts = [p.strip() for p in re.split(r"\s*;\s*", norm_text) if p.strip()] if norm_text else []
    display_parts = [p.strip() for p in re.split(r"\s*;\s*", display_text) if p.strip()] if display_text else []

    if not norm_parts and display_parts:
        norm_parts = [p.lower() for p in display_parts]
    if not display_parts and norm_parts:
        display_parts = norm_parts[:]

    n = max(len(norm_parts), len(display_parts))
    if len(norm_parts) < n:
        norm_parts.extend([""] * (n - len(norm_parts)))
    if len(display_parts) < n:
        display_parts.extend([""] * (n - len(display_parts)))

    pairs: list[tuple[str, str]] = []
    for norm_part, display_part in zip(norm_parts, display_parts):
        norm_part = normalize_search_text(norm_part)
        display_part = (display_part or "").strip()
        raw_key = norm_part or normalize_search_text(display_part)
        if not raw_key:
            continue
        resolved_key = resolve_artist_key_alias(raw_key)
        if resolved_key is None or (isinstance(resolved_key, float) and pd.isna(resolved_key)):
            continue
        resolved_key = normalize_search_text(resolved_key)
        if resolved_key:
            pairs.append((resolved_key, display_part or raw_key))
    return pairs


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_artist_credit_rows(df_chart: pd.DataFrame) -> pd.DataFrame:
    if df_chart.empty:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []

    for row in df_chart.to_dict("records"):
        lead_people = _split_credit_people(row.get("normalized_lead_artist"), row.get("lead_artist"))
        featured_people = _split_credit_people(row.get("normalized_featured_artist"), row.get("featured_artist"))

        for artist_key, artist in lead_people:
            credit_row = dict(row)
            credit_row["artist_key"] = artist_key
            credit_row["artist"] = artist
            credit_row["artist_role_mode"] = "Lead"
            rows.append(credit_row)

        for artist_key, artist in featured_people:
            credit_row = dict(row)
            credit_row["artist_key"] = artist_key
            credit_row["artist"] = artist
            credit_row["artist_role_mode"] = "Featured"
            rows.append(credit_row)

    if not rows:
        return pd.DataFrame()

    credits = pd.DataFrame(rows)
    credits = apply_artist_display_overrides(credits, "artist_key", "artist")
    credits["artist_key"] = credits["artist_key"].replace("", pd.NA)
    credits["artist"] = credits["artist"].replace("", pd.NA)
    credits = credits.loc[credits["artist_key"].notna() & credits["artist"].notna()].copy()

    if credits.empty:
        return credits

    credits = credits.drop_duplicates(
        subset=["entry_id", "song_key", "chart_date", "artist_key", "artist_role_mode"]
    ).copy()
    return credits


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_weekly_summary(df_chart: pd.DataFrame) -> pd.DataFrame:
    if df_chart.empty:
        return pd.DataFrame()
    rows = []
    for chart_date, g in df_chart.groupby("chart_date", sort=True):
        valid_moves = g.loc[g["move"].notna(), "move"]
        abs_moves = g.loc[g["abs_move"].notna(), "abs_move"]
        top10 = g.loc[g["position"] <= 10, "weeks_on_chart"]
        bottom10 = g.loc[g["position"] >= 31, "weeks_on_chart"]
        week_credits = build_artist_credit_rows(g)
        unique_artist_count = (
            int(week_credits["artist_key"].dropna().nunique())
            if not week_credits.empty
            else int(g["artist_key"].dropna().nunique())
        )
        rows.append({
            "chart_date": chart_date,
            "year": int(g["year"].iloc[0]),
            "month": int(g["month"].iloc[0]),
            "unique_titles": int(g["song_key"].nunique()),
            "unique_artists": unique_artist_count,
            "debuts": int(g["is_debut"].sum()),
            "reentries": int(g["is_reentry"].sum()),
            "dropouts": int(g["dropped_out_next_week"].sum()),
            "turnover_total": int(g["is_debut"].sum() + g["is_reentry"].sum() + g["dropped_out_next_week"].sum()),
            "upward_movers": int(g["is_up"].sum()),
            "downward_movers": int(g["is_down"].sum()),
            "holds": int(g["is_hold"].sum()),
            "avg_abs_move": float(abs_moves.mean()) if not abs_moves.empty else float('nan'),
            "median_abs_move": float(abs_moves.median()) if not abs_moves.empty else float('nan'),
            "max_climb": float(valid_moves.max()) if not valid_moves.empty else float('nan'),
            "max_fall": float(valid_moves.min()) if not valid_moves.empty else float('nan'),
            "avg_chart_age": float(g["weeks_on_chart"].mean()) if not g["weeks_on_chart"].empty else float('nan'),
            "median_chart_age": float(g["weeks_on_chart"].median()) if not g["weeks_on_chart"].empty else float('nan'),
            "avg_top10_age": float(top10.mean()) if not top10.empty else float('nan'),
            "median_top10_age": float(top10.median()) if not top10.empty else float('nan'),
            "avg_bottom10_age": float(bottom10.mean()) if not bottom10.empty else float('nan'),
            "top10_churn": int(g["entered_top10_this_week"].sum()),
            "top20_churn": int(g["entered_top20_this_week"].sum()),
            "top5_churn": int(g["entered_top5_this_week"].sum()),
        })
    return pd.DataFrame(rows).sort_values("chart_date")


def _longest_true_run(mask: pd.Series) -> int:
    best = cur = 0
    for flag in mask.astype(bool).tolist():
        if flag:
            cur += 1
            best = max(best, cur)
        else:
            cur = 0
    return best


def _longest_presence_run(chart_dates: pd.Series, ordered_dates: list[pd.Timestamp]) -> int:
    date_to_idx = {d: i for i, d in enumerate(ordered_dates)}
    idxs = sorted(date_to_idx[d] for d in chart_dates.tolist() if d in date_to_idx)
    if not idxs:
        return 0
    best = cur = 1
    for prev, cur_idx in zip(idxs, idxs[1:]):
        if cur_idx == prev + 1:
            cur += 1
        else:
            best = max(best, cur)
            cur = 1
    return max(best, cur)



TRAJECTORY_VERSION = "1.2"
TRAJECTORY_WIND_DECLINE_THRESHOLD = 15
TRAJECTORY_WIND_RECOVERY_THRESHOLD = 12
TRAJECTORY_WIND_MIN_WEEKS_TO_PEAK = 3
TRAJECTORY_WIND_NEAR_PEAK_WINDOW = 5
TRAJECTORY_WIND_SUSTAINED_WEEKS = 5
TRAJECTORY_SUSTAINED_WIND_BONUS = 1.0
TRAJECTORY_TIMING_WEIGHT = 0.50
TRAJECTORY_PATH_WEIGHT = 0.30
TRAJECTORY_REVIVAL_WEIGHT = 0.20



# -----------------------------------------------------------------------------
# Experimental Trajectory-Momentum Composite (TMC) v0.1
# -----------------------------------------------------------------------------
TMC_VERSION = "0.1"
TMC_MOMENTUM_WEIGHT = 0.60
TMC_TRAJECTORY_WEIGHT = 0.40
TMC_WINDOW_WEEKS = 6
TMC_MIN_HISTORY = 3


def _tmc_recent_trajectory_score(group: pd.DataFrame) -> float:
    """Return a 0-100 short-term trajectory score for one song at one chart week.

    The score is intentionally separate from the existing Career Trajectory score.
    It uses only recent chart-path information and is designed for the experimental
    TMC ranking. Short histories are shrunk toward the neutral midpoint (50).
    """
    if group.empty:
        return 50.0

    g = group.sort_values("chart_date").tail(TMC_WINDOW_WEEKS).copy()
    pos = pd.to_numeric(g["position"], errors="coerce")
    moves = pd.to_numeric(g["move"], errors="coerce")
    valid = pos.notna()
    g = g.loc[valid].copy()
    pos = pd.to_numeric(g["position"], errors="coerce")
    moves = pd.to_numeric(g["move"], errors="coerce")
    if len(g) < 2:
        return 50.0

    # Higher strength = better rank. Recent rank direction is therefore positive
    # when the song is climbing. Scale a six-week endpoint gain to a bounded signal.
    strength = 41.0 - pos
    x = pd.Series(range(len(g)), index=g.index, dtype=float)
    if len(g) >= 3:
        slope = float(pd.Series(strength, index=g.index).cov(x) / x.var()) if x.var() else 0.0
    else:
        slope = float(strength.iloc[-1] - strength.iloc[0])
    trend_component = 50.0 + max(-50.0, min(50.0, slope * 12.0))

    actual_moves = moves.dropna()
    nonzero_moves = actual_moves[actual_moves != 0]
    consistency = 50.0
    if not nonzero_moves.empty:
        gain_share = float((nonzero_moves > 0).mean())
        consistency = gain_share * 100.0
        # Holds are neutral rather than negative for trajectory consistency.
        if len(actual_moves) > 0:
            hold_share = float((actual_moves == 0).mean())
            consistency = consistency * (1.0 - 0.25 * hold_share) + 50.0 * 0.25 * hold_share

    # Acceleration compares the latest two movements with the preceding movements.
    accel_component = 50.0
    if len(actual_moves) >= 4:
        recent = float(actual_moves.tail(2).mean())
        prior = float(actual_moves.iloc[-4:-2].mean())
        accel_component = 50.0 + max(-50.0, min(50.0, (recent - prior) * 5.0))
    elif len(actual_moves) >= 3:
        recent = float(actual_moves.tail(1).mean())
        prior = float(actual_moves.iloc[-3:-1].mean())
        accel_component = 50.0 + max(-50.0, min(50.0, (recent - prior) * 5.0))

    # Zone progression rewards actual conversion into stronger chart territory.
    zone_bonus = 0.0
    zone_thresholds = (30, 20, 10)
    if len(pos) >= 2:
        start_pos = float(pos.iloc[0])
        end_pos = float(pos.iloc[-1])
        for threshold in zone_thresholds:
            if start_pos > threshold >= end_pos:
                zone_bonus += {30: 6.0, 20: 8.0, 10: 10.0}[threshold]
            elif start_pos <= threshold and end_pos <= threshold:
                zone_bonus += {30: 1.5, 20: 2.0, 10: 2.5}[threshold]

    raw = (
        0.45 * trend_component
        + 0.25 * consistency
        + 0.20 * accel_component
        + 0.10 * min(100.0, 50.0 + zone_bonus * 4.0)
    )

    # Confidence shrink: two/three appearances should not overwhelm an established
    # trajectory. Six appearances receive full weight.
    confidence = min(1.0, max(0.35, (len(g) - 1) / 5.0))
    return round(50.0 + (raw - 50.0) * confidence, 2)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_tmc_index_base() -> pd.DataFrame:
    """Build the experimental TMC inputs from the existing Momentum Index base."""
    momentum = load_momentum_index_base()
    if momentum.empty:
        return momentum

    df = momentum.copy().sort_values(["song_key", "chart_date", "position", "entry_id"]).reset_index(drop=True)
    # Preserve the existing run structure: a re-entry/debut starts a fresh short-term
    # trajectory. This prevents an old disconnected run from contaminating the current one.
    run_start = df["is_debut"].fillna(False) | df["is_reentry"].fillna(False)
    first_in_song = df.groupby("song_key", dropna=False).cumcount().eq(0)
    run_start = run_start | first_in_song
    df["tmc_run_id"] = run_start.groupby(df["song_key"], dropna=False).cumsum()

    # The first prototype recomputed the entire trajectory history for every row.
    # That made TMC disproportionately expensive at startup. Keep the same score
    # definition, but only retain the rolling six-week window needed for each row.
    df["short_trajectory_score"] = 50.0
    for (_, _run_id), group in df.groupby(["song_key", "tmc_run_id"], sort=False, dropna=False):
        group = group.sort_values(["chart_date", "position", "entry_id"])
        idxs = group.index.to_list()
        scores: list[float] = []
        for i in range(len(idxs)):
            start = max(0, i - TMC_WINDOW_WEEKS + 1)
            history = group.iloc[start:i + 1]
            scores.append(_tmc_recent_trajectory_score(history))
        df.loc[idxs, "short_trajectory_score"] = scores
    df["short_trajectory_score"] = pd.to_numeric(df["short_trajectory_score"], errors="coerce").fillna(50.0)
    df["tmc_score"] = (
        TMC_MOMENTUM_WEIGHT * df["normalized_momentum_index"]
        + TMC_TRAJECTORY_WEIGHT * df["short_trajectory_score"]
    ).round(1)

    df["tmc_rank"] = (
        df.groupby("chart_date")["tmc_score"]
        .rank(method="min", ascending=False)
        .astype("Int64")
    )
    df["tmc_rank_delta_vs_chart"] = (df["position"] - df["tmc_rank"]).astype("Int64")

    def _tmc_label(score: object) -> str:
        try:
            value = float(score)
        except Exception:
            return "Neutral"
        if value >= 85:
            return "Very Hot"
        if value >= 70:
            return "Hot"
        if value >= 55:
            return "Building"
        if value >= 45:
            return "Stable"
        if value >= 30:
            return "Cooling"
        return "Cold"

    df["tmc_status"] = df["tmc_score"].map(_tmc_label)
    return df.sort_values(["chart_date", "tmc_rank", "position", "entry_id"]).reset_index(drop=True)


def render_tmc_tab() -> None:
    st.subheader(f"Trajectory-Momentum Composite (TMC) — Prototype {TMC_VERSION}")
    st.caption(
        "Experimental alternate Top 40 ranking. It combines the existing weekly Normalized Momentum Index "
        "with a short-term trajectory score; it does not modify the existing Momentum Index or Career Trajectory systems."
    )

    with st.expander("How TMC Prototype 0.1 is calculated", expanded=False):
        st.markdown(
            f"""
**TMC Score** = `{TMC_MOMENTUM_WEIGHT:.2f} × Normalized Momentum Index + {TMC_TRAJECTORY_WEIGHT:.2f} × Short-Term Trajectory`

**Short-Term Trajectory** uses up to the last **{TMC_WINDOW_WEEKS} chart appearances in the current run** and combines:
- recent directional slope
- gain/loss consistency
- acceleration or deceleration
- progression through the Top 30 / Top 20 / Top 10 zones

Short histories are shrunk toward a neutral score of 50 so a two-week sample cannot overwhelm a developed trajectory.

This is intentionally a **chart-health / trend composite**, not a forecast model.
            """
        )

    tmc = load_tmc_index_base()
    if tmc.empty:
        st.info("No TMC rows are available.")
        return

    dates = [d.strftime("%Y-%m-%d") for d in sorted(tmc["chart_date"].dropna().unique(), reverse=True)]
    selected_date = st.selectbox("Chart week", dates, index=0, key="tmc_chart_week")
    week = tmc.loc[tmc["chart_date"].dt.strftime("%Y-%m-%d") == selected_date].copy()
    week = week.sort_values(["tmc_score", "position", "entry_id"], ascending=[False, True, True]).reset_index(drop=True)

    cols = st.columns(4)
    if not week.empty:
        leader = week.iloc[0]
        hottest = week.sort_values("short_trajectory_score", ascending=False).iloc[0]
        biggest_up = week.sort_values("tmc_rank_delta_vs_chart", ascending=False).iloc[0]
        biggest_down = week.sort_values("tmc_rank_delta_vs_chart", ascending=True).iloc[0]
        cols[0].metric("TMC #1", f"{leader['title']} — {leader['artist']}", f"{leader['tmc_score']:.1f}")
        cols[1].metric("Strongest Trajectory", f"{hottest['title']} — {hottest['artist']}", f"{hottest['short_trajectory_score']:.1f}")
        cols[2].metric("Biggest TMC Lift", f"{biggest_up['title']} — {biggest_up['artist']}", f"+{int(biggest_up['tmc_rank_delta_vs_chart'])} places")
        delta = int(biggest_down['tmc_rank_delta_vs_chart'])
        cols[3].metric("Biggest TMC Drop", f"{biggest_down['title']} — {biggest_down['artist']}", f"{delta} places")

    display = week[[
        "tmc_rank", "position", "title", "artist", "tmc_score", "normalized_momentum_index",
        "short_trajectory_score", "tmc_rank_delta_vs_chart", "tmc_status", "move", "weeks_on_chart",
    ]].copy()
    display = display.rename(columns={
        "tmc_rank": "TMC Rank",
        "position": "TC Rank",
        "title": "Song",
        "artist": "Artist",
        "tmc_score": "TMC Score",
        "normalized_momentum_index": "Norm. MI",
        "short_trajectory_score": "Trajectory",
        "tmc_rank_delta_vs_chart": "TMC vs TC",
        "tmc_status": "Status",
        "move": "Movement",
        "weeks_on_chart": "Weeks",
    })
    display["Movement"] = display["Movement"].apply(_format_movement)
    display["TMC vs TC"] = display["TMC vs TC"].map(lambda v: f"{int(v):+d}" if pd.notna(v) else "—")
    for col in ["TMC Score", "Norm. MI", "Trajectory"]:
        display[col] = display[col].map(lambda v: "—" if pd.isna(v) else f"{float(v):.1f}")
    _display_df(display)


def _format_signed_score(value: object) -> str:
    try:
        if value is None or pd.isna(value):
            return "—"
        return f"{float(value):+.1f}"
    except Exception:
        return "—"


def _trajectory_timing_label(score: object) -> str:
    try:
        value = float(score)
    except Exception:
        return "Unknown"
    if value >= 8:
        return "Immediate peak"
    if value >= 3:
        return "Early peak"
    if value > -3:
        return "Median-timed peak"
    if value > -8:
        return "Late peak"
    return "Deep slow burn"


def _career_trajectory_label(score: object) -> str:
    try:
        value = float(score)
    except Exception:
        return "Unknown"
    if value >= 7:
        return "Dominant trajectory"
    if value >= 3:
        return "Strong trajectory"
    if value > -3:
        return "Mixed / balanced"
    if value > -7:
        return "Slow / uneven"
    return "Deep slow burn"


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_trajectory_benchmark() -> dict[str, object]:
    """Return the all-history median song run used to anchor the current Trajectory Score version."""
    if not Path(DB_PATH).exists():
        return {"median_weeks": 10.0, "song_count": 0, "version": TRAJECTORY_VERSION}
    conn = sqlite3.connect(str(DB_PATH))
    try:
        rows = conn.execute(
            """
            SELECT COUNT(DISTINCT chart_week_id) AS chart_weeks
            FROM entry
            GROUP BY
                CASE
                    WHEN canonical_song_id IS NOT NULL THEN 'cs:' || canonical_song_id
                    WHEN COALESCE(TRIM(normalized_song_title), '') <> ''
                     AND COALESCE(TRIM(normalized_full_artist), '') <> ''
                    THEN LOWER(TRIM(REPLACE(normalized_song_title, '.', '')))
                      || '||'
                      || LOWER(TRIM(REPLACE(normalized_full_artist, '.', '')))
                    ELSE 'entry:' || entry_id
                END
            """
        ).fetchall()
    finally:
        conn.close()
    values = pd.Series([int(row[0]) for row in rows if row and row[0] is not None], dtype="float64")
    median_weeks = float(values.median()) if not values.empty else 10.0
    if not math.isfinite(median_weeks) or median_weeks < 2:
        median_weeks = 10.0
    return {
        "median_weeks": median_weeks,
        "song_count": int(len(values)),
        "version": TRAJECTORY_VERSION,
    }


def _peak_timing_score(peak_chart_week: object, median_weeks: object) -> float:
    """Map debut-week peak to +10, the median run week to 0, and ~2x median to -10."""
    peak_week = max(1, _safe_int(peak_chart_week) or 1)
    try:
        benchmark = max(2.0, float(median_weeks))
    except Exception:
        benchmark = 10.0
    score = 10.0 - 10.0 * (peak_week - 1.0) / (benchmark - 1.0)
    return round(max(-10.0, min(10.0, score)), 1)


def _trajectory_path_quality_from_positions(positions: list[float], median_weeks: float) -> tuple[float, float]:
    """Score directional consistency, rank-point balance, and time retained near the career peak."""
    if not positions:
        return 0.0, 0.0
    movements = [positions[idx - 1] - positions[idx] for idx in range(1, len(positions))]
    gains = [move for move in movements if move > 0]
    losses = [-move for move in movements if move < 0]

    directional_denominator = len(gains) + len(losses)
    directional_balance = (
        (len(gains) - len(losses)) / directional_denominator
        if directional_denominator
        else 0.0
    )
    gain_points = float(sum(gains))
    loss_points = float(sum(losses))
    point_denominator = gain_points + loss_points
    point_balance = (
        (gain_points - loss_points) / point_denominator
        if point_denominator
        else 0.0
    )
    peak_position = min(positions)
    near_peak_share = sum(position <= peak_position + 5 for position in positions) / len(positions)
    near_peak_balance = 2.0 * near_peak_share - 1.0

    raw_score = 10.0 * (
        0.40 * directional_balance
        + 0.40 * point_balance
        + 0.20 * near_peak_balance
    )
    # Shrink tiny samples toward neutral until a song has roughly a median-length run.
    confidence = min(1.0, max(0.0, (len(positions) - 1.0) / max(1.0, median_weeks - 1.0)))
    score = max(-10.0, min(10.0, raw_score * confidence))
    return round(score, 1), round(confidence, 3)


def _trajectory_path_quality_score(history: pd.DataFrame, median_weeks: float) -> tuple[float, float]:
    positions = [
        float(value)
        for value in pd.to_numeric(history.get("position", pd.Series(dtype="float64")), errors="coerce").dropna().tolist()
    ]
    return _trajectory_path_quality_from_positions(positions, median_weeks)


def _ordinal(value: int) -> str:
    if 10 <= value % 100 <= 20:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(value % 10, "th")
    return f"{value}{suffix}"


def _trajectory_wind_events_from_lists(
    positions: list[float],
    chart_dates: list[pd.Timestamp],
    reentries: list[bool],
    decline_threshold: int = TRAJECTORY_WIND_DECLINE_THRESHOLD,
    recovery_threshold: int = TRAJECTORY_WIND_RECOVERY_THRESHOLD,
    min_weeks_to_peak: int = TRAJECTORY_WIND_MIN_WEEKS_TO_PEAK,
    near_peak_window: int = TRAJECTORY_WIND_NEAR_PEAK_WINDOW,
    sustained_weeks_required: int = TRAJECTORY_WIND_SUSTAINED_WEEKS,
) -> list[dict[str, object]]:
    """Detect non-overlapping later winds using the Trajectory Score v1.2 rules.

    A Wind requires a decline of at least ``decline_threshold`` positions from a
    local peak, followed by a recovery of at least ``recovery_threshold`` positions.
    The Wind peak must first be reached at least ``min_weeks_to_peak`` chart weeks
    after the trough. A qualifying Wind is tagged Sustained when the song spends at
    least ``sustained_weeks_required`` chart weeks within ``near_peak_window``
    positions of that Wind peak during the Wind phase.
    """
    if len(positions) < 3:
        return []

    state = "looking"
    local_peak_pos = positions[0]
    career_best = positions[0]
    trough_idx: int | None = None
    trough_pos: float | None = None
    recovery_best_idx: int | None = None
    recovery_best_pos: float | None = None
    wind_best_idx: int | None = None
    wind_best_pos: float | None = None
    started_with_reentry = False
    events: list[dict[str, object]] = []

    def _finish_event(event_end_idx: int, open_event: bool = False) -> None:
        nonlocal career_best
        if trough_idx is None or trough_pos is None or wind_best_idx is None or wind_best_pos is None:
            return

        gain = float(trough_pos - wind_best_pos)
        weeks_to_peak = int(wind_best_idx - trough_idx)
        if gain < recovery_threshold or weeks_to_peak < min_weeks_to_peak:
            return

        event_end_idx = max(wind_best_idx, min(int(event_end_idx), len(positions) - 1))
        near_peak_limit = float(wind_best_pos + near_peak_window)
        near_peak_weeks = int(sum(
            float(positions[idx]) <= near_peak_limit
            for idx in range(trough_idx, event_end_idx + 1)
        ))
        sustained_wind = near_peak_weeks >= sustained_weeks_required
        wind_status = "Sustained" if sustained_wind else ("Provisional" if open_event else "Wind")

        new_career_peak = bool(wind_best_pos < career_best)
        gain_component = 7.0 * min(gain, 30.0) / 30.0
        score = min(
            10.0,
            gain_component
            + (2.0 if new_career_peak else 0.0)
            + (1.0 if started_with_reentry else 0.0)
            + (TRAJECTORY_SUSTAINED_WIND_BONUS if sustained_wind else 0.0),
        )
        event_number = len(events) + 2
        events.append({
            "wind_number": event_number,
            "wind_label": f"{_ordinal(event_number)} wind",
            "wind_status": wind_status,
            "start_chart_date": chart_dates[trough_idx],
            "start_position": int(round(trough_pos)),
            "peak_chart_date": chart_dates[wind_best_idx],
            "peak_position": int(round(wind_best_pos)),
            "positions_recovered": int(round(gain)),
            "weeks_to_wind_peak": weeks_to_peak,
            "near_peak_weeks": near_peak_weeks,
            "sustained_wind": sustained_wind,
            "new_career_peak": new_career_peak,
            "reentry_revival": bool(started_with_reentry),
            "revival_score": round(score, 1),
        })
        career_best = min(career_best, wind_best_pos)

    for idx in range(1, len(positions)):
        position = positions[idx]
        is_reentry = reentries[idx] if idx < len(reentries) else False

        if state == "looking":
            if position < local_peak_pos:
                local_peak_pos = position
                career_best = min(career_best, position)
            elif position - local_peak_pos >= decline_threshold:
                state = "decline"
                trough_idx = idx
                trough_pos = position
                recovery_best_idx = None
                recovery_best_pos = None
                started_with_reentry = is_reentry

        elif state == "decline":
            if trough_pos is None or position > trough_pos:
                trough_idx = idx
                trough_pos = position
                recovery_best_idx = None
                recovery_best_pos = None
                started_with_reentry = is_reentry
                continue

            started_with_reentry = started_with_reentry or is_reentry
            if recovery_best_pos is None or position < recovery_best_pos:
                recovery_best_idx = idx
                recovery_best_pos = position

            # The actual Wind peak cannot be a one- or two-week spike. The first
            # qualifying peak itself must occur at least min_weeks_to_peak weeks
            # after the trough and recover the required number of positions.
            if (
                recovery_best_idx == idx
                and trough_pos - position >= recovery_threshold
                and idx - trough_idx >= min_weeks_to_peak
            ):
                state = "wind"
                wind_best_idx = idx
                wind_best_pos = position

        else:  # wind
            if wind_best_pos is None or position < wind_best_pos:
                wind_best_idx = idx
                wind_best_pos = position
            elif position - wind_best_pos >= decline_threshold:
                # The current row begins the next decline, so close the prior Wind
                # on the preceding chart appearance.
                _finish_event(idx - 1, open_event=False)
                state = "decline"
                local_peak_pos = wind_best_pos if wind_best_pos is not None else position
                trough_idx = idx
                trough_pos = position
                recovery_best_idx = None
                recovery_best_pos = None
                wind_best_idx = None
                wind_best_pos = None
                started_with_reentry = is_reentry

    if state == "wind":
        _finish_event(len(positions) - 1, open_event=True)
    return events


def _trajectory_wind_events(
    history: pd.DataFrame,
    decline_threshold: int = TRAJECTORY_WIND_DECLINE_THRESHOLD,
    recovery_threshold: int = TRAJECTORY_WIND_RECOVERY_THRESHOLD,
    min_weeks_to_peak: int = TRAJECTORY_WIND_MIN_WEEKS_TO_PEAK,
) -> list[dict[str, object]]:
    """Detect non-overlapping second/third winds after a major decline and sustained recovery."""
    if history.empty or "position" not in history.columns:
        return []
    sort_columns = ["chart_date", "position"] + (["entry_id"] if "entry_id" in history.columns else [])
    g = history.copy().sort_values(sort_columns).reset_index(drop=True)
    g["position"] = pd.to_numeric(g["position"], errors="coerce")
    g["chart_date"] = pd.to_datetime(g["chart_date"], errors="coerce")
    g = g.dropna(subset=["position", "chart_date"]).reset_index(drop=True)
    positions = [float(value) for value in g["position"].tolist()]
    chart_dates = g["chart_date"].tolist()
    reentries = g.get("is_reentry", pd.Series(False, index=g.index)).fillna(False).astype(bool).tolist()
    return _trajectory_wind_events_from_lists(
        positions,
        chart_dates,
        reentries,
        decline_threshold=decline_threshold,
        recovery_threshold=recovery_threshold,
        min_weeks_to_peak=min_weeks_to_peak,
    )

def _trajectory_status(last_chart_date: object, latest_chart_date: object) -> str:
    try:
        return "Provisional — active" if pd.to_datetime(last_chart_date) == pd.to_datetime(latest_chart_date) else "Inactive"
    except Exception:
        return "Unknown"


def build_trajectory_summary(df_chart: pd.DataFrame, median_weeks: float) -> pd.DataFrame:
    """Build all-history Peak Timing and Career Trajectory scores by canonical/fallback song identity."""
    if df_chart.empty:
        return pd.DataFrame()
    sort_columns = ["song_key", "chart_date", "position"] + (["entry_id"] if "entry_id" in df_chart.columns else [])
    ordered = df_chart.sort_values(sort_columns).copy()
    ordered["chart_date"] = pd.to_datetime(ordered["chart_date"], errors="coerce")
    ordered["position"] = pd.to_numeric(ordered["position"], errors="coerce")
    ordered = ordered.dropna(subset=["song_key", "chart_date", "position"])
    if ordered.empty:
        return pd.DataFrame()
    latest_chart_date = ordered["chart_date"].max()
    rows: list[dict[str, object]] = []

    for song_key, g in ordered.groupby("song_key", sort=False):
        positions = [float(value) for value in g["position"].tolist()]
        chart_dates = g["chart_date"].tolist()
        reentries = g.get("is_reentry", pd.Series(False, index=g.index)).fillna(False).astype(bool).tolist()
        peak_position_value = min(positions)
        peak_idx = positions.index(peak_position_value)
        peak_position = int(round(peak_position_value))
        peak_chart_week = peak_idx + 1
        timing_score = _peak_timing_score(peak_chart_week, median_weeks)
        path_score, path_confidence = _trajectory_path_quality_from_positions(positions, median_weeks)
        wind_events = _trajectory_wind_events_from_lists(positions, chart_dates, reentries)
        wind_scores = [float(event["revival_score"]) for event in wind_events]
        best_wind_score = max(wind_scores, default=0.0)
        multiple_wind_bonus = min(2.0, 0.5 * max(0, len(wind_events) - 1))
        revival_score = round(min(10.0, best_wind_score + multiple_wind_bonus), 1)
        career_score = round(max(-10.0, min(10.0,
            TRAJECTORY_TIMING_WEIGHT * timing_score
            + TRAJECTORY_PATH_WEIGHT * path_score
            + TRAJECTORY_REVIVAL_WEIGHT * revival_score
        )), 1)
        best_event = max(wind_events, key=lambda event: float(event["revival_score"]), default=None)
        canonical_values = g["canonical_song_id"].dropna() if "canonical_song_id" in g.columns else pd.Series(dtype="float64")
        rows.append({
            "song_key": song_key,
            "canonical_song_id": canonical_values.iloc[0] if not canonical_values.empty else pd.NA,
            "title": g["title"].iloc[0],
            "artist": g["artist"].iloc[0],
            "first_chart_date": chart_dates[0],
            "last_chart_date": chart_dates[-1],
            "total_chart_weeks": int(len(positions)),
            "peak_position": peak_position,
            "peak_date": chart_dates[peak_idx],
            "peak_chart_week": int(peak_chart_week),
            "peak_timing_score": timing_score,
            "peak_timing_type": _trajectory_timing_label(timing_score),
            "path_quality_score": path_score,
            "path_confidence": path_confidence,
            "wind_count": int(len(wind_events)),
            "sustained_wind_count": int(sum(bool(event["sustained_wind"]) for event in wind_events)),
            "new_peak_wind_count": int(sum(bool(event["new_career_peak"]) for event in wind_events)),
            "reentry_wind_count": int(sum(bool(event["reentry_revival"]) for event in wind_events)),
            "best_revival_score": round(best_wind_score, 1),
            "revival_score": revival_score,
            "best_wind_gain": int(best_event["positions_recovered"]) if best_event else 0,
            "best_wind_near_peak_weeks": int(best_event["near_peak_weeks"]) if best_event else 0,
            "best_wind_sustained": bool(best_event["sustained_wind"]) if best_event else False,
            "best_wind_start_date": best_event["start_chart_date"] if best_event else pd.NaT,
            "best_wind_peak_date": best_event["peak_chart_date"] if best_event else pd.NaT,
            "career_trajectory_score": career_score,
            "career_trajectory_type": _career_trajectory_label(career_score),
            "trajectory_status": _trajectory_status(chart_dates[-1], latest_chart_date),
            "trajectory_version": TRAJECTORY_VERSION,
            "trajectory_median_weeks": float(median_weeks),
        })
    return pd.DataFrame(rows)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_trajectory_summary() -> pd.DataFrame:
    benchmark = load_trajectory_benchmark()
    return build_trajectory_summary(load_analytics_base(), float(benchmark["median_weeks"]))


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_song_wind_events(song_key: str) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    history = chart.loc[chart["song_key"].eq(song_key)].copy()
    events = _trajectory_wind_events(history)
    return pd.DataFrame(events)

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_song_summary(df_chart: pd.DataFrame) -> pd.DataFrame:
    if df_chart.empty:
        return pd.DataFrame()
    ordered_dates = sorted(df_chart["chart_date"].dropna().unique())
    rows = []
    for song_key, g in df_chart.groupby("song_key", sort=False):
        g = g.sort_values(["chart_date", "position"])
        peak_position = int(g["position"].min())
        peak_date = g.loc[g["position"] == peak_position, "chart_date"].iloc[0]
        dates = g["chart_date"].tolist()
        first_date = dates[0]
        last_date = dates[-1]
        ordered_index = {d: i for i, d in enumerate(ordered_dates)}
        chart_span_weeks = ordered_index[last_date] - ordered_index[first_date] + 1 if first_date in ordered_index and last_date in ordered_index else len(g)
        peak_loc = g.index[g["chart_date"] == peak_date][0]
        peak_seq = g.index.get_loc(peak_loc)
        move_vals = g["move"].dropna()
        rows.append({
            "song_key": song_key,
            "title": g["title"].iloc[0],
            "artist": g["artist"].iloc[0],
            "first_chart_date": first_date,
            "last_chart_date": last_date,
            "chart_span_weeks": int(chart_span_weeks),
            "total_chart_weeks": int(len(g)),
            "debut_position": int(g["position"].iloc[0]),
            "peak_position": peak_position,
            "peak_date": peak_date,
            "final_position": int(g["position"].iloc[-1]),
            "top20_weeks": int((g["position"] <= 20).sum()),
            "top10_weeks": int((g["position"] <= 10).sum()),
            "top5_weeks": int((g["position"] <= 5).sum()),
            "num1_weeks": int((g["position"] == 1).sum()),
            "longest_consecutive_chart_run": int(_longest_presence_run(g["chart_date"], ordered_dates)),
            "longest_consecutive_top10_run": int(_longest_true_run(g["position"] <= 10)),
            "longest_consecutive_top5_run": int(_longest_true_run(g["position"] <= 5)),
            "longest_consecutive_num1_run": int(_longest_true_run(g["position"] == 1)),
            "biggest_climb": float(move_vals.max()) if not move_vals.empty else float('nan'),
            "biggest_fall": float(move_vals.min()) if not move_vals.empty else float('nan'),
            "avg_abs_move": float(g["abs_move"].dropna().mean()) if not g["abs_move"].dropna().empty else float('nan'),
            "reentry_count": int(g["is_reentry"].sum()),
            "weeks_to_peak": int(peak_seq),
            "peak_chart_week": int(peak_seq + 1),
            "post_peak_weeks": int(len(g) - peak_seq - 1),
            "peaked_on_debut": bool(int(g["position"].iloc[0]) == peak_position),
            "returned_after_exit": bool(g["is_reentry"].sum() > 0),
        })
    return pd.DataFrame(rows)


ONE_HIT_WONDER_TOP20_MIN_WEEKS = 20
ONE_HIT_WONDER_BOTTOM40_MIN_WEEKS = 5


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_one_hit_wonder_base() -> pd.DataFrame:
    """Load only the fields needed for full-career One-Hit Wonder analysis.

    This deliberately avoids load_analytics_base(), which computes movement, next-week,
    debut/re-entry, and other Analytics columns that the One-Hit Wonder calculation does
    not use. The result still covers the full TC Top 40 history.
    """
    conn = get_connection()
    sql = """
        SELECT
            e.entry_id,
            cw.chart_date,
            e.position,
            e.song_title_display AS title,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.normalized_lead_artist,
            e.normalized_featured_artist,
            e.normalized_song_title,
            e.normalized_full_artist,
            e.canonical_song_id
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.position BETWEEN 1 AND 40
        ORDER BY cw.chart_date, e.position, e.entry_id
    """
    df = pd.read_sql_query(sql, conn)
    if df.empty:
        return df

    df["chart_date"] = pd.to_datetime(df["chart_date"], errors="coerce")
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df["song_key"] = df["canonical_song_id"].apply(
        lambda x: f"cs_{int(x)}" if pd.notna(x) else None
    )
    fallback_song_key = (
        df["normalized_song_title"].fillna("").astype(str).str.strip().str.lower()
        + "||"
        + df["normalized_full_artist"].fillna("").astype(str).str.strip().str.lower()
    )
    df["song_key"] = df["song_key"].fillna(fallback_song_key)
    return df


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_one_hit_wonders(artist_credit_mode: str = "Lead", wonder_type: str = "Strict one-hit wonder") -> pd.DataFrame:
    """Return artists matching the selected TC Top 40 one-hit-wonder definition.

    Hit qualification:
      - Peak #1-#20: at least 20 weeks on chart.
      - Peak #21-#40: at least 5 weeks on chart.

    Strict one-hit wonder: exactly one distinct TC Top 40 song, and that song
    qualifies as a hit.

    One qualifying hit: exactly one distinct qualifying hit; additional
    non-qualifying TC Top 40 songs are allowed.
    """
    chart = load_one_hit_wonder_base()
    if chart.empty:
        return pd.DataFrame()

    credits = build_artist_credit_rows(chart)
    if credits.empty:
        return pd.DataFrame()

    credit_mode = artist_credit_mode if artist_credit_mode in {"All", "Lead", "Featured"} else "Lead"
    if credit_mode in {"Lead", "Featured"}:
        credits = credits.loc[credits["artist_role_mode"].eq(credit_mode)].copy()
    if credits.empty:
        return pd.DataFrame()

    # Build song-level career statistics within the selected credit universe.
    song_level = (
        credits.groupby(["artist_key", "song_key"], dropna=True)
        .agg(
            title=("title", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            artist=("artist", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            chart_weeks=("entry_id", "nunique"),
            peak=("position", "min"),
            first_date=("chart_date", "min"),
            last_date=("chart_date", "max"),
        )
        .reset_index()
    )
    if song_level.empty:
        return pd.DataFrame()

    song_level["chart_weeks"] = pd.to_numeric(song_level["chart_weeks"], errors="coerce").fillna(0).astype(int)
    song_level["peak"] = pd.to_numeric(song_level["peak"], errors="coerce")
    song_level["qualifies_as_hit"] = (
        ((song_level["peak"] <= 20) & (song_level["chart_weeks"] >= ONE_HIT_WONDER_TOP20_MIN_WEEKS))
        | ((song_level["peak"] >= 21) & (song_level["peak"] <= 40) & (song_level["chart_weeks"] >= ONE_HIT_WONDER_BOTTOM40_MIN_WEEKS))
    )

    song_level["qualifies_as_hit"] = song_level["qualifies_as_hit"].astype(bool)
    hit_songs = song_level.loc[song_level["qualifies_as_hit"]].copy()
    if hit_songs.empty:
        return pd.DataFrame()

    artist_song_counts = song_level.groupby("artist_key", dropna=True)["song_key"].nunique()
    artist_hit_counts = hit_songs.groupby("artist_key", dropna=True)["song_key"].nunique()
    one_hit_keys = artist_hit_counts.loc[artist_hit_counts.eq(1)].index

    if wonder_type == "Strict one-hit wonder":
        # Conventional one-hit-wonder definition adapted to TC Top 40: the artist
        # has exactly one distinct TC Top 40 song, and that song qualifies as a hit.
        one_hit_keys = one_hit_keys.intersection(artist_song_counts.loc[artist_song_counts.eq(1)].index)
    elif wonder_type != "One qualifying hit":
        wonder_type = "Strict one-hit wonder"

    if len(one_hit_keys) == 0:
        return pd.DataFrame()

    out = hit_songs.loc[hit_songs["artist_key"].isin(one_hit_keys)].copy()
    out = out.sort_values(["artist_key", "peak", "chart_weeks", "title"], ascending=[True, True, False, True])
    out = out.drop_duplicates(subset=["artist_key"], keep="first").copy()
    out["artist"] = out.apply(lambda r: preferred_artist_display(r["artist_key"], r["artist"]), axis=1)
    out["peak"] = out["peak"].astype(int)
    out["distinct_songs"] = out["artist_key"].map(artist_song_counts).astype(int)
    out["hit_type"] = out["peak"].map(lambda p: "Top 20 hit" if p <= 20 else "#21-#40 hit")

    return out[[
        "artist_key", "artist", "title", "peak", "chart_weeks", "distinct_songs",
        "first_date", "last_date", "hit_type",
    ]].sort_values(
        ["peak", "chart_weeks", "last_date", "artist"],
        ascending=[True, False, False, True],
    ).reset_index(drop=True)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_artist_weekly_presence(df_artist_credits: pd.DataFrame) -> pd.DataFrame:
    if df_artist_credits.empty:
        return pd.DataFrame()

    grouped = df_artist_credits.groupby(["chart_date", "artist_key"], dropna=True)
    rows = []
    for (chart_date, artist_key), g in grouped:
        artist_vals = g["artist"].dropna().astype(str)
        fallback_artist = artist_vals.mode().iloc[0] if not artist_vals.empty else str(artist_key)
        artist_display = preferred_artist_display(artist_key, fallback_artist)
        rows.append({
            "chart_date": chart_date,
            "artist_key": artist_key,
            "artist": artist_display,
            "entries_on_chart": int(g["song_key"].nunique()),
            "entries_top20": int(g.loc[g["position"] <= 20, "song_key"].nunique()),
            "entries_top10": int(g.loc[g["position"] <= 10, "song_key"].nunique()),
            "entries_top5": int(g.loc[g["position"] <= 5, "song_key"].nunique()),
            "entries_num1": int(g.loc[g["position"] == 1, "song_key"].nunique()),
        })
    return pd.DataFrame(rows)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_artist_summary(df_artist_credits: pd.DataFrame, df_song: pd.DataFrame, df_artist_presence: pd.DataFrame) -> pd.DataFrame:
    if df_artist_credits.empty:
        return pd.DataFrame()

    artist_name_map = (
        df_artist_credits.groupby("artist_key", dropna=True)["artist"]
        .agg(lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else "")
        .reset_index()
    )
    artist_name_map["artist"] = artist_name_map.apply(
        lambda r: preferred_artist_display(r["artist_key"], r["artist"]),
        axis=1,
    )

    song_level = (
        df_artist_credits.groupby(["artist_key", "song_key"], dropna=True)
        .agg(
            peak_position=("position", "min"),
            first_chart_date=("chart_date", "min"),
            last_chart_date=("chart_date", "max"),
        )
        .reset_index()
    )

    song_agg = song_level.groupby(["artist_key"], dropna=True).agg(
        distinct_songs=("song_key", "nunique"),
        top20_hits=("peak_position", lambda s: int((s <= 20).sum())),
        top10_hits=("peak_position", lambda s: int((s <= 10).sum())),
        top5_hits=("peak_position", lambda s: int((s <= 5).sum())),
        num1_hits=("peak_position", lambda s: int((s == 1).sum())),
        best_peak=("peak_position", "min"),
        avg_peak=("peak_position", "mean"),
        median_peak=("peak_position", "median"),
        first_chart_date=("first_chart_date", "min"),
        last_chart_date=("last_chart_date", "max"),
    ).reset_index()

    # "Chart weeks" should mean actual unique chart appearances, not raw credit-row counts.
    # This avoids inflated totals when an artist has multiple resolved credit rows attached
    # to the same weekly entry.
    num1_dates = df_artist_credits.loc[df_artist_credits["position"] == 1, ["artist_key", "chart_date"]].copy()
    if not num1_dates.empty:
        num1_dates["chart_date"] = pd.to_datetime(num1_dates["chart_date"], errors="coerce")
        num1_dates = (
            num1_dates.dropna(subset=["chart_date"])
            .groupby("artist_key", dropna=True)["chart_date"]
            .agg(first_num1_date="min", last_num1_date="max")
            .reset_index()
        )
    else:
        num1_dates = pd.DataFrame(columns=["artist_key", "first_num1_date", "last_num1_date"])

    week_rows: list[dict[str, object]] = []
    for artist_key, g in df_artist_credits.groupby("artist_key", dropna=True):
        week_rows.append({
            "artist_key": artist_key,
            "total_chart_entries": int(g["song_key"].nunique()),
            "total_chart_weeks": int(g["entry_id"].nunique()),
            "total_top20_weeks": int(g.loc[g["position"] <= 20, "entry_id"].nunique()),
            "total_top10_weeks": int(g.loc[g["position"] <= 10, "entry_id"].nunique()),
            "total_top5_weeks": int(g.loc[g["position"] <= 5, "entry_id"].nunique()),
            "total_num1_weeks": int(g.loc[g["position"] == 1, "entry_id"].nunique()),
            "lead_chart_weeks": int(g.loc[g["artist_role_mode"] == "Lead", "entry_id"].nunique()),
            "featured_chart_weeks": int(g.loc[g["artist_role_mode"] == "Featured", "entry_id"].nunique()),
        })
    week_agg = pd.DataFrame(week_rows).merge(num1_dates, on="artist_key", how="left")

    role_song_agg = (
        df_artist_credits.groupby(["artist_key", "artist_role_mode"], dropna=True)["song_key"]
        .nunique()
        .unstack(fill_value=0)
        .reset_index()
        .rename(columns={"Lead": "lead_distinct_songs", "Featured": "featured_distinct_songs"})
    )

    max_presence = df_artist_presence.sort_values(["entries_on_chart", "chart_date"], ascending=[False, True]).drop_duplicates("artist_key")
    max_presence = max_presence[["artist_key", "entries_on_chart", "chart_date"]].rename(columns={
        "entries_on_chart": "max_simultaneous_entries",
        "chart_date": "week_of_max_simultaneous_entries",
    })

    out = week_agg.merge(song_agg, on=["artist_key"], how="outer")
    out = out.merge(role_song_agg, on=["artist_key"], how="left")
    out = out.merge(max_presence, on="artist_key", how="left")
    out = out.merge(artist_name_map, on="artist_key", how="left")
    out["artist"] = out.apply(
        lambda r: preferred_artist_display(r["artist_key"], r.get("artist", "")),
        axis=1,
    )
    count_cols = [
        "total_chart_entries",
        "total_chart_weeks",
        "total_top20_weeks",
        "total_top10_weeks",
        "total_top5_weeks",
        "total_num1_weeks",
        "lead_chart_weeks",
        "featured_chart_weeks",
        "distinct_songs",
        "top20_hits",
        "top10_hits",
        "top5_hits",
        "num1_hits",
        "lead_distinct_songs",
        "featured_distinct_songs",
        "max_simultaneous_entries",
    ]
    for col in count_cols:
        if col not in out.columns:
            out[col] = 0
        out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0).astype(int)

    # Keep rows with partial merge data from ever surfacing as a blank/nan artist label.
    out["artist"] = out["artist"].fillna(out["artist_key"].astype(str))

    first_num1 = pd.to_datetime(out.get("first_num1_date"), errors="coerce")
    last_num1 = pd.to_datetime(out.get("last_num1_date"), errors="coerce")
    first_num1_s = first_num1.dt.strftime("%Y-%m-%d").fillna("—")
    last_num1_s = last_num1.dt.strftime("%Y-%m-%d").fillna("—")
    out["num1_date_range"] = [
        "—" if first_s == "—" or last_s == "—" else (first_s if first_s == last_s else f"{first_s} – {last_s}")
        for first_s, last_s in zip(first_num1_s, last_num1_s)
    ]

    out["active_span_weeks"] = (
        (pd.to_datetime(out["last_chart_date"]) - pd.to_datetime(out["first_chart_date"])) / pd.Timedelta(days=7)
    ).fillna(0).round().astype(int) + 1
    return out
@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_yearly_summary(df_chart: pd.DataFrame, df_weekly: pd.DataFrame, df_song: pd.DataFrame) -> pd.DataFrame:
    if df_chart.empty or df_weekly.empty:
        return pd.DataFrame()
    year_rows = []
    for year, g in df_chart.groupby("year", sort=True):
        year_credits = build_artist_credit_rows(g)
        unique_artists = (
            int(year_credits["artist_key"].dropna().nunique())
            if not year_credits.empty
            else int(g["artist_key"].dropna().nunique())
        )
        year_rows.append({
            "year": year,
            "unique_songs": int(g["song_key"].nunique()),
            "unique_artists": unique_artists,
        })
    year_base = pd.DataFrame(year_rows)
    weekly_year = df_weekly.groupby("year").agg(
        debuts=("debuts", "sum"),
        reentries=("reentries", "sum"),
        dropouts=("dropouts", "sum"),
        avg_turnover=("turnover_total", "mean"),
        avg_abs_move=("avg_abs_move", "mean"),
        avg_top10_churn=("top10_churn", "mean"),
        avg_chart_age=("avg_chart_age", "mean"),
        avg_top10_age=("avg_top10_age", "mean"),
    ).reset_index()
    num1_songs = df_chart.loc[df_chart["position"] == 1].groupby("year")["song_key"].nunique().reset_index(name="num1_songs")
    num1_runs = []
    num1_rows = df_chart.loc[df_chart["position"] == 1, ["song_key", "chart_date", "year"]].sort_values(["song_key", "chart_date"])
    for year, g in num1_rows.groupby("year"):
        longest = 0
        for _, sg in g.groupby("song_key"):
            cur = _longest_presence_run(sg["chart_date"], sorted(df_chart.loc[df_chart["year"] == year, "chart_date"].unique()))
            longest = max(longest, cur)
        num1_runs.append({"year": year, "longest_num1_run": int(longest)})
    num1_runs_df = pd.DataFrame(num1_runs)
    out = year_base.merge(weekly_year, on="year", how="left")
    out = out.merge(num1_songs, on="year", how="left")
    out = out.merge(num1_runs_df, on="year", how="left")
    out["num1_songs"] = out["num1_songs"].fillna(0).astype(int)
    out["longest_num1_run"] = out["longest_num1_run"].fillna(0).astype(int)
    return out.sort_values("year")


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_analytics_package() -> dict[str, pd.DataFrame]:
    chart = load_analytics_base()
    weekly = build_weekly_summary(chart)
    songs = build_song_summary(chart)
    artist_credits = build_artist_credit_rows(chart)
    artist_presence = build_artist_weekly_presence(artist_credits)
    artists = build_artist_summary(artist_credits, songs, artist_presence)
    years = build_yearly_summary(chart, weekly, songs)
    return {
        "chart": chart,
        "weekly": weekly,
        "songs": songs,
        "artist_credits": artist_credits,
        "artist_presence": artist_presence,
        "artists": artists,
        "years": years,
    }


def _apply_analytics_filters(pkg: dict[str, pd.DataFrame], start_date: dt.date, end_date: dt.date, include_reentries: bool, min_weeks_on_chart: int) -> dict[str, pd.DataFrame]:
    chart = pkg["chart"].copy()
    if not chart.empty:
        mask = (chart["chart_date"].dt.date >= start_date) & (chart["chart_date"].dt.date <= end_date)
        chart = chart.loc[mask].copy()
        if not include_reentries:
            chart = chart.loc[~chart["is_reentry"]].copy()
    weekly = build_weekly_summary(chart)
    songs = build_song_summary(chart)
    if not songs.empty:
        songs = songs.loc[songs["total_chart_weeks"] >= min_weeks_on_chart].copy()
    artist_credits = build_artist_credit_rows(chart)
    if not songs.empty:
        valid_song_keys = set(songs["song_key"].tolist())
        artist_credits = artist_credits.loc[artist_credits["song_key"].isin(valid_song_keys)].copy()
    artist_presence = build_artist_weekly_presence(artist_credits)
    artists = build_artist_summary(artist_credits, songs, artist_presence) if not artist_credits.empty else pd.DataFrame()
    years = build_yearly_summary(chart, weekly, songs) if not chart.empty else pd.DataFrame()
    return {
        "chart": chart,
        "weekly": weekly,
        "songs": songs,
        "artist_credits": artist_credits,
        "artist_presence": artist_presence,
        "artists": artists,
        "years": years,
    }


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_analytics_date_bounds() -> tuple[dt.date | None, dt.date | None]:
    conn = get_connection()
    row = conn.execute("SELECT MIN(chart_date) AS min_date, MAX(chart_date) AS max_date FROM chart_week").fetchone()
    if row is None or not row[0] or not row[1]:
        return None, None
    return dt.date.fromisoformat(str(row[0])), dt.date.fromisoformat(str(row[1]))


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def _analytics_filtered_chart(start_date: dt.date, end_date: dt.date, include_reentries: bool) -> pd.DataFrame:
    chart = load_analytics_base_range(start_date, end_date)
    if chart.empty:
        return chart
    if not include_reentries:
        chart = chart.loc[~chart["is_reentry"]].copy()
    return chart


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def _analytics_pkg_for_section(
    section: str,
    start_date: dt.date,
    end_date: dt.date,
    include_reentries: bool,
    min_weeks_on_chart: int,
    artist_view: str = "Artist analytics",
) -> dict[str, pd.DataFrame]:
    empty = pd.DataFrame()
    if section == "Artists" and artist_view == "One-Hit Wonders":
        # One-Hit Wonders is intentionally a full-career view. It has its own
        # lightweight history loader, so do not load the selected Analytics range
        # or build the much heavier artist package first.
        return {
            "chart": empty,
            "weekly": empty,
            "songs": empty,
            "artist_credits": empty,
            "artist_presence": empty,
            "artists": empty,
            "years": empty,
        }

    chart = _analytics_filtered_chart(start_date, end_date, include_reentries)
    pkg: dict[str, pd.DataFrame] = {
        "chart": chart,
        "weekly": empty,
        "songs": empty,
        "artist_credits": empty,
        "artist_presence": empty,
        "artists": empty,
        "years": empty,
    }
    if chart.empty:
        return pkg

    needs_weekly = section in {"Overview", "Movement", "Years & Eras", "Records & Outliers"}
    needs_songs = section in {"Longevity", "Years & Eras", "Records & Outliers"} or (section == "Artists" and artist_view == "Artist analytics")
    needs_artist_stack = section in {"Records & Outliers"} or (section == "Artists" and artist_view == "Artist analytics")
    needs_years = section == "Years & Eras"

    weekly = build_weekly_summary(chart) if needs_weekly else empty
    pkg["weekly"] = weekly

    songs = build_song_summary(chart) if needs_songs else empty
    if needs_songs and not songs.empty:
        songs = songs.loc[songs["total_chart_weeks"] >= min_weeks_on_chart].copy()
    pkg["songs"] = songs

    if needs_artist_stack:
        artist_credits = build_artist_credit_rows(chart)
        if not songs.empty:
            valid_song_keys = set(songs["song_key"].tolist())
            artist_credits = artist_credits.loc[artist_credits["song_key"].isin(valid_song_keys)].copy()
        artist_presence = build_artist_weekly_presence(artist_credits)
        artists = build_artist_summary(artist_credits, songs, artist_presence) if not artist_credits.empty else empty
        pkg["artist_credits"] = artist_credits
        pkg["artist_presence"] = artist_presence
        pkg["artists"] = artists

    if needs_years:
        if weekly.empty:
            weekly = build_weekly_summary(chart)
            pkg["weekly"] = weekly
        if songs.empty:
            songs = build_song_summary(chart)
            if not songs.empty:
                songs = songs.loc[songs["total_chart_weeks"] >= min_weeks_on_chart].copy()
            pkg["songs"] = songs
        pkg["years"] = build_yearly_summary(chart, weekly, songs)

    return pkg


DISPLAY_COLUMN_SHORT_NAMES = {
    # Common chart columns
    "chart_date": "Date",
    "Chart Date": "Date",
    "first_date": "First",
    "First Date": "First",
    "last_date": "Last",
    "Last Date": "Last",
    "First Week": "First",
    "Last Week": "Last",
    "position": "Pos",
    "Position": "Pos",
    "Chart Rank": "Pos",
    "last_week_position": "LW",
    "Last Week Position": "LW",
    "Last Week": "LW",
    "weeks_on_chart": "Wks",
    "Weeks on Chart": "Wks",
    "Weeks Counted": "Wks",
    "chart_weeks": "Wks",
    "Chart Weeks": "Wks",
    "total_chart_weeks": "Total Wks",
    "Total Chart Weeks": "Total Wks",
    "movement": "Move",
    "Movement": "Move",
    "improvement": "Gain",
    "Improvement": "Gain",
    "peak": "Peak",
    "Peak Position": "Peak",
    "best_peak": "Best Peak",
    "week_hit_peak": "Hit Peak",
    "Week Hit Peak": "Hit Peak",
    "debut_date": "Debut",
    "debut_position": "Debut Pos",
    "initial_peak": "Initial Peak",
    "initial_peak_date": "Initial Peak Wk",
    "collapse_date": "Bottom-Third Wk",
    "collapse_position": "Bottom Pos",
    "showing_life_date": "Showing Life",
    "from_position": "From",
    "showing_life_position": "To",
    "gain": "Gain",
    "weeks_after_debut": "Wks After Debut",
    "ultimate_peak": "Ultimate Peak",
    "ultimate_peak_date": "Ultimate Peak Wk",
    "failures": "Failed Rule",
    "derived_marker": "Marker",
    "derived_marker_with_momentum": "Marker",

    # Song/artist helper columns
    "canonical_song_id": "Song ID",
    "canonical_title": "Song",
    "canonical_artist": "Artist",
    "canonical_lead_artist": "Lead",
    "canonical_featured_artist": "Feat",
    "lead_artist": "Lead",
    "Lead Artist": "Lead",
    "featured_artist": "Feat",
    "Featured Artist": "Feat",
    "full_artist": "Artist",
    "display_artist": "Artist",
    "normalized_artist": "Artist Key",
    "distinct_songs": "Songs",
    "Distinct Songs": "Songs",
    "alias_count": "Aliases",

    # Momentum columns
    "Momentum Rank": "Mom Rank",
    "Raw Momentum Index": "Raw MI",
    "Raw Momentum Score": "Raw MI",
    "Raw Momentum Index Score": "Raw MI Score",
    "Normalized Index": "Norm",
    "Last Raw Index": "Last Raw",
    "Raw Change": "Δ Raw",
    "% Change": "% Chg",
    "% Gain": "% Gain",
    "Momentum Type": "Type",
    "Cumulative Momentum Index": "CMI",
    "Avg Momentum": "Avg Mom",
    "Peak Raw Momentum": "Peak Raw",
    "Lowest Raw Momentum": "Low Raw",
    "Positive Weeks": "+Wks",
    "Negative Weeks": "-Wks",
    "Momentum Impact Weeks": "Impact Wks",
    "Greatest Gainer Weeks": "Gainer Wks",

    # Trajectory columns
    "peak_chart_week": "Peak Wk",
    "Peak Chart Week": "Peak Wk",
    "peak_timing_score": "Peak Timing",
    "Peak Timing Score": "Peak Timing",
    "peak_timing_type": "Timing Type",
    "path_quality_score": "Path",
    "Path Quality Score": "Path",
    "wind_count": "Winds",
    "Wind Count": "Winds",
    "new_peak_wind_count": "New-Peak Winds",
    "reentry_wind_count": "RE Winds",
    "best_revival_score": "Best Revival",
    "revival_score": "Revival",
    "best_wind_gain": "Best Wind Gain",
    "career_trajectory_score": "Career Traj",
    "Career Trajectory Score": "Career Traj",
    "career_trajectory_type": "Career Type",
    "trajectory_status": "Status",

    # Raw Momentum expander columns
    "Raw Position Score": "Pos Score",
    "Raw Clamped Movement": "Move Clamp",
    "Raw Chart-Zone Movement Weight": "Zone Wt",
    "Raw Weighted Movement": "Wt Move",
    "Raw Clamped Recent Trend": "Trend",
    "Raw Debut/Re-Entry bonus": "Debut/RE",
    "Raw #1 Debut Only Top 10 Debut Bonus": "Solo T10 #1",
    "Raw #1 Debut Artist First #1 Bonus": "First #1",
    "Raw #1 Debut Displacement Bonus": "Displace",
    "Raw #1 Debut Context Bonus": "#1 Context",
    "Raw Hold Bonus": "Hold",
    "Raw Slow Burn Bonus": "Slow Burn",
    "Raw Drop Penalty": "Drop Pen",
    "Raw Fatigue Penalty": "Fatigue",

    # Analytics / quick-table common names
    "top_10_weeks": "T10 Wks",
    "Top 10 Weeks": "T10 Wks",
    "top_5_weeks": "T5 Wks",
    "Top 5 Weeks": "T5 Wks",
    "num1_weeks": "#1 Wks",
    "#1 Weeks": "#1 Wks",
    "num1_songs": "#1 Songs",
    "top10_songs": "T10 Songs",
    "Top 10 Songs": "T10 Songs",
    "average_position": "Avg Pos",
    "avg_position": "Avg Pos",
    "Avg Position": "Avg Pos",
    "Avg position": "Avg Pos",
    "source_file": "Source",
    "row_count": "Rows",
}


def _shorten_display_column_names(df: pd.DataFrame) -> pd.DataFrame:
    """Apply compact table headers for Streamlit display without touching logic."""
    if df.empty:
        return df
    rename: dict[object, str] = {}
    used: set[str] = set()
    for col in df.columns:
        short = DISPLAY_COLUMN_SHORT_NAMES.get(str(col), str(col))
        base = short
        suffix = 2
        while short in used:
            short = f"{base} {suffix}"
            suffix += 1
        used.add(short)
        if short != col:
            rename[col] = short
    return df.rename(columns=rename) if rename else df


def _display_df(df: pd.DataFrame, columns: list[str] | None = None, hide_index: bool = True):
    if columns is not None and not df.empty:
        cols = [c for c in columns if c in df.columns]
        df = df[cols]

    df = df.copy()
    for col in df.columns:
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            df[col] = df[col].dt.strftime("%Y-%m-%d")

    df = _shorten_display_column_names(df)
    st.dataframe(df, width="stretch", hide_index=hide_index)




def _forecast_tier(position: object) -> str:
    pos = _safe_int(position)
    if pos is None:
        return "Unknown"
    if pos == 1:
        return "#1"
    if pos <= 5:
        return "Top 5"
    if pos <= 10:
        return "Top 10"
    if pos <= 20:
        return "Top 20"
    if pos <= 30:
        return "21-30"
    return "31-40"


def _forecast_direction(move: object) -> str:
    if move is None or (isinstance(move, float) and pd.isna(move)):
        return "New/returning"
    try:
        value = float(move)
    except Exception:
        return "New/returning"
    if value > 0:
        return "Up"
    if value < 0:
        return "Down"
    return "Hold"


def _clip_probability(value: object) -> float:
    try:
        val = float(value)
    except Exception:
        return 0.0
    if pd.isna(val):
        return 0.0
    return max(0.0, min(1.0, val))


def _reign_inertia_bonus(current_weeks_at_1: object) -> float:
    """Small next-week #1 hold boost. Long #1 reigns are rare, so this stays capped."""
    weeks = _safe_int(current_weeks_at_1) or 0
    if weeks <= 0:
        return 0.0
    if weeks == 1:
        return 0.03
    if weeks == 2:
        return 0.07
    if weeks == 3:
        return 0.12
    if weeks == 4:
        return 0.18
    return 0.22


def _long_reign_rarity_penalty(current_weeks_at_1: object, long_reigns_started_this_year: int = 0) -> float:
    """Penalty for treating 5+ week #1 reigns as normal outcomes."""
    weeks = _safe_int(current_weeks_at_1) or 0
    if weeks >= 5:
        base = 0.0
    elif weeks == 4:
        base = 0.02
    elif weeks == 3:
        base = 0.06
    elif weeks == 2:
        base = 0.12
    elif weeks == 1:
        base = 0.18
    else:
        base = 0.0

    # The DB check showed 5+ week #1 reigns are rare. If a year already has one,
    # require a little more proof before forecasting another early-stage dynasty.
    if long_reigns_started_this_year >= 1 and 0 < weeks < 3:
        base += 0.05
    return base


def _long_reign_probability(current_weeks_at_1: object, next_week_num1_probability: object, long_reigns_started_this_year: int = 0) -> float:
    """Approximate chance that the current #1 reaches 5+ consecutive weeks."""
    weeks = _safe_int(current_weeks_at_1) or 0
    if weeks <= 0:
        return 0.0
    if weeks >= 5:
        return 1.0
    hold = _clip_probability(next_week_num1_probability)
    needed_holds = max(1, 5 - weeks)
    raw = hold ** needed_holds
    raw += _reign_inertia_bonus(weeks) * 0.35
    raw -= _long_reign_rarity_penalty(weeks, long_reigns_started_this_year)
    return _clip_probability(raw)


def _long_reign_watch_label(current_weeks_at_1: object, long_reign_probability: object) -> str:
    weeks = _safe_int(current_weeks_at_1) or 0
    prob = _clip_probability(long_reign_probability)
    if weeks >= 5:
        return "Confirmed long reign"
    if weeks == 4:
        return "Strong watch"
    if weeks == 3:
        return "Active watch"
    if weeks == 2 or prob >= 0.20:
        return "Possible"
    if weeks == 1:
        return "Early / unlikely"
    return "No"


def _add_num1_reign_features(df_chart: pd.DataFrame) -> pd.DataFrame:
    """Add current consecutive #1 streak length to each row, using available chart weeks."""
    if df_chart.empty:
        return df_chart
    out = df_chart.copy()
    out["current_num1_streak"] = 0
    out["num1_run_start_date"] = pd.NaT

    needed_cols = {"chart_date", "position", "song_key"}
    if not needed_cols.issubset(out.columns):
        return out

    num1 = out.loc[out["position"].eq(1), ["chart_date", "song_key"]].copy().sort_values("chart_date")
    if num1.empty:
        return out

    streak_rows: list[dict[str, object]] = []
    prev_song = None
    streak = 0
    run_start = None
    for rec in num1.to_dict("records"):
        song_key = rec["song_key"]
        chart_dt = rec["chart_date"]
        if song_key == prev_song:
            streak += 1
        else:
            streak = 1
            run_start = chart_dt
        streak_rows.append({
            "chart_date": chart_dt,
            "song_key": song_key,
            "current_num1_streak": int(streak),
            "num1_run_start_date": run_start,
        })
        prev_song = song_key

    streak_df = pd.DataFrame(streak_rows)
    out = out.drop(columns=["current_num1_streak", "num1_run_start_date"], errors="ignore")
    out = out.merge(streak_df, on=["chart_date", "song_key"], how="left")
    out["current_num1_streak"] = pd.to_numeric(out["current_num1_streak"], errors="coerce").fillna(0).astype(int)
    return out


def _count_prior_long_reigns_started_this_year(df_chart: pd.DataFrame, chart_date: pd.Timestamp) -> int:
    """Count #1 runs that already reached 5+ weeks and started earlier in the same year."""
    if df_chart.empty or "current_num1_streak" not in df_chart.columns:
        return 0
    chart_date = pd.to_datetime(chart_date)
    year = chart_date.year
    num1 = df_chart.loc[(df_chart["position"] == 1) & (df_chart["chart_date"] < chart_date)].copy()
    if num1.empty or "num1_run_start_date" not in num1.columns:
        return 0
    reached = num1.loc[pd.to_numeric(num1["current_num1_streak"], errors="coerce").fillna(0) >= 5].copy()
    if reached.empty:
        return 0
    starts = pd.to_datetime(reached["num1_run_start_date"], errors="coerce").dropna().drop_duplicates()
    return int(((starts.dt.year == year) & (starts < chart_date)).sum())


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_forecast_neighbor_table(df_chart: pd.DataFrame) -> pd.DataFrame:
    """Prepare historical rows that have a known next-week outcome."""
    if df_chart.empty:
        return pd.DataFrame()
    hist = df_chart.loc[df_chart["next_chart_date"].notna()].copy()
    if hist.empty:
        return hist
    hist["position"] = pd.to_numeric(hist["position"], errors="coerce")
    hist["next_position"] = pd.to_numeric(hist["next_position"], errors="coerce")
    hist["weeks_on_chart"] = pd.to_numeric(hist["weeks_on_chart"], errors="coerce").fillna(1)
    hist["move"] = pd.to_numeric(hist["move"], errors="coerce")
    hist["move_filled"] = hist["move"].fillna(0)
    hist["next_move"] = hist["position"] - hist["next_position"]
    hist["forecast_tier"] = hist["position"].apply(_forecast_tier)
    hist["forecast_direction"] = hist["move"].apply(_forecast_direction)
    if "current_num1_streak" not in hist.columns:
        hist["current_num1_streak"] = 0
    hist["current_num1_streak"] = pd.to_numeric(hist["current_num1_streak"], errors="coerce").fillna(0).astype(int)
    return hist


def _similar_cases_for_row(history: pd.DataFrame, row: pd.Series, max_neighbors: int) -> pd.DataFrame:
    if history.empty:
        return history
    pos = float(row.get("position", 40) or 40)
    weeks = float(row.get("weeks_on_chart", 1) or 1)
    move = row.get("move")
    move_val = 0.0 if pd.isna(move) else float(move)
    tier = _forecast_tier(row.get("position"))
    direction = _forecast_direction(row.get("move"))
    is_debut = bool(row.get("is_debut", False))
    is_reentry = bool(row.get("is_reentry", False))
    current_num1_streak = float(row.get("current_num1_streak", 0) or 0)

    scored = history.copy()
    scored_streak = pd.to_numeric(scored.get("current_num1_streak", 0), errors="coerce").fillna(0)
    num1_streak_distance = (scored_streak - current_num1_streak).abs().clip(upper=6)
    num1_streak_weight = 1.4 if pos == 1 else 0.0
    scored["similarity_score"] = (
        (scored["position"] - pos).abs() * 1.15
        + (scored["weeks_on_chart"].fillna(1) - weeks).abs().clip(upper=20) * 0.28
        + (scored["move_filled"].fillna(0) - move_val).abs().clip(upper=25) * 0.55
        + (num1_streak_distance * num1_streak_weight)
        + (scored["forecast_tier"].ne(tier).astype(int) * 3.5)
        + (scored["forecast_direction"].ne(direction).astype(int) * 2.0)
        + (scored["is_debut"].ne(is_debut).astype(int) * 5.0)
        + (scored["is_reentry"].ne(is_reentry).astype(int) * 4.0)
    )
    return scored.sort_values(["similarity_score", "chart_date"], ascending=[True, False]).head(max_neighbors)


def _forecast_for_chart_date(df_chart: pd.DataFrame, chart_date: pd.Timestamp, max_neighbors: int = 125) -> tuple[pd.DataFrame, pd.DataFrame]:
    if df_chart.empty:
        return pd.DataFrame(), pd.DataFrame()
    chart_date = pd.to_datetime(chart_date)
    df_chart = _add_num1_reign_features(df_chart)
    current = df_chart.loc[df_chart["chart_date"] == chart_date].copy().sort_values("position")
    history = build_forecast_neighbor_table(df_chart.loc[df_chart["chart_date"] < chart_date].copy())
    if current.empty or history.empty:
        return pd.DataFrame(), pd.DataFrame()

    long_reigns_started_this_year = _count_prior_long_reigns_started_this_year(df_chart, chart_date)

    rows: list[dict[str, object]] = []
    similar_rows: list[pd.DataFrame] = []
    for _, row in current.iterrows():
        cases = _similar_cases_for_row(history, row, max_neighbors=max_neighbors)
        if cases.empty:
            continue
        present = cases.loc[cases["next_position"].notna()].copy()
        p_stay = float(cases["present_next_week"].mean()) if "present_next_week" in cases else float(len(present) / len(cases))
        p_dropout = 1.0 - p_stay
        if present.empty:
            exp_next_position = 41.0
            median_next_position = 41.0
            avg_next_move = float("nan")
            p_up = p_down = p_hold = 0.0
            p_top20 = p_top10 = p_top5 = p_num1 = 0.0
        else:
            exp_next_position = float(present["next_position"].mean())
            median_next_position = float(present["next_position"].median())
            avg_next_move = float(present["next_move"].mean())
            p_up = float((present["next_position"] < row["position"]).mean())
            p_down = float((present["next_position"] > row["position"]).mean())
            p_hold = float((present["next_position"] == row["position"]).mean())
            p_top20 = float((present["next_position"] <= 20).mean())
            p_top10 = float((present["next_position"] <= 10).mean())
            p_top5 = float((present["next_position"] <= 5).mean())
            p_num1 = float((present["next_position"] == 1).mean())

        current_num1_streak = _safe_int(row.get("current_num1_streak")) or 0
        reign_bonus = _reign_inertia_bonus(current_num1_streak)
        rarity_penalty = _long_reign_rarity_penalty(current_num1_streak, long_reigns_started_this_year)
        num1_hold_score = _clip_probability(p_num1 + reign_bonus - (rarity_penalty * 0.35))
        long_reign_prob = _long_reign_probability(current_num1_streak, p_num1, long_reigns_started_this_year)
        long_reign_watch = _long_reign_watch_label(current_num1_streak, long_reign_prob)

        momentum_score = (
            max(0.0, 41.0 - float(row["position"]))
            + max(0.0, float(row["move"] if pd.notna(row.get("move")) else 0.0)) * 1.7
            + p_top10 * 18.0
            + p_top5 * 12.0
            + p_num1 * 20.0
            + reign_bonus * 40.0
            - rarity_penalty * 12.0
            - p_dropout * 26.0
            - min(float(row.get("weeks_on_chart", 1) or 1), 40.0) * 0.18
        )

        rows.append({
            "entry_id": row.get("entry_id"),
            "canonical_song_id": row.get("canonical_song_id"),
            "song_key": row.get("song_key"),
            "chart_date": chart_date,
            "position": int(row["position"]),
            "title": row.get("title", ""),
            "artist": row.get("artist", ""),
            "last_week_position": row.get("last_week_position"),
            "move": row.get("move"),
            "weeks_on_chart": row.get("weeks_on_chart"),
            "current_num1_streak": current_num1_streak,
            "derived_marker": row.get("derived_marker", ""),
            "similar_cases": int(len(cases)),
            "stay_probability": p_stay,
            "dropout_risk": p_dropout,
            "up_probability": p_up,
            "down_probability": p_down,
            "hold_probability": p_hold,
            "top20_probability": p_top20,
            "top10_probability": p_top10,
            "top5_probability": p_top5,
            "num1_probability": p_num1,
            "num1_hold_score": num1_hold_score,
            "long_reign_probability": long_reign_prob,
            "long_reign_watch": long_reign_watch,
            "reign_inertia_bonus": reign_bonus,
            "long_reign_rarity_penalty": rarity_penalty,
            "long_reigns_started_this_year": long_reigns_started_this_year,
            "expected_next_position": exp_next_position,
            "median_next_position": median_next_position,
            "expected_next_move": avg_next_move,
            "momentum_score": momentum_score,
        })
        keep = cases.head(10).copy()
        keep["source_current_position"] = int(row["position"])
        keep["source_title"] = row.get("title", "")
        keep["source_artist"] = row.get("artist", "")
        similar_rows.append(keep)

    forecast = pd.DataFrame(rows)
    similar = pd.concat(similar_rows, ignore_index=True) if similar_rows else pd.DataFrame()
    if forecast.empty:
        return forecast, similar

    forecast = forecast.sort_values(["expected_next_position", "dropout_risk", "position"], ascending=[True, True, True]).reset_index(drop=True)
    forecast["projected_rank"] = forecast.index + 1
    forecast["forecast_note"] = ""
    forecast.loc[forecast["dropout_risk"] >= 0.55, "forecast_note"] = "High dropout risk"
    forecast.loc[(forecast["num1_hold_score"] >= 0.08) | (forecast["projected_rank"] <= 3), "forecast_note"] = "#1 contender"
    forecast.loc[forecast["long_reign_watch"].isin(["Active watch", "Strong watch", "Confirmed long reign"]), "forecast_note"] = forecast["long_reign_watch"]
    forecast.loc[(forecast["top10_probability"] >= 0.45) & (forecast["position"] > 10), "forecast_note"] = "Top 10 watch"
    forecast.loc[(forecast["top10_probability"] < 0.45) & (forecast["position"] <= 10), "forecast_note"] = "Top 10 danger"
    return forecast.sort_values("projected_rank"), similar


def _format_probability_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in [
        "stay_probability", "dropout_risk", "up_probability", "down_probability", "hold_probability",
        "top20_probability", "top10_probability", "top5_probability", "num1_probability",
        "num1_hold_score", "long_reign_probability",
    ]:
        if col in out.columns:
            out[col] = (pd.to_numeric(out[col], errors="coerce") * 100).round(1).astype(str) + "%"
    for col in ["expected_next_position", "median_next_position", "expected_next_move", "momentum_score", "rank_error", "reign_inertia_bonus", "long_reign_rarity_penalty"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
    return out




@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_lastfm_forecast_signals(chart_date: str) -> dict[str, object]:
    """Load imported Last.fm play data, matched chart-song pressure, and unmatched rows for one chart date."""
    chart_date = _coerce_chart_date_value(chart_date)
    conn = get_connection()

    chart_row = conn.execute(
        """
        SELECT chart_week_id, chart_date
        FROM chart_week
        WHERE chart_date = ?
        LIMIT 1
        """,
        (chart_date,),
    ).fetchone()

    empty_payload: dict[str, object] = {
        "summary": {
            "chart_week_id": None,
            "chart_date": chart_date,
            "total_rows": 0,
            "matched_rows": 0,
            "unmatched_rows": 0,
            "total_plays": 0,
            "matched_plays": 0,
            "matched_play_share": 0.0,
            "period_from_local": None,
            "period_to_local": None,
        },
        "pressure": pd.DataFrame(),
        "upward": pd.DataFrame(),
        "softening": pd.DataFrame(),
        "unmatched": pd.DataFrame(),
    }

    if chart_row is None:
        return empty_payload

    chart_week_id = int(chart_row["chart_week_id"])
    empty_payload["summary"]["chart_week_id"] = chart_week_id  # type: ignore[index]

    tables = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }

    if "lastfm_weekly_track_play" not in tables:
        return empty_payload

    summary_row = conn.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
            SUM(CASE WHEN canonical_song_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows,
            SUM(COALESCE(playcount, 0)) AS total_plays,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN COALESCE(playcount, 0) ELSE 0 END) AS matched_plays,
            MIN(period_from_local) AS period_from_local,
            MAX(period_to_local) AS period_to_local
        FROM lastfm_weekly_track_play
        WHERE chart_week_id = ?
        """,
        (chart_week_id,),
    ).fetchone()

    total_rows = int(summary_row["total_rows"] or 0)
    matched_rows = int(summary_row["matched_rows"] or 0)
    unmatched_rows = int(summary_row["unmatched_rows"] or 0)
    total_plays = int(summary_row["total_plays"] or 0)
    matched_plays = int(summary_row["matched_plays"] or 0)
    matched_play_share = (matched_plays / total_plays) if total_plays else 0.0

    pressure = pd.read_sql_query(
        """
        SELECT
            e.position AS chart_rank,
            l.lastfm_rank,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            l.lastfm_track_name,
            l.lastfm_artist_name,
            l.playcount AS plays,
            (e.position - l.lastfm_rank) AS play_pressure,
            e.canonical_song_id
        FROM entry e
        JOIN lastfm_weekly_track_play l
          ON l.canonical_song_id = e.canonical_song_id
        WHERE e.chart_week_id = ?
          AND l.chart_week_id = ?
        ORDER BY e.position
        """,
        conn,
        params=(chart_week_id, chart_week_id),
    )

    unmatched = pd.read_sql_query(
        """
        SELECT
            lastfm_rank,
            lastfm_track_name,
            lastfm_artist_name,
            playcount AS plays,
            canonical_song_id
        FROM lastfm_weekly_track_play
        WHERE chart_week_id = ?
          AND canonical_song_id IS NULL
        ORDER BY lastfm_rank, playcount DESC, lastfm_track_name
        """,
        conn,
        params=(chart_week_id,),
    )

    for df in [pressure, unmatched]:
        if not df.empty:
            for col in ["chart_rank", "lastfm_rank", "plays", "play_pressure"]:
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

    if not pressure.empty:
        pressure["plays"] = pressure["plays"].fillna(0).astype(int)
        pressure["matched_play_share"] = (pressure["plays"] / matched_plays) if matched_plays else 0.0
        upward = pressure.loc[pressure["play_pressure"] > 0].copy().sort_values(
            ["play_pressure", "plays"],
            ascending=[False, False],
        )
        softening = pressure.loc[pressure["play_pressure"] < 0].copy().sort_values(
            ["play_pressure", "plays"],
            ascending=[True, False],
        )
    else:
        upward = pd.DataFrame()
        softening = pd.DataFrame()

    if not unmatched.empty:
        unmatched["plays"] = unmatched["plays"].fillna(0).astype(int)

    return {
        "summary": {
            "chart_week_id": chart_week_id,
            "chart_date": chart_date,
            "total_rows": total_rows,
            "matched_rows": matched_rows,
            "unmatched_rows": unmatched_rows,
            "total_plays": total_plays,
            "matched_plays": matched_plays,
            "matched_play_share": matched_play_share,
            "period_from_local": summary_row["period_from_local"],
            "period_to_local": summary_row["period_to_local"],
        },
        "pressure": pressure,
        "upward": upward,
        "softening": softening,
        "unmatched": unmatched,
    }


def _format_lastfm_signal_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if "matched_play_share" in out.columns:
        out["matched_play_share"] = (pd.to_numeric(out["matched_play_share"], errors="coerce") * 100).round(1).astype(str) + "%"
    if "play_pressure" in out.columns:
        out["play_pressure"] = pd.to_numeric(out["play_pressure"], errors="coerce").round(0).astype("Int64")
    for col in ["chart_rank", "lastfm_rank", "plays"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    return out


def _render_lastfm_play_data_model(selected_chart_date: str, top_n: int) -> None:
    st.markdown("### Last.fm Play Data Model")

    data = load_lastfm_forecast_signals(selected_chart_date)
    summary = data["summary"]
    pressure = data["pressure"]
    upward = data["upward"]
    softening = data["softening"]
    unmatched = data["unmatched"]

    if int(summary["total_rows"] or 0) == 0:
        st.info(
            "No Last.fm play data has been imported for this chart week yet. "
            "Run scripts/import_lastfm_weekly.py for this chart date first."
        )
        return

    st.caption(
        "This model compares chart rank against imported Last.fm play rank. "
        "Positive play pressure means Last.fm rank is stronger than chart rank; "
        "negative pressure means chart rank is stronger than Last.fm rank."
    )

    if summary.get("period_from_local") and summary.get("period_to_local"):
        st.caption(
            f"Forecast listening window: "
            f"{summary['period_from_local']} through {summary['period_to_local']}"
        )

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Imported Last.fm rows", f"{int(summary['total_rows']):,}")
    c2.metric("Matched rows", f"{int(summary['matched_rows']):,}")
    c3.metric("Matched plays", f"{int(summary['matched_plays']):,}")
    c4.metric("Matched play share", f"{float(summary['matched_play_share']):.1%}")

    if pressure.empty:
        st.warning(
            "Last.fm rows were imported, but none are currently matched to chart songs. "
            "Run the Last.fm matcher script or add aliases."
        )
        return

    display_cols = [
        "chart_rank",
        "lastfm_rank",
        "song",
        "artist",
        "plays",
        "play_pressure",
        "matched_play_share",
    ]

    st.markdown("**Last.fm play pressure by chart song**")
    _display_df(
        _format_lastfm_signal_columns(pressure),
        display_cols,
    )

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Upward pressure watch**")
        if upward.empty:
            st.caption("No matched chart songs had positive Last.fm pressure this week.")
        else:
            _display_df(
                _format_lastfm_signal_columns(upward.head(top_n)),
                display_cols,
            )

    with c2:
        st.markdown("**Softening watch**")
        if softening.empty:
            st.caption("No matched chart songs had negative Last.fm pressure this week.")
        else:
            _display_df(
                _format_lastfm_signal_columns(softening.head(top_n)),
                display_cols,
            )

    st.markdown("**Off-chart / unmatched Last.fm watch**")
    st.caption(
        "These imported Last.fm rows are not currently matched to songs on the selected chart week. "
        "Some may be future debuts/re-entries; others may be old catalog tracks, podcasts, or unmatched aliases."
    )
    if unmatched.empty:
        st.caption("All imported Last.fm rows for this week are matched.")
    else:
        unmatched_display = unmatched.rename(
            columns={
                "lastfm_rank": "Last.fm Rank",
                "lastfm_track_name": "Last.fm Track",
                "lastfm_artist_name": "Last.fm Artist",
                "plays": "Plays",
                "canonical_song_id": "Canonical Song ID",
            }
        )
        _display_df(unmatched_display.head(top_n))


def _render_lastfm_forecast_lab(top_n: int) -> None:
    chart_dates = load_chart_dates()
    if not chart_dates:
        st.info("No chart dates are available in the database yet.")
        return

    selected_chart_date = st.selectbox(
        "Forecast from chart week",
        chart_dates,
        index=0,
        key="forecast_lab_lastfm_chart_date",
    )
    _render_lastfm_play_data_model(selected_chart_date, top_n)



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_listenbrainz_forecast_signals(chart_date: str) -> dict[str, object]:
    """Load ListenBrainz-only aggregates for a chart date from the private R2 artifact."""
    chart_date = _coerce_chart_date_value(chart_date)
    chart_conn = get_connection()
    lb_conn = get_listenbrainz_connection()

    chart_row = chart_conn.execute(
        "SELECT chart_week_id, chart_date FROM chart_week WHERE chart_date = ? LIMIT 1",
        (chart_date,),
    ).fetchone()

    empty_payload: dict[str, object] = {
        "summary": {
            "chart_week_id": None,
            "chart_date": chart_date,
            "total_rows": 0,
            "matched_rows": 0,
            "unmatched_rows": 0,
            "total_plays": 0,
            "matched_plays": 0,
            "matched_play_share": 0.0,
            "period_from_local": None,
            "period_to_local": None,
        },
        "pressure": pd.DataFrame(),
        "upward": pd.DataFrame(),
        "softening": pd.DataFrame(),
        "unmatched": pd.DataFrame(),
    }
    if chart_row is None:
        return empty_payload

    chart_week_id = int(chart_row["chart_week_id"])
    empty_payload["summary"]["chart_week_id"] = chart_week_id  # type: ignore[index]

    summary_row = lb_conn.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
            SUM(CASE WHEN canonical_song_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows,
            SUM(COALESCE(playcount, 0)) AS total_plays,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN COALESCE(playcount, 0) ELSE 0 END) AS matched_plays,
            MIN(period_from_local) AS period_from_local,
            MAX(period_to_local) AS period_to_local
        FROM listenbrainz_weekly_track_play
        WHERE chart_date = ?
        """,
        (chart_date,),
    ).fetchone()
    if summary_row is None or int(summary_row["total_rows"] or 0) == 0:
        return empty_payload

    total_rows = int(summary_row["total_rows"] or 0)
    matched_rows = int(summary_row["matched_rows"] or 0)
    unmatched_rows = int(summary_row["unmatched_rows"] or 0)
    total_plays = int(summary_row["total_plays"] or 0)
    matched_plays = int(summary_row["matched_plays"] or 0)
    matched_play_share = (matched_plays / total_plays) if total_plays else 0.0

    # Aggregate source aliases by canonical song before joining the chart. This
    # prevents a song with multiple ListenBrainz artist/title aliases from
    # appearing multiple times in the chart pressure table.
    lb_current = pd.read_sql_query(
        """
        SELECT
            canonical_song_id,
            MIN(listenbrainz_rank) AS listenbrainz_rank,
            SUM(COALESCE(playcount, 0)) AS plays,
            COUNT(*) AS listenbrainz_alias_rows
        FROM listenbrainz_weekly_track_play
        WHERE chart_date = ?
          AND canonical_song_id IS NOT NULL
        GROUP BY canonical_song_id
        """,
        lb_conn,
        params=(chart_date,),
    )
    chart_entries = pd.read_sql_query(
        """
        SELECT
            position AS chart_rank,
            song_title_display AS song,
            full_artist_display AS artist,
            canonical_song_id
        FROM entry
        WHERE chart_week_id = ?
        """,
        chart_conn,
        params=(chart_week_id,),
    )
    if lb_current.empty or chart_entries.empty:
        pressure = pd.DataFrame(columns=[
            "chart_rank", "listenbrainz_rank", "song", "artist", "plays",
            "play_pressure", "listenbrainz_alias_rows", "canonical_song_id",
        ])
    else:
        pressure = chart_entries.merge(lb_current, on="canonical_song_id", how="inner")
        pressure["play_pressure"] = (
            pd.to_numeric(pressure["chart_rank"], errors="coerce")
            - pd.to_numeric(pressure["listenbrainz_rank"], errors="coerce")
        )
        pressure = pressure.sort_values("chart_rank").reset_index(drop=True)

    unmatched = pd.read_sql_query(
        """
        SELECT
            listenbrainz_rank,
            listenbrainz_track_name,
            listenbrainz_artist_name,
            playcount AS plays,
            canonical_song_id
        FROM listenbrainz_weekly_track_play
        WHERE chart_date = ?
          AND canonical_song_id IS NULL
        ORDER BY listenbrainz_rank, playcount DESC, listenbrainz_track_name
        """,
        lb_conn,
        params=(chart_date,),
    )

    for df in (pressure, unmatched):
        if not df.empty:
            for col in ("chart_rank", "listenbrainz_rank", "plays", "play_pressure", "listenbrainz_alias_rows"):
                if col in df.columns:
                    df[col] = pd.to_numeric(df[col], errors="coerce")

    if not pressure.empty:
        pressure["plays"] = pressure["plays"].fillna(0).astype(int)
        pressure["matched_play_share"] = (pressure["plays"] / matched_plays) if matched_plays else 0.0
        upward = pressure.loc[pressure["play_pressure"] > 0].copy().sort_values(
            ["play_pressure", "plays"], ascending=[False, False]
        )
        softening = pressure.loc[pressure["play_pressure"] < 0].copy().sort_values(
            ["play_pressure", "plays"], ascending=[True, False]
        )
    else:
        upward = pd.DataFrame()
        softening = pd.DataFrame()

    if not unmatched.empty:
        unmatched["plays"] = unmatched["plays"].fillna(0).astype(int)

    return {
        "summary": {
            "chart_week_id": chart_week_id,
            "chart_date": chart_date,
            "total_rows": total_rows,
            "matched_rows": matched_rows,
            "unmatched_rows": unmatched_rows,
            "total_plays": total_plays,
            "matched_plays": matched_plays,
            "matched_play_share": matched_play_share,
            "period_from_local": summary_row["period_from_local"],
            "period_to_local": summary_row["period_to_local"],
        },
        "pressure": pressure,
        "upward": upward,
        "softening": softening,
        "unmatched": unmatched,
    }


def _format_listenbrainz_signal_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if "matched_play_share" in out.columns:
        out["matched_play_share"] = (
            pd.to_numeric(out["matched_play_share"], errors="coerce") * 100
        ).round(1).astype(str) + "%"
    if "play_pressure" in out.columns:
        out["play_pressure"] = pd.to_numeric(out["play_pressure"], errors="coerce").round(0).astype("Int64")
    for col in ("chart_rank", "listenbrainz_rank", "plays", "listenbrainz_alias_rows"):
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    return out


def _render_listenbrainz_play_data_model(selected_chart_date: str, top_n: int) -> None:
    st.markdown("### ListenBrainz Play Data Model")
    try:
        data = load_listenbrainz_forecast_signals(selected_chart_date)
    except Exception as exc:
        st.error(f"ListenBrainz data could not be loaded ({type(exc).__name__}). Check the [listenbrainz_r2] Streamlit secrets and R2 read token.")
        return

    summary = data["summary"]
    pressure = data["pressure"]
    upward = data["upward"]
    softening = data["softening"]
    unmatched = data["unmatched"]
    if int(summary["total_rows"] or 0) == 0:
        st.info("No ListenBrainz weekly aggregates are available for this chart week in the R2 model artifact.")
        return

    st.caption(
        "This view uses ListenBrainz weekly aggregates. The imported archive includes listening history "
        "submitted through ListenBrainz's Last.fm importer, so those listens are already represented here; "
        "no separate Last.fm API data is requested."
    )
    if summary.get("period_from_local") and summary.get("period_to_local"):
        st.caption(
            f"Forecast listening window: {summary['period_from_local']} through {summary['period_to_local']}"
        )

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Imported ListenBrainz rows", f"{int(summary['total_rows']):,}")
    c2.metric("Matched rows", f"{int(summary['matched_rows']):,}")
    c3.metric("Matched listens", f"{int(summary['matched_plays']):,}")
    c4.metric("Matched listen share", f"{float(summary['matched_play_share']):.1%}")

    if pressure.empty:
        st.warning("ListenBrainz aggregates exist, but none are matched to songs on this chart week. Review the ListenBrainz aliases.")
        return

    display_cols = [
        "chart_rank", "listenbrainz_rank", "song", "artist", "plays",
        "play_pressure", "matched_play_share", "listenbrainz_alias_rows",
    ]
    st.markdown("**ListenBrainz play pressure by chart song**")
    _display_df(_format_listenbrainz_signal_columns(pressure), display_cols)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Upward pressure watch**")
        if upward.empty:
            st.caption("No matched chart songs had positive ListenBrainz pressure this week.")
        else:
            _display_df(_format_listenbrainz_signal_columns(upward.head(top_n)), display_cols)
    with c2:
        st.markdown("**Softening watch**")
        if softening.empty:
            st.caption("No matched chart songs had negative ListenBrainz pressure this week.")
        else:
            _display_df(_format_listenbrainz_signal_columns(softening.head(top_n)), display_cols)

    st.markdown("**Unmatched ListenBrainz watch**")
    if unmatched.empty:
        st.caption("All imported ListenBrainz rows for this week are matched to canonical songs.")
    else:
        unmatched_display = unmatched.rename(columns={
            "listenbrainz_rank": "ListenBrainz Rank",
            "listenbrainz_track_name": "ListenBrainz Track",
            "listenbrainz_artist_name": "ListenBrainz Artist",
            "plays": "Listens",
            "canonical_song_id": "Canonical Song ID",
        })
        _display_df(unmatched_display.head(top_n))


def _render_listenbrainz_forecast_lab(top_n: int) -> None:
    chart_dates = load_chart_dates()
    if not chart_dates:
        st.info("No chart dates are available in the database yet.")
        return
    selected_chart_date = st.selectbox(
        "Forecast from chart week",
        chart_dates,
        index=0,
        key="forecast_lab_listenbrainz_chart_date",
    )
    _render_listenbrainz_play_data_model(selected_chart_date, top_n)


def _clip_score(value: object, lower: float = 0.0, upper: float = 100.0) -> float:
    try:
        val = float(value)
    except Exception:
        return 50.0
    if pd.isna(val):
        return 50.0
    return max(lower, min(upper, val))


def _historical_forecast_score(row: pd.Series) -> float:
    """Convert the historical-neighbor forecast outputs into a 0-100 strength score."""
    expected_rank = pd.to_numeric(pd.Series([row.get("expected_next_position")]), errors="coerce").iloc[0]
    if pd.isna(expected_rank):
        expected_rank = 41.0
    rank_strength = _clip_score(((41.0 - float(expected_rank)) / 40.0) * 100.0)
    stay = _clip_score(float(row.get("stay_probability", 0.0)) * 100.0)
    up = _clip_score(float(row.get("up_probability", 0.0)) * 100.0)
    top10 = _clip_score(float(row.get("top10_probability", 0.0)) * 100.0)
    num1 = _clip_score(float(row.get("num1_hold_score", 0.0)) * 100.0)
    dropout = _clip_score(float(row.get("dropout_risk", 0.0)) * 100.0)
    return _clip_score(
        0.55 * rank_strength
        + 0.18 * stay
        + 0.10 * up
        + 0.12 * top10
        + 0.05 * num1
        - 0.10 * dropout
    )


def _composite_signal(row: pd.Series) -> str:
    hist = float(row.get("historical_score", 50.0) or 50.0)
    mom = float(row.get("momentum_score_norm", 50.0) or 50.0)
    pressure = float(row.get("lastfm_pressure_score", 50.0) or 50.0)
    lfm_mom = float(row.get("lastfm_momentum_score", 50.0) or 50.0)
    comp = float(row.get("composite_score", 50.0) or 50.0)
    pos = _safe_int(row.get("position")) or 99
    dropout = float(row.get("dropout_risk", 0.0) or 0.0)
    has_lfm = bool(row.get("has_lastfm_match", False))

    if pos <= 5 and comp >= 78 and hist >= 65:
        return "High #1 / Top 5 threat"
    if dropout >= 0.55 and pressure < 50:
        return "Dropout risk"
    if hist >= 68 and pressure >= 60 and mom >= 55:
        return "High-confidence strength"
    if hist >= 68 and has_lfm and pressure < 42:
        return "Historical strength, Last.fm weakness"
    if hist < 58 and pressure >= 65:
        return "Last.fm sleeper"
    if pressure <= 35 or lfm_mom <= 35:
        return "Softening risk"
    if abs(pressure - 50) <= 8 and abs(lfm_mom - 50) <= 10:
        return "Stable / aligned"
    if pressure > 58 or lfm_mom > 58:
        return "Positive Last.fm nudge"
    return "Mixed signal"


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_lastfm_composite_signals(chart_date: str) -> dict[str, object]:
    """Aggregate current and previous imported Last.fm rows by canonical song for composite scoring."""
    chart_date = _coerce_chart_date_value(chart_date)
    conn = get_connection()

    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    if "lastfm_weekly_track_play" not in tables:
        return {"summary": {}, "signals": pd.DataFrame(), "previous_chart_date": None}

    chart_row = conn.execute(
        """
        SELECT chart_week_id, chart_date
        FROM chart_week
        WHERE chart_date = ?
        LIMIT 1
        """,
        (chart_date,),
    ).fetchone()
    if chart_row is None:
        return {"summary": {}, "signals": pd.DataFrame(), "previous_chart_date": None}

    chart_week_id = int(chart_row["chart_week_id"])
    prev_row = conn.execute(
        """
        SELECT cw.chart_week_id, cw.chart_date
        FROM chart_week cw
        JOIN lastfm_weekly_track_play l
          ON l.chart_week_id = cw.chart_week_id
        WHERE cw.chart_date < ?
          AND l.canonical_song_id IS NOT NULL
        GROUP BY cw.chart_week_id, cw.chart_date
        ORDER BY cw.chart_date DESC
        LIMIT 1
        """,
        (chart_date,),
    ).fetchone()

    summary_row = conn.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
            SUM(CASE WHEN canonical_song_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows,
            SUM(COALESCE(playcount, 0)) AS total_plays,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN COALESCE(playcount, 0) ELSE 0 END) AS matched_plays
        FROM lastfm_weekly_track_play
        WHERE chart_week_id = ?
        """,
        (chart_week_id,),
    ).fetchone()
    total_plays = int(summary_row["total_plays"] or 0) if summary_row else 0
    matched_plays = int(summary_row["matched_plays"] or 0) if summary_row else 0
    summary = {
        "chart_week_id": chart_week_id,
        "chart_date": chart_date,
        "total_rows": int(summary_row["total_rows"] or 0) if summary_row else 0,
        "matched_rows": int(summary_row["matched_rows"] or 0) if summary_row else 0,
        "unmatched_rows": int(summary_row["unmatched_rows"] or 0) if summary_row else 0,
        "total_plays": total_plays,
        "matched_plays": matched_plays,
        "matched_play_share": (matched_plays / total_plays) if total_plays else 0.0,
    }

    current = pd.read_sql_query(
        """
        SELECT
            canonical_song_id,
            MIN(lastfm_rank) AS lastfm_rank,
            SUM(COALESCE(playcount, 0)) AS lastfm_plays,
            COUNT(*) AS lastfm_alias_rows
        FROM lastfm_weekly_track_play
        WHERE chart_week_id = ?
          AND canonical_song_id IS NOT NULL
        GROUP BY canonical_song_id
        """,
        conn,
        params=(chart_week_id,),
    )
    if current.empty:
        return {"summary": summary, "signals": pd.DataFrame(), "previous_chart_date": prev_row["chart_date"] if prev_row else None}

    if prev_row is not None:
        previous = pd.read_sql_query(
            """
            SELECT
                canonical_song_id,
                MIN(lastfm_rank) AS previous_lastfm_rank,
                SUM(COALESCE(playcount, 0)) AS previous_lastfm_plays
            FROM lastfm_weekly_track_play
            WHERE chart_week_id = ?
              AND canonical_song_id IS NOT NULL
            GROUP BY canonical_song_id
            """,
            conn,
            params=(int(prev_row["chart_week_id"]),),
        )
    else:
        previous = pd.DataFrame(columns=["canonical_song_id", "previous_lastfm_rank", "previous_lastfm_plays"])

    signals = current.merge(previous, on="canonical_song_id", how="left")
    for col in ["canonical_song_id", "lastfm_rank", "lastfm_plays", "previous_lastfm_rank", "previous_lastfm_plays"]:
        if col in signals.columns:
            signals[col] = pd.to_numeric(signals[col], errors="coerce")

    signals["lastfm_play_share"] = signals["lastfm_plays"] / matched_plays if matched_plays else 0.0
    signals["lastfm_rank_change"] = signals["previous_lastfm_rank"] - signals["lastfm_rank"]
    signals["lastfm_play_change"] = signals["lastfm_plays"] - signals["previous_lastfm_plays"]
    return {"summary": summary, "signals": signals, "previous_chart_date": prev_row["chart_date"] if prev_row else None}


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_listenbrainz_composite_signals(chart_date: str) -> dict[str, object]:
    """Aggregate current and previous ListenBrainz weeks by canonical song; never reads Last.fm tables."""
    chart_date = _coerce_chart_date_value(chart_date)
    conn = get_listenbrainz_connection()
    empty = {"summary": {}, "signals": pd.DataFrame(), "previous_chart_date": None}

    prev_row = conn.execute(
        """
        SELECT chart_date
        FROM listenbrainz_weekly_track_play
        WHERE chart_date < ? AND canonical_song_id IS NOT NULL
        GROUP BY chart_date
        ORDER BY chart_date DESC
        LIMIT 1
        """,
        (chart_date,),
    ).fetchone()
    summary_row = conn.execute(
        """
        SELECT
            COUNT(*) AS total_rows,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN 1 ELSE 0 END) AS matched_rows,
            SUM(CASE WHEN canonical_song_id IS NULL THEN 1 ELSE 0 END) AS unmatched_rows,
            SUM(COALESCE(playcount, 0)) AS total_plays,
            SUM(CASE WHEN canonical_song_id IS NOT NULL THEN COALESCE(playcount, 0) ELSE 0 END) AS matched_plays
        FROM listenbrainz_weekly_track_play
        WHERE chart_date = ?
        """,
        (chart_date,),
    ).fetchone()

    total_plays = int(summary_row["total_plays"] or 0) if summary_row else 0
    matched_plays = int(summary_row["matched_plays"] or 0) if summary_row else 0
    summary = {
        "chart_date": chart_date,
        "total_rows": int(summary_row["total_rows"] or 0) if summary_row else 0,
        "matched_rows": int(summary_row["matched_rows"] or 0) if summary_row else 0,
        "unmatched_rows": int(summary_row["unmatched_rows"] or 0) if summary_row else 0,
        "total_plays": total_plays,
        "matched_plays": matched_plays,
        "matched_play_share": (matched_plays / total_plays) if total_plays else 0.0,
    }

    current = pd.read_sql_query(
        """
        SELECT
            canonical_song_id,
            MIN(listenbrainz_rank) AS listenbrainz_rank,
            SUM(COALESCE(playcount, 0)) AS listenbrainz_plays,
            COUNT(*) AS listenbrainz_alias_rows
        FROM listenbrainz_weekly_track_play
        WHERE chart_date = ? AND canonical_song_id IS NOT NULL
        GROUP BY canonical_song_id
        """,
        conn,
        params=(chart_date,),
    )
    if current.empty:
        return {"summary": summary, "signals": pd.DataFrame(), "previous_chart_date": prev_row["chart_date"] if prev_row else None}

    if prev_row is not None:
        previous = pd.read_sql_query(
            """
            SELECT
                canonical_song_id,
                MIN(listenbrainz_rank) AS previous_listenbrainz_rank,
                SUM(COALESCE(playcount, 0)) AS previous_listenbrainz_plays
            FROM listenbrainz_weekly_track_play
            WHERE chart_date = ? AND canonical_song_id IS NOT NULL
            GROUP BY canonical_song_id
            """,
            conn,
            params=(str(prev_row["chart_date"]),),
        )
    else:
        previous = pd.DataFrame(columns=[
            "canonical_song_id", "previous_listenbrainz_rank", "previous_listenbrainz_plays"
        ])

    signals = current.merge(previous, on="canonical_song_id", how="left")
    for col in [
        "canonical_song_id", "listenbrainz_rank", "listenbrainz_plays", "listenbrainz_alias_rows",
        "previous_listenbrainz_rank", "previous_listenbrainz_plays",
    ]:
        if col in signals.columns:
            signals[col] = pd.to_numeric(signals[col], errors="coerce")
    signals["listenbrainz_play_share"] = signals["listenbrainz_plays"] / matched_plays if matched_plays else 0.0
    signals["listenbrainz_rank_change"] = signals["previous_listenbrainz_rank"] - signals["listenbrainz_rank"]
    signals["listenbrainz_play_change"] = signals["listenbrainz_plays"] - signals["previous_listenbrainz_plays"]
    return {"summary": summary, "signals": signals, "previous_chart_date": prev_row["chart_date"] if prev_row else None}


def _listenbrainz_composite_signal(row: pd.Series) -> str:
    hist = float(row.get("historical_score", 50.0) or 50.0)
    mom = float(row.get("momentum_score_norm", 50.0) or 50.0)
    pressure = float(row.get("listenbrainz_pressure_score", 50.0) or 50.0)
    lb_mom = float(row.get("listenbrainz_momentum_score", 50.0) or 50.0)
    comp = float(row.get("composite_score", 50.0) or 50.0)
    pos = _safe_int(row.get("position")) or 99
    dropout = float(row.get("dropout_risk", 0.0) or 0.0)
    has_lb = bool(row.get("has_listenbrainz_match", False))

    if pos <= 5 and comp >= 78 and hist >= 65:
        return "High #1 / Top 5 threat"
    if dropout >= 0.55 and pressure < 50:
        return "Dropout risk"
    if hist >= 68 and pressure >= 60 and mom >= 55:
        return "High-confidence strength"
    if hist >= 68 and has_lb and pressure < 42:
        return "Historical strength, ListenBrainz weakness"
    if hist < 58 and pressure >= 65:
        return "ListenBrainz sleeper"
    if pressure <= 35 or lb_mom <= 35:
        return "Softening risk"
    if abs(pressure - 50) <= 8 and abs(lb_mom - 50) <= 10:
        return "Stable / aligned"
    if pressure > 58 or lb_mom > 58:
        return "Positive ListenBrainz nudge"
    return "Mixed signal"


def _build_listenbrainz_composite_forecast(
    chart: pd.DataFrame, selected_date: pd.Timestamp, max_neighbors: int
) -> tuple[pd.DataFrame, pd.DataFrame]:
    forecast, similar = _forecast_for_chart_date(chart, selected_date, max_neighbors=max_neighbors)
    if forecast.empty:
        return forecast, similar

    selected_label = pd.to_datetime(selected_date).strftime("%Y-%m-%d")
    momentum = load_momentum_index_base()
    if not momentum.empty:
        momentum_week = momentum.loc[momentum["chart_date"].dt.strftime("%Y-%m-%d") == selected_label, [
            "entry_id", "canonical_song_id", "song_key", "normalized_momentum_index", "raw_momentum_index", "momentum_type"
        ]].copy()
        forecast = forecast.merge(
            momentum_week,
            on=[c for c in ["entry_id", "canonical_song_id", "song_key"] if c in forecast.columns and c in momentum_week.columns],
            how="left",
        )
    else:
        forecast["normalized_momentum_index"] = pd.NA
        forecast["raw_momentum_index"] = pd.NA
        forecast["momentum_type"] = ""

    lb_payload = load_listenbrainz_composite_signals(selected_label)
    lb_summary = lb_payload.get("summary", {}) if isinstance(lb_payload, dict) else {}
    lb = lb_payload.get("signals", pd.DataFrame()) if isinstance(lb_payload, dict) else pd.DataFrame()
    if not isinstance(lb, pd.DataFrame):
        lb = pd.DataFrame()

    lb_cols = [
        "listenbrainz_rank", "listenbrainz_plays", "listenbrainz_play_share",
        "listenbrainz_alias_rows", "previous_listenbrainz_rank", "previous_listenbrainz_plays",
        "listenbrainz_rank_change", "listenbrainz_play_change",
    ]
    if not lb.empty and "canonical_song_id" in forecast.columns:
        forecast = forecast.merge(lb, on="canonical_song_id", how="left")
    else:
        for col in lb_cols:
            forecast[col] = pd.NA

    forecast["has_listenbrainz_match"] = forecast["listenbrainz_rank"].notna()
    forecast["historical_score"] = forecast.apply(_historical_forecast_score, axis=1).round(1)
    forecast["momentum_score_norm"] = pd.to_numeric(
        forecast.get("normalized_momentum_index"), errors="coerce"
    ).fillna(50.0).clip(0, 100).round(1)

    forecast["listenbrainz_pressure"] = pd.to_numeric(forecast["position"], errors="coerce") - pd.to_numeric(
        forecast.get("listenbrainz_rank"), errors="coerce"
    )
    forecast["listenbrainz_pressure_score"] = (
        50.0 + forecast["listenbrainz_pressure"].fillna(0) * 2.5
    ).clip(0, 100).round(1)
    forecast.loc[~forecast["has_listenbrainz_match"], "listenbrainz_pressure_score"] = 50.0

    play_delta_score = (
        50.0 + pd.to_numeric(forecast.get("listenbrainz_play_change"), errors="coerce").fillna(0) * 2.0
    ).clip(0, 100)
    rank_delta_score = (
        50.0 + pd.to_numeric(forecast.get("listenbrainz_rank_change"), errors="coerce").fillna(0) * 3.0
    ).clip(0, 100)
    forecast["listenbrainz_momentum_score"] = (0.6 * play_delta_score + 0.4 * rank_delta_score).clip(0, 100).round(1)
    forecast.loc[~forecast["has_listenbrainz_match"], "listenbrainz_momentum_score"] = 50.0

    matched_play_share = float(lb_summary.get("matched_play_share", 0.0) or 0.0) if isinstance(lb_summary, dict) else 0.0
    if matched_play_share >= 0.80:
        lb_weight_multiplier = 1.0
    elif matched_play_share >= 0.65:
        lb_weight_multiplier = 0.8
    elif matched_play_share >= 0.50:
        lb_weight_multiplier = 0.6
    else:
        lb_weight_multiplier = 0.4

    # Source-specific counterpart to the Last.fm composite. Last.fm inputs and
    # scores are never joined into this forecast.
    hist_w = 0.55
    momentum_w = 0.20
    pressure_w = 0.15 * lb_weight_multiplier
    lb_momentum_w = 0.10 * lb_weight_multiplier
    hist_w += max(0.0, 1.0 - (hist_w + momentum_w + pressure_w + lb_momentum_w))

    forecast["composite_score"] = (
        hist_w * forecast["historical_score"]
        + momentum_w * forecast["momentum_score_norm"]
        + pressure_w * forecast["listenbrainz_pressure_score"]
        + lb_momentum_w * forecast["listenbrainz_momentum_score"]
    ).clip(0, 100).round(1)
    forecast["forecast_signal"] = forecast.apply(_listenbrainz_composite_signal, axis=1)
    forecast = forecast.sort_values(
        ["composite_score", "historical_score", "position"], ascending=[False, False, True]
    ).reset_index(drop=True)
    forecast["composite_rank"] = forecast.index + 1
    forecast.attrs["listenbrainz_summary"] = lb_summary
    forecast.attrs["previous_listenbrainz_chart_date"] = lb_payload.get("previous_chart_date") if isinstance(lb_payload, dict) else None
    forecast.attrs["listenbrainz_weight_multiplier"] = lb_weight_multiplier
    return forecast, similar


def _format_listenbrainz_composite_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in [
        "listenbrainz_rank", "listenbrainz_plays", "listenbrainz_alias_rows",
        "previous_listenbrainz_rank", "previous_listenbrainz_plays",
        "listenbrainz_rank_change", "listenbrainz_play_change",
    ]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    for col in [
        "listenbrainz_pressure", "historical_score", "momentum_score_norm",
        "listenbrainz_pressure_score", "listenbrainz_momentum_score", "composite_score",
        "expected_next_position", "dropout_risk", "top10_probability",
    ]:
        if col in out.columns:
            if col in ["dropout_risk", "top10_probability"]:
                out[col] = (pd.to_numeric(out[col], errors="coerce") * 100).round(1).astype(str) + "%"
            else:
                out[col] = pd.to_numeric(out[col], errors="coerce").round(1)
    if "listenbrainz_play_share" in out.columns:
        out["listenbrainz_play_share"] = (
            pd.to_numeric(out["listenbrainz_play_share"], errors="coerce") * 100
        ).round(1).astype(str) + "%"
    if "move" in out.columns:
        out["move"] = out["move"].apply(_format_movement)
    return out


def _render_listenbrainz_composite_forecast_lab(top_n: int) -> None:
    st.markdown("### ListenBrainz Composite Forecast Model")
    st.caption(
        "Combines the historical neighbor forecast, Momentum Index, ListenBrainz rank pressure, and "
        "ListenBrainz week-over-week movement. The ListenBrainz archive includes listening history "
        "imported through ListenBrainz's Last.fm importer, so those listens are already represented "
        "in this source."
    )

    chart = load_analytics_base()
    if chart.empty:
        st.info("No chart data is available in the database yet.")
        return
    chart_dates = sorted(chart["chart_date"].dropna().unique())
    if len(chart_dates) < 8:
        st.info("ListenBrainz Composite Forecast needs several historical chart weeks before it can compare similar past cases.")
        return

    controls = st.columns([1.4, 1.0])
    date_labels = [pd.to_datetime(d).strftime("%Y-%m-%d") for d in chart_dates]
    selected_label = controls[0].selectbox(
        "Forecast from chart week", date_labels, index=len(date_labels) - 1,
        key="forecast_lab_listenbrainz_composite_chart_date"
    )
    max_neighbors = int(controls[1].slider(
        "Similar cases per song", 25, 250, 125, 25,
        key="forecast_lab_listenbrainz_composite_neighbors"
    ))
    selected_date = pd.to_datetime(selected_label)

    try:
        composite, _similar = _build_listenbrainz_composite_forecast(chart, selected_date, max_neighbors=max_neighbors)
    except Exception as exc:
        st.error(f"ListenBrainz composite data could not be loaded ({type(exc).__name__}). Check the [listenbrainz_r2] Streamlit secrets and R2 read token.")
        return
    if composite.empty:
        st.info("Not enough earlier chart history exists before this selected week to build a ListenBrainz composite forecast.")
        return

    summary = composite.attrs.get("listenbrainz_summary", {}) or {}
    prev_date = composite.attrs.get("previous_listenbrainz_chart_date")
    weight_mult = float(composite.attrs.get("listenbrainz_weight_multiplier", 1.0) or 1.0)
    top_row = composite.iloc[0]
    render_kpis([
        ("Forecast week", selected_label),
        ("Composite leader", top_row.get("title", "—")),
        ("Leader score", f"{float(top_row.get('composite_score', 0.0)):.1f}"),
        ("Matched listen share", f"{float(summary.get('matched_play_share', 0.0) or 0.0):.1%}"),
        ("ListenBrainz prior week", prev_date or "—"),
        ("ListenBrainz weight", f"{weight_mult:.0%}"),
    ])

    display_cols = [
        "composite_rank", "title", "artist", "position", "last_week_position", "move", "weeks_on_chart",
        "listenbrainz_rank", "listenbrainz_plays", "listenbrainz_pressure",
        "listenbrainz_rank_change", "listenbrainz_play_change", "historical_score",
        "momentum_score_norm", "listenbrainz_pressure_score", "listenbrainz_momentum_score",
        "composite_score", "forecast_signal",
    ]
    st.markdown("**ListenBrainz composite forecast ranking**")
    _display_df(_format_listenbrainz_composite_columns(composite), display_cols)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Helped most by ListenBrainz**")
        helped = composite.loc[composite["has_listenbrainz_match"]].copy()
        if helped.empty:
            st.caption("No matched ListenBrainz rows are available for this chart week.")
        else:
            helped["listenbrainz_lift"] = (
                0.15 * (helped["listenbrainz_pressure_score"] - 50.0)
                + 0.10 * (helped["listenbrainz_momentum_score"] - 50.0)
            ).round(1)
            helped = helped.sort_values(
                ["listenbrainz_lift", "listenbrainz_plays"], ascending=[False, False]
            ).head(top_n)
            _display_df(_format_listenbrainz_composite_columns(helped), [
                "title", "artist", "position", "listenbrainz_rank", "listenbrainz_plays",
                "listenbrainz_pressure", "listenbrainz_rank_change", "listenbrainz_play_change",
                "listenbrainz_lift", "composite_score",
            ])

        st.markdown("**ListenBrainz movers**")
        movers = composite.loc[
            composite["has_listenbrainz_match"] & composite["previous_listenbrainz_rank"].notna()
        ].copy()
        if movers.empty:
            st.caption("No previous ListenBrainz week is available for these matched chart songs.")
        else:
            movers["abs_rank_change"] = pd.to_numeric(movers["listenbrainz_rank_change"], errors="coerce").abs()
            movers["abs_play_change"] = pd.to_numeric(movers["listenbrainz_play_change"], errors="coerce").abs()
            movers = movers.sort_values(
                ["abs_rank_change", "abs_play_change", "listenbrainz_plays"],
                ascending=[False, False, False],
            ).head(top_n)
            _display_df(_format_listenbrainz_composite_columns(movers), [
                "title", "artist", "position", "listenbrainz_rank", "previous_listenbrainz_rank",
                "listenbrainz_rank_change", "listenbrainz_plays", "previous_listenbrainz_plays",
                "listenbrainz_play_change", "listenbrainz_momentum_score",
            ])

    with c2:
        st.markdown("**Softened most by ListenBrainz**")
        hurt = composite.loc[composite["has_listenbrainz_match"]].copy()
        if hurt.empty:
            st.caption("No matched ListenBrainz rows are available for this chart week.")
        else:
            hurt["listenbrainz_drag"] = (
                0.15 * (hurt["listenbrainz_pressure_score"] - 50.0)
                + 0.10 * (hurt["listenbrainz_momentum_score"] - 50.0)
            ).round(1)
            hurt = hurt.sort_values(
                ["listenbrainz_drag", "listenbrainz_plays"], ascending=[True, False]
            ).head(top_n)
            _display_df(_format_listenbrainz_composite_columns(hurt), [
                "title", "artist", "position", "listenbrainz_rank", "listenbrainz_plays",
                "listenbrainz_pressure", "listenbrainz_rank_change", "listenbrainz_play_change",
                "listenbrainz_drag", "composite_score",
            ])

    if selected_date < max(pd.to_datetime(chart_dates)):
        compare = composite.merge(
            chart.loc[chart["chart_date"] == selected_date, [
                "title", "artist", "position", "next_position", "dropped_out_next_week"
            ]],
            on=["title", "artist", "position"],
            how="left",
        )
        compare["rank_error"] = (
            pd.to_numeric(compare["expected_next_position"], errors="coerce")
            - pd.to_numeric(compare["next_position"], errors="coerce")
        ).abs()
        st.markdown("### ListenBrainz composite backtest detail")
        _display_df(
            _format_listenbrainz_composite_columns(compare.sort_values("composite_rank")),
            ["composite_rank", "title", "artist", "position", "expected_next_position", "next_position", "rank_error", "dropout_risk", "composite_score", "forecast_signal"],
        )


def _build_composite_forecast(chart: pd.DataFrame, selected_date: pd.Timestamp, max_neighbors: int) -> tuple[pd.DataFrame, pd.DataFrame]:
    forecast, similar = _forecast_for_chart_date(chart, selected_date, max_neighbors=max_neighbors)
    if forecast.empty:
        return forecast, similar

    selected_label = pd.to_datetime(selected_date).strftime("%Y-%m-%d")
    momentum = load_momentum_index_base()
    if not momentum.empty:
        momentum_week = momentum.loc[momentum["chart_date"].dt.strftime("%Y-%m-%d") == selected_label, [
            "entry_id", "canonical_song_id", "song_key", "normalized_momentum_index", "raw_momentum_index", "momentum_type"
        ]].copy()
        forecast = forecast.merge(
            momentum_week,
            on=[c for c in ["entry_id", "canonical_song_id", "song_key"] if c in forecast.columns and c in momentum_week.columns],
            how="left",
        )
    else:
        forecast["normalized_momentum_index"] = pd.NA
        forecast["raw_momentum_index"] = pd.NA
        forecast["momentum_type"] = ""

    lfm_payload = load_lastfm_composite_signals(selected_label)
    lfm_summary = lfm_payload.get("summary", {}) if isinstance(lfm_payload, dict) else {}
    lfm = lfm_payload.get("signals", pd.DataFrame()) if isinstance(lfm_payload, dict) else pd.DataFrame()
    if not isinstance(lfm, pd.DataFrame):
        lfm = pd.DataFrame()

    if not lfm.empty and "canonical_song_id" in forecast.columns:
        forecast = forecast.merge(lfm, on="canonical_song_id", how="left")
    else:
        for col in ["lastfm_rank", "lastfm_plays", "lastfm_play_share", "previous_lastfm_rank", "previous_lastfm_plays", "lastfm_rank_change", "lastfm_play_change"]:
            forecast[col] = pd.NA

    forecast["has_lastfm_match"] = forecast["lastfm_rank"].notna() if "lastfm_rank" in forecast.columns else False
    forecast["historical_score"] = forecast.apply(_historical_forecast_score, axis=1).round(1)
    forecast["momentum_score_norm"] = pd.to_numeric(forecast.get("normalized_momentum_index"), errors="coerce").fillna(50.0).clip(0, 100).round(1)

    forecast["lastfm_pressure"] = pd.to_numeric(forecast["position"], errors="coerce") - pd.to_numeric(forecast.get("lastfm_rank"), errors="coerce")
    forecast["lastfm_pressure_score"] = (50.0 + forecast["lastfm_pressure"].fillna(0) * 2.5).clip(0, 100).round(1)
    forecast.loc[~forecast["has_lastfm_match"], "lastfm_pressure_score"] = 50.0

    play_delta_score = (50.0 + pd.to_numeric(forecast.get("lastfm_play_change"), errors="coerce").fillna(0) * 2.0).clip(0, 100)
    rank_delta_score = (50.0 + pd.to_numeric(forecast.get("lastfm_rank_change"), errors="coerce").fillna(0) * 3.0).clip(0, 100)
    forecast["lastfm_momentum_score"] = (0.6 * play_delta_score + 0.4 * rank_delta_score).clip(0, 100).round(1)
    forecast.loc[~forecast["has_lastfm_match"], "lastfm_momentum_score"] = 50.0

    # Let Last.fm nudge less when the selected week has weaker matched play coverage.
    matched_play_share = float(lfm_summary.get("matched_play_share", 0.0) or 0.0) if isinstance(lfm_summary, dict) else 0.0
    if matched_play_share >= 0.80:
        lfm_weight_multiplier = 1.0
    elif matched_play_share >= 0.65:
        lfm_weight_multiplier = 0.8
    elif matched_play_share >= 0.50:
        lfm_weight_multiplier = 0.6
    else:
        lfm_weight_multiplier = 0.4

    hist_w = 0.55
    momentum_w = 0.20
    pressure_w = 0.15 * lfm_weight_multiplier
    lfm_momentum_w = 0.10 * lfm_weight_multiplier
    leftover = 1.0 - (hist_w + momentum_w + pressure_w + lfm_momentum_w)
    hist_w += max(0.0, leftover)

    forecast["composite_score"] = (
        hist_w * forecast["historical_score"]
        + momentum_w * forecast["momentum_score_norm"]
        + pressure_w * forecast["lastfm_pressure_score"]
        + lfm_momentum_w * forecast["lastfm_momentum_score"]
    ).clip(0, 100).round(1)
    forecast["forecast_signal"] = forecast.apply(_composite_signal, axis=1)
    forecast = forecast.sort_values(["composite_score", "historical_score", "position"], ascending=[False, False, True]).reset_index(drop=True)
    forecast["composite_rank"] = forecast.index + 1
    forecast.attrs["lastfm_summary"] = lfm_summary
    forecast.attrs["previous_lastfm_chart_date"] = lfm_payload.get("previous_chart_date") if isinstance(lfm_payload, dict) else None
    forecast.attrs["lastfm_weight_multiplier"] = lfm_weight_multiplier
    return forecast, similar


def _format_composite_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for col in ["lastfm_rank", "lastfm_plays", "previous_lastfm_rank", "previous_lastfm_plays", "lastfm_rank_change", "lastfm_play_change"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
    for col in ["lastfm_pressure", "historical_score", "momentum_score_norm", "lastfm_pressure_score", "lastfm_momentum_score", "composite_score", "expected_next_position", "dropout_risk", "top10_probability"]:
        if col in out.columns:
            if col in ["dropout_risk", "top10_probability"]:
                out[col] = (pd.to_numeric(out[col], errors="coerce") * 100).round(1).astype(str) + "%"
            else:
                out[col] = pd.to_numeric(out[col], errors="coerce").round(1)
    if "lastfm_play_share" in out.columns:
        out["lastfm_play_share"] = (pd.to_numeric(out["lastfm_play_share"], errors="coerce") * 100).round(1).astype(str) + "%"
    if "move" in out.columns:
        out["move"] = out["move"].apply(_format_movement)
    return out


def _render_composite_forecast_lab(top_n: int) -> None:
    st.markdown("### Composite Forecast Model")
    st.caption(
        "Combines the historical neighbor forecast, Momentum Index, Last.fm rank pressure, "
        "and Last.fm week-over-week movement. Last.fm contributes less when matched play coverage is weaker."
    )

    chart = load_analytics_base()
    if chart.empty:
        st.info("No chart data is available in the database yet.")
        return
    chart_dates = sorted(chart["chart_date"].dropna().unique())
    if len(chart_dates) < 8:
        st.info("Composite Forecast needs several historical chart weeks before it can compare similar past cases.")
        return

    controls = st.columns([1.4, 1.0])
    date_labels = [pd.to_datetime(d).strftime("%Y-%m-%d") for d in chart_dates]
    selected_label = controls[0].selectbox("Forecast from chart week", date_labels, index=len(date_labels) - 1, key="forecast_lab_composite_chart_date")
    max_neighbors = int(controls[1].slider("Similar cases per song", 25, 250, 125, 25, key="forecast_lab_composite_neighbors"))
    selected_date = pd.to_datetime(selected_label)

    composite, _similar = _build_composite_forecast(chart, selected_date, max_neighbors=max_neighbors)
    if composite.empty:
        st.info("Not enough earlier chart history exists before this selected week to build a composite forecast.")
        return

    summary = composite.attrs.get("lastfm_summary", {}) or {}
    prev_lfm_date = composite.attrs.get("previous_lastfm_chart_date")
    weight_mult = float(composite.attrs.get("lastfm_weight_multiplier", 1.0) or 1.0)
    top_row = composite.iloc[0]
    render_kpis([
        ("Forecast week", selected_label),
        ("Composite leader", top_row.get("title", "—")),
        ("Leader score", f"{float(top_row.get('composite_score', 0.0)):.1f}"),
        ("Matched play share", f"{float(summary.get('matched_play_share', 0.0) or 0.0):.1%}"),
        ("Last.fm prior week", prev_lfm_date or "—"),
        ("Last.fm weight", f"{weight_mult:.0%}"),
    ])

    display_cols = [
        "composite_rank", "title", "artist", "position", "last_week_position", "move", "weeks_on_chart",
        "lastfm_rank", "lastfm_plays", "lastfm_pressure", "lastfm_rank_change", "lastfm_play_change",
        "historical_score", "momentum_score_norm", "lastfm_pressure_score", "lastfm_momentum_score",
        "composite_score", "forecast_signal",
    ]
    st.markdown("**Composite forecast ranking**")
    _display_df(_format_composite_columns(composite), display_cols)

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Model agreement**")
        agreement = composite.sort_values(["forecast_signal", "composite_score"], ascending=[True, False]).copy()
        _display_df(
            _format_composite_columns(agreement.head(top_n)),
            ["forecast_signal", "title", "artist", "position", "historical_score", "momentum_score_norm", "lastfm_pressure_score", "lastfm_momentum_score", "composite_score"],
        )

        st.markdown("**Helped most by Last.fm**")
        helped = composite.loc[composite["has_lastfm_match"]].copy()
        if helped.empty:
            st.caption("No matched Last.fm rows are available for the selected chart week.")
        else:
            helped["lastfm_lift"] = (
                (0.15 * (helped["lastfm_pressure_score"] - 50.0))
                + (0.10 * (helped["lastfm_momentum_score"] - 50.0))
            ).round(1)
            helped = helped.sort_values(["lastfm_lift", "lastfm_plays"], ascending=[False, False]).head(top_n)
            _display_df(_format_composite_columns(helped), ["title", "artist", "position", "lastfm_rank", "lastfm_plays", "lastfm_pressure", "lastfm_rank_change", "lastfm_play_change", "lastfm_lift", "composite_score"])

    with c2:
        st.markdown("**Softened most by Last.fm**")
        hurt = composite.loc[composite["has_lastfm_match"]].copy()
        if hurt.empty:
            st.caption("No matched Last.fm rows are available for the selected chart week.")
        else:
            hurt["lastfm_drag"] = (
                (0.15 * (hurt["lastfm_pressure_score"] - 50.0))
                + (0.10 * (hurt["lastfm_momentum_score"] - 50.0))
            ).round(1)
            hurt = hurt.sort_values(["lastfm_drag", "lastfm_plays"], ascending=[True, False]).head(top_n)
            _display_df(_format_composite_columns(hurt), ["title", "artist", "position", "lastfm_rank", "lastfm_plays", "lastfm_pressure", "lastfm_rank_change", "lastfm_play_change", "lastfm_drag", "composite_score"])

        st.markdown("**Last.fm movers**")
        movers = composite.loc[composite["has_lastfm_match"] & composite["previous_lastfm_rank"].notna()].copy()
        if movers.empty:
            st.caption("No previous Last.fm week is available for these matched chart songs.")
        else:
            movers["abs_rank_change"] = pd.to_numeric(movers["lastfm_rank_change"], errors="coerce").abs()
            movers["abs_play_change"] = pd.to_numeric(movers["lastfm_play_change"], errors="coerce").abs()
            movers = movers.sort_values(["abs_rank_change", "abs_play_change", "lastfm_plays"], ascending=[False, False, False]).head(top_n)
            _display_df(_format_composite_columns(movers), ["title", "artist", "position", "lastfm_rank", "previous_lastfm_rank", "lastfm_rank_change", "lastfm_plays", "previous_lastfm_plays", "lastfm_play_change", "lastfm_momentum_score"])

    if selected_date < max(pd.to_datetime(chart_dates)):
        compare = composite.merge(
            chart.loc[chart["chart_date"] == selected_date, ["title", "artist", "position", "next_position", "dropped_out_next_week"]],
            on=["title", "artist", "position"],
            how="left",
        )
        compare["rank_error"] = (pd.to_numeric(compare["expected_next_position"], errors="coerce") - pd.to_numeric(compare["next_position"], errors="coerce")).abs()
        st.markdown("### Composite backtest detail")
        _display_df(
            _format_composite_columns(compare.sort_values("composite_rank")),
            ["composite_rank", "title", "artist", "position", "expected_next_position", "next_position", "rank_error", "dropout_risk", "composite_score", "forecast_signal"],
        )

def _render_forecast_lab(pkg: dict[str, pd.DataFrame], top_n: int) -> None:
    chart = pkg["chart"]
    if chart.empty:
        st.info("No chart rows available for forecasting.")
        return

    chart_dates = sorted(chart["chart_date"].dropna().unique())
    if len(chart_dates) < 8:
        st.info("Forecast Lab needs several historical chart weeks before it can compare similar past cases.")
        return

    latest_date = chart_dates[-1]
    st.markdown("### Next Week Predictor")
    st.caption(
        "This forecast compares each song on the selected chart with similar historical chart situations. "
        "It estimates movement and dropout risk for current songs, but it does not guess brand-new debuts because play-count inputs are not in the database."
    )

    controls = st.columns([1.4, 1.0, 1.0])
    date_labels = [pd.to_datetime(d).strftime("%Y-%m-%d") for d in chart_dates]
    selected_label = controls[0].selectbox("Forecast from chart week", date_labels, index=len(date_labels) - 1, key="forecast_lab_chart_date")
    max_neighbors = int(controls[1].slider("Similar cases per song", 25, 250, 125, 25, key="forecast_lab_neighbors"))
    show_similar = controls[2].checkbox("Show similar-case samples", value=False, key="forecast_lab_show_similar")
    selected_date = pd.to_datetime(selected_label)

    forecast, similar = _forecast_for_chart_date(chart, selected_date, max_neighbors=max_neighbors)
    if forecast.empty:
        st.info("Not enough earlier chart history exists before this selected week to build a forecast.")
        return

    current_rows = chart.loc[chart["chart_date"] == selected_date]
    avg_dropout = forecast["dropout_risk"].mean()
    expected_unknown_slots = int(round(forecast["dropout_risk"].sum()))
    top_contender = forecast.sort_values(["num1_hold_score", "num1_probability", "expected_next_position"], ascending=[False, False, True]).head(1)
    long_watch = forecast.loc[forecast["long_reign_watch"].ne("No")].sort_values(
        ["long_reign_probability", "current_num1_streak"], ascending=[False, False]
    ).head(1)
    render_kpis([
        ("Forecast week", selected_date.strftime("%Y-%m-%d")),
        ("Songs evaluated", int(len(current_rows))),
        ("Expected unknown slots", expected_unknown_slots),
        ("Avg dropout risk", f"{avg_dropout * 100:.1f}%"),
        ("Top #1 contender", top_contender["title"].iloc[0] if not top_contender.empty else "—"),
        ("Long-reign watch", long_watch["long_reign_watch"].iloc[0] if not long_watch.empty else "No"),
    ])

    st.markdown("**Projected current-song order for next week**")
    projection = forecast.sort_values("projected_rank").copy()
    _display_df(
        _format_probability_columns(projection),
        [
            "projected_rank", "title", "artist", "position", "last_week_position", "move", "weeks_on_chart", "current_num1_streak",
            "expected_next_position", "dropout_risk", "up_probability", "top10_probability", "num1_probability", "num1_hold_score", "long_reign_probability", "long_reign_watch", "forecast_note", "similar_cases",
        ],
    )
    st.caption(f"Expected unknown debut/re-entry/dropout replacement slots next week: about {expected_unknown_slots}. Those titles are intentionally not guessed.")

    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**#1 contenders**")
        contenders = forecast.sort_values(["num1_hold_score", "num1_probability", "top5_probability", "expected_next_position"], ascending=[False, False, False, True]).head(top_n)
        _display_df(
            _format_probability_columns(contenders),
            ["title", "artist", "position", "current_num1_streak", "expected_next_position", "num1_probability", "num1_hold_score", "long_reign_probability", "long_reign_watch", "top5_probability", "momentum_score", "similar_cases"],
        )
        st.markdown("**Long-reign watch**")
        reign_watch = forecast.loc[forecast["current_num1_streak"] > 0].sort_values(
            ["long_reign_probability", "current_num1_streak", "num1_hold_score"],
            ascending=[False, False, False],
        ).head(top_n)
        _display_df(
            _format_probability_columns(reign_watch),
            ["title", "artist", "position", "current_num1_streak", "num1_probability", "num1_hold_score", "long_reign_probability", "long_reign_watch", "long_reigns_started_this_year"],
        )
        st.markdown("**Top 10 watch**")
        top10_watch = forecast.loc[(forecast["position"] > 10) | (forecast["top10_probability"] < 0.75)].sort_values("top10_probability", ascending=False).head(top_n)
        _display_df(
            _format_probability_columns(top10_watch),
            ["title", "artist", "position", "expected_next_position", "top10_probability", "dropout_risk", "forecast_note"],
        )
    with c2:
        st.markdown("**Dropout watch**")
        dropouts = forecast.sort_values(["dropout_risk", "position"], ascending=[False, False]).head(top_n)
        _display_df(
            _format_probability_columns(dropouts),
            ["title", "artist", "position", "weeks_on_chart", "move", "dropout_risk", "stay_probability", "similar_cases"],
        )
        st.markdown("**Momentum scores**")
        momentum = forecast.sort_values("momentum_score", ascending=False).head(top_n)
        _display_df(
            _format_probability_columns(momentum),
            ["title", "artist", "position", "move", "weeks_on_chart", "momentum_score", "up_probability", "top10_probability", "dropout_risk"],
        )

    if selected_date < latest_date:
        compare = forecast.merge(
            chart.loc[chart["chart_date"] == selected_date, ["title", "artist", "position", "next_position", "dropped_out_next_week"]],
            on=["title", "artist", "position"],
            how="left",
        )
        present_actual = compare.loc[compare["next_position"].notna()].copy()
        avg_error = float((present_actual["expected_next_position"] - present_actual["next_position"]).abs().mean()) if not present_actual.empty else float("nan")
        actual_num1 = compare.loc[compare["next_position"] == 1, "title"].head(1)
        predicted_num1 = contenders["title"].head(1)
        top3_titles = set(contenders["title"].head(3).tolist())
        st.markdown("### Backtest against the actual next week")
        render_kpis([
            ("Avg rank error", f"{avg_error:.2f}" if pd.notna(avg_error) else "—"),
            ("Predicted #1", predicted_num1.iloc[0] if not predicted_num1.empty else "—"),
            ("Actual #1", actual_num1.iloc[0] if not actual_num1.empty else "—"),
            ("Actual #1 in top 3 contenders", "Yes" if (not actual_num1.empty and actual_num1.iloc[0] in top3_titles) else "No"),
        ])
        compare["rank_error"] = (compare["expected_next_position"] - compare["next_position"]).abs()
        st.markdown("**Backtest detail**")
        _display_df(
            _format_probability_columns(compare.sort_values(["projected_rank", "position"])),
            ["projected_rank", "title", "artist", "position", "expected_next_position", "next_position", "rank_error", "dropout_risk", "dropped_out_next_week"],
        )

    if show_similar and not similar.empty:
        st.markdown("### Similar-case samples")
        options_df = forecast.sort_values("position").copy()
        options_df["label"] = options_df["title"].astype(str) + " — " + options_df["artist"].astype(str)
        sample_source = st.selectbox("Choose current song", options_df["label"].tolist(), key="forecast_lab_similar_song")
        sample_title = sample_source.split(" — ", 1)[0]
        sample = similar.loc[similar["source_title"] == sample_title].copy()
        _display_df(
            sample,
            ["source_current_position", "source_title", "chart_date", "title", "artist", "position", "move", "weeks_on_chart", "next_position", "dropped_out_next_week", "similarity_score"],
        )


def _render_overview(pkg: dict[str, pd.DataFrame], top_n: int) -> None:
    weekly = pkg["weekly"]
    chart = pkg["chart"]
    if chart.empty or weekly.empty:
        st.info("No analytics rows available for the selected filters.")
        return
    render_kpis([
        ("Unique songs", int(chart["song_key"].nunique())),
        ("Unique artists", int(chart["artist_key"].dropna().nunique())),
        ("Avg debuts/week", f"{weekly['debuts'].mean():.2f}"),
        ("Avg re-entries/week", f"{weekly['reentries'].mean():.2f}"),
        ("Avg dropouts/week", f"{weekly['dropouts'].mean():.2f}"),
        ("Avg movement", f"{weekly['avg_abs_move'].mean():.2f}"),
        ("Avg chart age", f"{weekly['avg_chart_age'].mean():.2f}"),
        ("Avg Top 10 age", f"{weekly['avg_top10_age'].mean():.2f}"),
    ])
    st.markdown("**Turnover over time**")
    st.line_chart(weekly.set_index("chart_date")[["debuts", "reentries", "dropouts"]], width="stretch")
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Average movement over time**")
        st.line_chart(weekly.set_index("chart_date")[["avg_abs_move"]], width="stretch")
        st.markdown("**Average chart age over time**")
        st.line_chart(weekly.set_index("chart_date")[["avg_chart_age"]], width="stretch")
    with c2:
        st.markdown("**Average Top 10 age over time**")
        st.line_chart(weekly.set_index("chart_date")[["avg_top10_age"]], width="stretch")
        st.markdown("**Top 10 churn over time**")
        st.line_chart(weekly.set_index("chart_date")[["top10_churn"]], width="stretch")
    t1, t2, t3 = st.columns(3)
    with t1:
        st.markdown("**Highest-turnover weeks**")
        _display_df(weekly.sort_values(["turnover_total", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "debuts", "reentries", "dropouts", "turnover_total", "avg_abs_move"])
    with t2:
        st.markdown("**Oldest chart weeks**")
        _display_df(weekly.sort_values(["avg_chart_age", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "avg_chart_age", "median_chart_age", "avg_top10_age"])
    with t3:
        st.markdown("**Freshest chart weeks**")
        _display_df(weekly.sort_values(["avg_chart_age", "chart_date"], ascending=[True, False]).head(top_n), ["chart_date", "avg_chart_age", "median_chart_age", "avg_top10_age"])


def _render_movement(pkg: dict[str, pd.DataFrame], top_n: int) -> None:
    chart = pkg["chart"]
    weekly = pkg["weekly"]
    valid_moves = chart.loc[chart["move"].notna()].copy()
    if weekly.empty:
        st.info("No movement data available for the selected filters.")
        return
    biggest_jump = valid_moves.sort_values(["move", "chart_date"], ascending=[False, False]).head(1)
    biggest_fall = valid_moves.sort_values(["move", "chart_date"], ascending=[True, False]).head(1)
    render_kpis([
        ("Biggest jump", f"{int(biggest_jump['move'].iloc[0]):+d}" if not biggest_jump.empty else "—"),
        ("Biggest fall", f"{int(biggest_fall['move'].iloc[0]):+d}" if not biggest_fall.empty else "—"),
        ("Avg up movers/week", f"{weekly['upward_movers'].mean():.2f}"),
        ("Avg down movers/week", f"{weekly['downward_movers'].mean():.2f}"),
        ("Avg holds/week", f"{weekly['holds'].mean():.2f}"),
        ("Avg Top 10 churn", f"{weekly['top10_churn'].mean():.2f}"),
    ])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Average absolute movement by week**")
        st.line_chart(weekly.set_index("chart_date")[["avg_abs_move"]], width="stretch")
        st.markdown("**Debuts / re-entries / dropouts over time**")
        st.line_chart(weekly.set_index("chart_date")[["debuts", "reentries", "dropouts"]], width="stretch")
    with c2:
        st.markdown("**Movement size distribution**")
        hist = valid_moves["abs_move"].value_counts().sort_index().rename_axis("abs_move").reset_index(name="count")
        if not hist.empty:
            st.bar_chart(hist.set_index("abs_move")[["count"]], width="stretch")
        st.markdown("**Top 10 churn over time**")
        st.line_chart(weekly.set_index("chart_date")[["top10_churn"]], width="stretch")
    t1, t2 = st.columns(2)
    with t1:
        st.markdown("**Biggest climbs**")
        _display_df(valid_moves.sort_values(["move", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "title", "artist", "last_week_position", "position", "move", "weeks_on_chart"])
        st.markdown("**Most chaotic weeks**")
        _display_df(weekly.sort_values(["avg_abs_move", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "avg_abs_move", "median_abs_move", "debuts", "reentries", "dropouts", "top10_churn"])
    with t2:
        st.markdown("**Biggest falls**")
        _display_df(valid_moves.sort_values(["move", "chart_date"], ascending=[True, False]).head(top_n), ["chart_date", "title", "artist", "last_week_position", "position", "move", "weeks_on_chart"])
        st.markdown("**Most stable weeks**")
        _display_df(weekly.sort_values(["avg_abs_move", "chart_date"], ascending=[True, False]).head(top_n), ["chart_date", "avg_abs_move", "median_abs_move", "debuts", "reentries", "dropouts", "top10_churn"])


def _render_longevity(pkg: dict[str, pd.DataFrame], top_n: int) -> None:
    songs = pkg["songs"]
    chart = pkg["chart"]
    if songs.empty:
        st.info("No song-summary rows available for the selected filters.")
        return

    trajectory_all = load_trajectory_summary()
    trajectory = trajectory_all.loc[trajectory_all["song_key"].isin(set(songs["song_key"].tolist()))].copy() if not trajectory_all.empty else pd.DataFrame()
    trajectory_columns = [
        "song_key", "peak_chart_week", "peak_timing_score", "peak_timing_type",
        "path_quality_score", "path_confidence", "wind_count", "new_peak_wind_count",
        "reentry_wind_count", "best_revival_score", "revival_score", "best_wind_gain",
        "best_wind_start_date", "best_wind_peak_date", "career_trajectory_score",
        "career_trajectory_type", "trajectory_status", "trajectory_version",
        "trajectory_median_weeks",
    ]
    if not trajectory.empty:
        songs = songs.drop(columns=[c for c in trajectory_columns if c != "song_key" and c in songs.columns], errors="ignore")
        songs = songs.merge(trajectory[[c for c in trajectory_columns if c in trajectory.columns]], on="song_key", how="left")

    render_kpis([
        ("Avg run length", f"{songs['total_chart_weeks'].mean():.2f}"),
        ("Median run length", f"{songs['total_chart_weeks'].median():.2f}"),
        ("Avg weeks to peak", f"{songs['weeks_to_peak'].mean():.2f}"),
        ("Longest chart run", int(songs['total_chart_weeks'].max())),
        ("Longest Top 10 run", int(songs['longest_consecutive_top10_run'].max())),
        ("Longest #1 run", int(songs['longest_consecutive_num1_run'].max())),
    ])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Run-length distribution**")
        run_hist = songs["total_chart_weeks"].value_counts().sort_index().rename_axis("weeks").reset_index(name="count")
        st.bar_chart(run_hist.set_index("weeks")[["count"]], width="stretch")
        st.markdown("**Debut position vs eventual peak**")
        scatter = songs[["debut_position", "peak_position"]].dropna().copy()
        st.scatter_chart(scatter, x="debut_position", y="peak_position", width="stretch")
    with c2:
        st.markdown("**Weeks-to-peak distribution**")
        peak_hist = songs["weeks_to_peak"].value_counts().sort_index().rename_axis("weeks_to_peak").reset_index(name="count")
        st.bar_chart(peak_hist.set_index("weeks_to_peak")[["count"]], width="stretch")
        st.markdown("**Peak position vs total run length**")
        scatter2 = songs[["peak_position", "total_chart_weeks"]].dropna().copy()
        st.scatter_chart(scatter2, x="peak_position", y="total_chart_weeks", width="stretch")
    t1, t2 = st.columns(2)
    with t1:
        st.markdown("**Longest chart runs**")
        _display_df(songs.sort_values(["total_chart_weeks", "peak_position"], ascending=[False, True]).head(top_n), ["title", "artist", "debut_position", "peak_position", "total_chart_weeks", "first_chart_date", "last_chart_date"])
        st.markdown("**Longest Top 10 runs**")
        _display_df(songs.sort_values(["longest_consecutive_top10_run", "top10_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "peak_position", "top10_weeks", "longest_consecutive_top10_run"])
        st.markdown("**Longest #1 runs**")
        _display_df(songs.sort_values(["longest_consecutive_num1_run", "num1_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "num1_weeks", "longest_consecutive_num1_run", "peak_date"])
    with t2:
        st.markdown("**Most re-entries**")
        _display_df(songs.sort_values(["reentry_count", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "reentry_count", "total_chart_weeks", "peak_position"])
        st.markdown("**Longest climb to peak**")
        _display_df(songs.sort_values(["weeks_to_peak", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "debut_position", "peak_position", "peak_chart_week", "weeks_to_peak", "total_chart_weeks"])
        st.markdown("**Longest post-peak survival**")
        _display_df(songs.sort_values(["post_peak_weeks", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "peak_position", "peak_date", "post_peak_weeks", "total_chart_weeks"])

    st.divider()
    st.markdown("### Trajectory")
    benchmark = load_trajectory_benchmark()
    benchmark_weeks = float(benchmark.get("median_weeks") or 10.0)
    benchmark_label = f"{benchmark_weeks:g} weeks"
    st.caption(
        f"Trajectory Score v{benchmark.get('version', TRAJECTORY_VERSION)} uses the all-history median run of {benchmark_label} across "
        f"{int(benchmark.get('song_count') or 0):,} songs. Peak Timing is +10 for a debut-week peak, 0 when the peak arrives in the median run week, "
        "and bottoms at -10 near twice the median. Career Trajectory = 50% Peak Timing + 30% Path Quality + 20% Revival."
    )

    if trajectory.empty:
        st.info("No all-history trajectory rows matched the selected Analytics filters.")
    else:
        render_kpis([
            ("Median benchmark", benchmark_label),
            ("Avg peak timing", _format_signed_score(trajectory["peak_timing_score"].mean())),
            ("Median career trajectory", _format_signed_score(trajectory["career_trajectory_score"].median())),
            ("Songs with another wind", int(trajectory["wind_count"].gt(0).sum())),
            ("Songs with 2+ later winds", int(trajectory["wind_count"].ge(2).sum())),
            ("Active / provisional", int(trajectory["trajectory_status"].eq("Provisional — active").sum())),
        ])

        tc1, tc2 = st.columns(2)
        with tc1:
            st.markdown("**Peak Timing Score distribution**")
            timing_hist = trajectory.assign(score_bucket=trajectory["peak_timing_score"].round(0).astype("Int64")).groupby("score_bucket", dropna=True).size().rename("count").reset_index()
            st.bar_chart(timing_hist.set_index("score_bucket")[["count"]], width="stretch")
            st.markdown("**Highest Career Trajectory Scores**")
            high = trajectory.sort_values(["career_trajectory_score", "peak_timing_score", "total_chart_weeks"], ascending=[False, False, False]).head(top_n).copy()
            for col in ["career_trajectory_score", "peak_timing_score", "path_quality_score", "revival_score"]:
                high[col] = high[col].map(_format_signed_score)
            _display_df(high, ["title", "artist", "career_trajectory_score", "career_trajectory_type", "peak_timing_score", "path_quality_score", "revival_score", "wind_count", "total_chart_weeks", "trajectory_status"])
        with tc2:
            st.markdown("**Career Trajectory Score distribution**")
            career_hist = trajectory.assign(score_bucket=trajectory["career_trajectory_score"].round(0).astype("Int64")).groupby("score_bucket", dropna=True).size().rename("count").reset_index()
            st.bar_chart(career_hist.set_index("score_bucket")[["count"]], width="stretch")
            st.markdown("**Deepest slow burns by Peak Timing**")
            slow = trajectory.sort_values(["peak_timing_score", "peak_chart_week", "total_chart_weeks"], ascending=[True, False, False]).head(top_n).copy()
            for col in ["peak_timing_score", "career_trajectory_score", "path_quality_score", "revival_score"]:
                slow[col] = slow[col].map(_format_signed_score)
            _display_df(slow, ["title", "artist", "peak_position", "peak_chart_week", "peak_timing_score", "career_trajectory_score", "wind_count", "total_chart_weeks"])

        wt1, wt2 = st.columns(2)
        with wt1:
            st.markdown("**Most second / third winds**")
            winds = trajectory.loc[trajectory["wind_count"].gt(0)].sort_values(["wind_count", "best_revival_score", "total_chart_weeks"], ascending=[False, False, False]).head(top_n).copy()
            winds["best_revival_score"] = winds["best_revival_score"].map(_format_signed_score)
            winds["career_trajectory_score"] = winds["career_trajectory_score"].map(_format_signed_score)
            _display_df(winds, ["title", "artist", "wind_count", "sustained_wind_count", "new_peak_wind_count", "reentry_wind_count", "best_wind_gain", "best_wind_near_peak_weeks", "best_revival_score", "career_trajectory_score", "total_chart_weeks"])
        with wt2:
            st.markdown("**Strongest revival components**")
            revivals = trajectory.loc[trajectory["wind_count"].gt(0)].sort_values(["revival_score", "best_wind_gain", "wind_count"], ascending=[False, False, False]).head(top_n).copy()
            for col in ["revival_score", "best_revival_score", "career_trajectory_score"]:
                revivals[col] = revivals[col].map(_format_signed_score)
            _display_df(revivals, ["title", "artist", "revival_score", "best_revival_score", "best_wind_gain", "best_wind_near_peak_weeks", "best_wind_sustained", "wind_count", "sustained_wind_count", "best_wind_start_date", "best_wind_peak_date", "career_trajectory_score"])

        with st.expander(f"How Trajectory Score v{TRAJECTORY_VERSION} is calculated"):
            st.markdown(
                """
- **Peak Timing Score:** `clip(10 - 10 × (peak chart week - 1) ÷ (median run - 1), -10, +10)`.
- **Path Quality:** combines the balance of gaining versus declining weeks, rank points gained versus lost, and the share of the run spent within five positions of the song's peak. Very short runs are shrunk toward zero until they approach the median run length.
- **Another wind:** requires a decline of at least 15 positions followed by a recovery of at least 12 positions. The Wind peak itself must first occur at least three chart weeks after the trough; one- and two-week spikes do not qualify. Re-entry does not bypass these thresholds.
- **Sustained Wind:** a qualifying Wind is marked **Sustained** when the song spends at least five chart weeks within five positions of that Wind peak. A Sustained Wind receives a +1.0 revival bonus, subject to the +10 cap.
- **Revival Score:** uses the strongest detected Wind plus a small capped bonus for additional Winds. Re-entry Winds and Winds that create a new career peak can receive additional credit.
- **Career Trajectory:** `0.50 × Peak Timing + 0.30 × Path Quality + 0.20 × Revival`.
- Scores for songs on the latest chart are marked **Provisional — active** because a later peak or revival can change the career result.
                """
            )

    song_options = songs.sort_values(["artist", "title"])
    labels = {f"{row.title} — {row.artist}": row.song_key for row in song_options.itertuples(index=False)}
    if labels:
        st.markdown("**Song profile explorer**")
        selected = st.selectbox("Choose a song", list(labels.keys()), key="analytics_song_profile")
        key = labels[selected]
        row = songs.loc[songs["song_key"] == key].iloc[0]
        trajectory_row = trajectory.loc[trajectory["song_key"].eq(key)].iloc[0] if not trajectory.empty and trajectory["song_key"].eq(key).any() else None

        latest_momentum = None
        momentum_history = load_momentum_index_base()
        selected_momentum = momentum_history.loc[momentum_history["song_key"].eq(key)].sort_values("chart_date") if not momentum_history.empty else pd.DataFrame()
        if not selected_momentum.empty:
            latest_momentum = selected_momentum.iloc[-1]

        kpis = [
            ("Debut", _fmt_rank(row["debut_position"])),
            ("Peak", _fmt_rank(row["peak_position"])),
            ("Weeks", int(row["total_chart_weeks"])),
            ("Top 10 weeks", int(row["top10_weeks"])),
            ("#1 weeks", int(row["num1_weeks"])),
            ("Re-entries", int(row["reentry_count"])),
        ]
        render_kpis(kpis)

        if trajectory_row is not None:
            render_kpis([
                ("Career Trajectory", _format_signed_score(trajectory_row["career_trajectory_score"])),
                ("Peak Timing", _format_signed_score(trajectory_row["peak_timing_score"])),
                ("Path Quality", _format_signed_score(trajectory_row["path_quality_score"])),
                ("Revival", _format_signed_score(trajectory_row["revival_score"])),
                ("Later winds", int(trajectory_row["wind_count"])),
                ("Latest Weekly Momentum", f"{float(latest_momentum['raw_momentum_index']):.1f}" if latest_momentum is not None and pd.notna(latest_momentum.get("raw_momentum_index")) else "—"),
            ])
            st.caption(
                f"{trajectory_row['career_trajectory_type']} · {trajectory_row['peak_timing_type']} · "
                f"Peak first reached in chart week {int(trajectory_row['peak_chart_week'])} · {trajectory_row['trajectory_status']}"
            )

            wind_events = load_song_wind_events(key)
            if not wind_events.empty:
                st.markdown("**Detected later Winds**")
                wind_display = wind_events.copy()
                wind_display["revival_score"] = wind_display["revival_score"].map(_format_signed_score)
                _display_df(wind_display, ["wind_label", "wind_status", "start_chart_date", "start_position", "peak_chart_date", "peak_position", "positions_recovered", "weeks_to_wind_peak", "near_peak_weeks", "sustained_wind", "new_career_peak", "reentry_revival", "revival_score"])
            else:
                st.caption("No later Wind met the 15-down / 12-up / 3-week minimum rule.")

        history = chart.loc[chart["song_key"] == key, ["chart_date", "position", "last_week_position", "move", "weeks_on_chart", "derived_marker"]].copy().sort_values("chart_date")
        if not history.empty:
            st.line_chart((-history.set_index("chart_date")[["position"]]).rename(columns={"position": "inverted_position"}), width="stretch")
            st.markdown("**Song week-by-week history**")
            _display_df(history, ["chart_date", "position", "last_week_position", "move", "weeks_on_chart", "derived_marker"])


def _render_artists(pkg: dict[str, pd.DataFrame], top_n: int, artist_view: str) -> None:
    artists = pkg["artists"]
    songs = pkg["songs"]
    artist_presence = pkg["artist_presence"]

    if artist_view == "One-Hit Wonders":
        st.markdown("### TC Top 40 One-Hit Wonders")
        st.caption(
            "A hit is a song that peaked #1-#20 and charted at least 20 weeks, "
            "or peaked #21-#40 and charted at least 5 weeks. Strict one-hit wonders have exactly one distinct TC Top 40 song; "
            "One qualifying hit allows additional non-qualifying TC Top 40 songs. This list uses the artist's full TC Top 40 history, "
            "not the selected Analytics date window."
        )

        control_cols = st.columns([1.5, 1.3, 1.0, 1.0])
        wonder_type = control_cols[0].radio(
            "One-Hit Wonder Type",
            ["Strict one-hit wonder", "One qualifying hit"],
            index=0,
            horizontal=True,
            key="analytics_one_hit_type",
            help=(
                "Strict one-hit wonder = exactly one distinct TC Top 40 song, and it qualifies as a hit. "
                "One qualifying hit = exactly one qualifying hit; other non-qualifying TC Top 40 songs are allowed."
            ),
        )
        credit_mode = control_cols[1].radio(
            "Credit mode",
            ["Lead", "All", "Featured"],
            index=0,
            horizontal=True,
            key="analytics_one_hit_credit_mode",
        )
        min_peak = control_cols[2].selectbox(
            "Peak filter",
            ["Any peak", "#1", "Top 5", "Top 10", "Top 20", "#21-#40"],
            index=0,
            key="analytics_one_hit_peak_filter",
        )
        row_limit = int(control_cols[3].slider(
            "Rows", 10, 500, max(25, min(top_n, 100)), 10, key="analytics_one_hit_rows"
        ))

        one_hit = build_one_hit_wonders(credit_mode, wonder_type)
        if one_hit.empty:
            st.info("No qualifying one-hit wonders were found under the selected credit mode.")
            return

        peak_values = pd.to_numeric(one_hit["peak"], errors="coerce")
        if min_peak == "#1":
            one_hit = one_hit.loc[peak_values.eq(1)].copy()
        elif min_peak == "Top 5":
            one_hit = one_hit.loc[peak_values.le(5)].copy()
        elif min_peak == "Top 10":
            one_hit = one_hit.loc[peak_values.le(10)].copy()
        elif min_peak == "Top 20":
            one_hit = one_hit.loc[peak_values.le(20)].copy()
        elif min_peak == "#21-#40":
            one_hit = one_hit.loc[peak_values.ge(21) & peak_values.le(40)].copy()

        if one_hit.empty:
            st.info("No one-hit wonders match the selected peak filter.")
            return

        top_peak = int(one_hit["peak"].min())
        top_qualifying_weeks = int(one_hit["chart_weeks"].max())
        render_kpis([
            ("One-hit wonders", len(one_hit)),
            ("#1 one-hit wonders", int((peak_values.loc[one_hit.index] == 1).sum())),
            ("Top 20 one-hit wonders", int((peak_values.loc[one_hit.index] <= 20).sum())),
            ("Longest qualifying hit", top_qualifying_weeks),
            ("Best peak", _fmt_rank(top_peak)),
        ])

        display = one_hit.head(row_limit).copy().rename(columns={
            "artist": "Artist",
            "title": "Only Qualifying Hit",
            "peak": "Peak",
            "chart_weeks": "Weeks",
            "distinct_songs": "TC Top 40 Songs",
            "first_date": "First Week",
            "last_date": "Last Week",
            "hit_type": "Hit Type",
        })
        display["Peak"] = display["Peak"].map(_fmt_rank)
        _display_df(display[[
            "Artist", "Only Qualifying Hit", "Peak", "Weeks", "TC Top 40 Songs",
            "Hit Type", "First Week", "Last Week",
        ]])
        return

    if artists.empty:
        st.info("No artist-summary rows available for the selected filters.")
        return
    count_cols = [
        "total_chart_weeks",
        "total_top10_weeks",
        "total_num1_weeks",
        "featured_chart_weeks",
        "distinct_songs",
        "max_simultaneous_entries",
        "top10_hits",
        "num1_hits",
    ]
    for col in count_cols:
        if col in artists.columns:
            artists[col] = pd.to_numeric(artists[col], errors="coerce").fillna(0)
    if "artist" in artists.columns:
        artists["artist"] = artists["artist"].fillna(artists["artist_key"].astype(str))

    top_chart_weeks = artists.sort_values(["total_chart_weeks", "artist"], ascending=[False, True]).iloc[0]
    top_top10 = artists.sort_values(["total_top10_weeks", "artist"], ascending=[False, True]).iloc[0]
    top_num1 = artists.sort_values(["total_num1_weeks", "artist"], ascending=[False, True]).iloc[0]
    render_kpis([
        ("Unique artists", int(artists["artist_key"].nunique())),
        ("Avg songs/artist", f"{artists['distinct_songs'].mean():.2f}"),
        ("Avg featured weeks/artist", f"{artists['featured_chart_weeks'].mean():.2f}"),
        ("Max simultaneous entries", int(artists["max_simultaneous_entries"].fillna(0).max())),
        ("Most chart weeks", top_chart_weeks["artist"]),
        ("Most Top 10 weeks", top_top10["artist"]),
        ("Most #1 weeks", top_num1["artist"]),
    ])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Top artists by chart weeks**")
        st.bar_chart(artists.sort_values("total_chart_weeks", ascending=False).head(min(top_n, 20)).set_index("artist")[["total_chart_weeks"]], width="stretch")
        st.markdown("**Top artists by distinct songs (lead + featured)**")
        st.bar_chart(artists.sort_values("distinct_songs", ascending=False).head(min(top_n, 20)).set_index("artist")[["distinct_songs"]], width="stretch")
    with c2:
        st.markdown("**Top artists by Top 10 weeks**")
        st.bar_chart(artists.sort_values("total_top10_weeks", ascending=False).head(min(top_n, 20)).set_index("artist")[["total_top10_weeks"]], width="stretch")
        st.markdown("**Top artists by #1 weeks**")
        st.bar_chart(artists.sort_values("total_num1_weeks", ascending=False).head(min(top_n, 20)).set_index("artist")[["total_num1_weeks"]], width="stretch")
    t1, t2 = st.columns(2)
    with t1:
        st.markdown("**Most chart weeks**")
        _display_df(artists.sort_values(["total_chart_weeks", "artist"], ascending=[False, True]).head(top_n), ["artist", "total_chart_weeks", "distinct_songs", "lead_chart_weeks", "featured_chart_weeks", "total_top10_weeks", "total_num1_weeks"])
        st.markdown("**Most Top 10 hits**")
        _display_df(artists.sort_values(["top10_hits", "top5_hits", "num1_hits"], ascending=[False, False, False]).head(top_n), ["artist", "top10_hits", "top5_hits", "num1_hits"])
        st.markdown("**Best average peak (min 3 songs)**")
        _display_df(artists.loc[artists["distinct_songs"] >= 3].sort_values(["avg_peak", "distinct_songs"], ascending=[True, False]).head(top_n), ["artist", "avg_peak", "median_peak", "distinct_songs", "num1_hits"])
    with t2:
        st.markdown("**Most distinct songs charted**")
        _display_df(artists.sort_values(["distinct_songs", "artist"], ascending=[False, True]).head(top_n), ["artist", "distinct_songs", "lead_distinct_songs", "featured_distinct_songs", "total_chart_weeks", "best_peak"])
        st.markdown("**Most #1 hits**")
        _display_df(
            artists.sort_values(["num1_hits", "total_num1_weeks", "artist"], ascending=[False, False, True]).head(top_n),
            ["artist", "num1_hits", "total_num1_weeks", "num1_date_range"],
        )
        st.markdown("**Most simultaneous entries**")
        _display_df(artists.sort_values(["max_simultaneous_entries", "week_of_max_simultaneous_entries"], ascending=[False, False]).head(top_n), ["artist", "max_simultaneous_entries", "week_of_max_simultaneous_entries", "distinct_songs", "total_chart_weeks"])
    labels = {row.artist: row.artist_key for row in artists.sort_values("artist").itertuples(index=False) if pd.notna(row.artist_key)}
    if labels:
        st.markdown("**Artist profile explorer**")
        selected = st.selectbox("Choose an artist", list(labels.keys()), key="analytics_artist_profile")
        key = labels[selected]
        row = artists.loc[artists["artist_key"] == key].iloc[0]
        render_kpis([
            ("Distinct songs", _safe_int(row["distinct_songs"]) or 0),
            ("Chart weeks", _safe_int(row["total_chart_weeks"]) or 0),
            ("Featured weeks", _safe_int(row["featured_chart_weeks"]) or 0),
            ("Top 10 hits", _safe_int(row["top10_hits"]) or 0),
            ("#1 hits", _safe_int(row["num1_hits"]) or 0),
            ("Best peak", _fmt_rank(row["best_peak"])),
            ("Max simultaneous", _safe_int(row["max_simultaneous_entries"]) or 0),
        ])
        artist_song_keys = pkg["artist_credits"].loc[pkg["artist_credits"]["artist_key"] == key, "song_key"].unique().tolist()
        artist_songs = songs.loc[songs["song_key"].isin(artist_song_keys)].sort_values(["peak_position", "total_chart_weeks", "title"], ascending=[True, False, True])
        st.markdown("**Artist song summary**")
        _display_df(artist_songs.head(top_n), ["title", "peak_position", "total_chart_weeks", "top10_weeks", "num1_weeks", "reentry_count"])
        presence = artist_presence.loc[artist_presence["artist_key"] == key].sort_values("chart_date")
        if not presence.empty:
            st.line_chart(presence.set_index("chart_date")[["entries_on_chart"]], width="stretch")


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_num1_leadership_history() -> pd.DataFrame:
    """Return the chronological #1 sequence and flag each change of leadership.

    Song identity uses the canonical song key already established by the analytics
    loader, falling back to normalized title + full artist where necessary.
    """
    chart = load_analytics_base()
    columns = [
        "chart_date", "title", "artist", "song_key", "previous_title",
        "previous_artist", "previous_song_key", "has_previous_chart",
        "is_leadership_change", "year", "month", "day", "year_type",
    ]
    if chart.empty:
        return pd.DataFrame(columns=columns)

    leaders = chart.loc[
        pd.to_numeric(chart["position"], errors="coerce").eq(1),
        ["entry_id", "chart_week_id", "chart_date", "title", "artist", "song_key"],
    ].copy()
    if leaders.empty:
        return pd.DataFrame(columns=columns)

    leaders["chart_date"] = pd.to_datetime(leaders["chart_date"], errors="coerce")
    leaders = leaders.dropna(subset=["chart_date", "song_key"]).sort_values(
        ["chart_date", "chart_week_id", "entry_id"]
    ).reset_index(drop=True)

    leaders["previous_title"] = leaders["title"].shift(1)
    leaders["previous_artist"] = leaders["artist"].shift(1)
    leaders["previous_song_key"] = leaders["song_key"].shift(1)
    leaders["has_previous_chart"] = leaders["previous_song_key"].notna()
    leaders["is_leadership_change"] = (
        leaders["has_previous_chart"]
        & leaders["song_key"].ne(leaders["previous_song_key"])
    )
    leaders["year"] = leaders["chart_date"].dt.year.astype(int)
    leaders["month"] = leaders["chart_date"].dt.month.astype(int)
    leaders["day"] = leaders["chart_date"].dt.day.astype(int)

    def _year_type_label(year_value: object) -> str:
        year_int = int(year_value)
        first_day = dt.date(year_int, 1, 1)
        kind = "Leap" if (year_int % 4 == 0 and (year_int % 100 != 0 or year_int % 400 == 0)) else "Common"
        return f"{kind} year starting {first_day.strftime('%A')}"

    leaders["year_type"] = leaders["year"].map(_year_type_label)
    return leaders[columns].reset_index(drop=True)


def _num1_ordinal(day: int) -> str:
    if 10 <= day % 100 <= 20:
        suffix = "th"
    else:
        suffix = {1: "st", 2: "nd", 3: "rd"}.get(day % 10, "th")
    return f"{day}{suffix}"


def _num1_heatmap_color(value: float, maximum: float) -> tuple[str, str]:
    """Return a theme-independent pale-to-deep-purple heatmap color pair."""
    low = (245, 241, 249)
    high = (77, 48, 100)
    ratio = 0.0 if maximum <= 0 else max(0.0, min(1.0, float(value) / maximum))
    rgb = tuple(round(a + (b - a) * ratio) for a, b in zip(low, high))
    background = "#" + "".join(f"{channel:02x}" for channel in rgb)
    foreground = "#ffffff" if ratio >= 0.58 else "#241a2d"
    return background, foreground


def _render_num1_heatmap_grid(cells: list[dict[str, object]], columns: int = 7) -> None:
    """Render compact responsive heatmap cards with no external chart dependency."""
    numeric_values = [
        float(cell["value"])
        for cell in cells
        if cell.get("value") is not None and pd.notna(cell.get("value"))
    ]
    maximum = max(numeric_values, default=0.0)
    parts = [
        f'<div style="display:grid;grid-template-columns:repeat({int(columns)},minmax(0,1fr));gap:0.55rem;width:100%;">'
    ]
    for cell in cells:
        label = html.escape(str(cell.get("label", "")))
        detail = html.escape(str(cell.get("detail", "")))
        value = cell.get("value")
        value_text = html.escape(str(cell.get("value_text", "—")))
        title = html.escape(str(cell.get("title", f"{label}: {value_text}. {detail}")), quote=True)
        if value is None or pd.isna(value):
            background, foreground = "#eeeeef", "#66636a"
        else:
            background, foreground = _num1_heatmap_color(float(value), maximum)
        parts.append(
            '<div title="{title}" style="min-width:0;min-height:88px;box-sizing:border-box;'
            'border:1px solid rgba(110,100,120,0.22);border-radius:9px;padding:0.55rem 0.5rem;'
            'background:{background};color:{foreground};display:flex;flex-direction:column;'
            'justify-content:space-between;overflow-wrap:anywhere;">'
            '<div style="font-size:0.73rem;line-height:1.2;font-weight:600;opacity:0.9;">{label}</div>'
            '<div style="font-size:1.28rem;line-height:1.2;font-weight:700;margin:0.18rem 0;">{value}</div>'
            '<div style="font-size:0.66rem;line-height:1.2;opacity:0.88;">{detail}</div>'
            '</div>'.format(
                title=title, background=background, foreground=foreground,
                label=label, value=value_text, detail=detail,
            )
        )
    parts.append("</div>")
    st.markdown("".join(parts), unsafe_allow_html=True)


def _num1_change_display(changes: pd.DataFrame) -> pd.DataFrame:
    if changes.empty:
        return pd.DataFrame(columns=["Chart date", "Previous #1", "New #1"])
    out = changes.sort_values("chart_date").copy()
    out["Chart date"] = pd.to_datetime(out["chart_date"]).dt.strftime("%Y-%m-%d")
    out["Previous #1"] = out.apply(
        lambda row: f"{row['previous_title']} — {row['previous_artist']}", axis=1
    )
    out["New #1"] = out.apply(
        lambda row: f"{row['title']} — {row['artist']}", axis=1
    )
    return out[["Chart date", "Previous #1", "New #1"]]


def _render_num1_leadership_patterns(
    start_date: dt.date,
    end_date: dt.date,
    show_heatmaps: bool = True,
) -> None:
    st.markdown("### No. 1 Leadership Patterns")
    st.caption(
        "Counts every weekly change in the song occupying #1. A returning former #1 counts again "
        "when it takes the position back. The first chart in the database is excluded because "
        "there is no preceding chart for comparison."
    )
    st.caption(
        "The selected date range filters the change dates, but each chart is compared with the "
        "immediately preceding chart in the complete history. Re-entry and minimum-weeks filters "
        "do not apply to this analysis."
    )

    history = load_num1_leadership_history()
    if history.empty:
        st.info("No #1 chart history is available in the database.")
        return

    in_range = history.loc[
        history["chart_date"].dt.date.between(start_date, end_date)
    ].copy()
    transitions = in_range.loc[in_range["has_previous_chart"]].copy()
    changes = in_range.loc[in_range["is_leadership_change"]].copy()
    total_changes = int(len(changes))
    total_transitions = int(len(transitions))
    change_rate = (total_changes / total_transitions * 100.0) if total_transitions else 0.0

    day_counts = (
        changes.groupby("day").size().reindex(range(1, 32), fill_value=0).astype(int)
    )
    month_counts = (
        changes.groupby("month").size().reindex(range(1, 13), fill_value=0).astype(int)
    )
    most_active_day = int(day_counts.idxmax()) if total_changes else None
    most_active_month = int(month_counts.idxmax()) if total_changes else None
    month_names = [
        "January", "February", "March", "April", "May", "June",
        "July", "August", "September", "October", "November", "December",
    ]

    render_kpis([
        ("#1 changes", f"{total_changes:,}"),
        ("Chart-to-chart comparisons", f"{total_transitions:,}"),
        ("Leadership change rate", f"{change_rate:.1f}%"),
        ("Most active date", f"{_num1_ordinal(most_active_day)} ({int(day_counts.loc[most_active_day])})" if most_active_day else "—"),
        ("Most active month", f"{month_names[most_active_month - 1]} ({int(month_counts.loc[most_active_month])})" if most_active_month else "—"),
    ])

    date_tab, month_tab, year_type_tab = st.tabs(
        ["Calendar date (1–31)", "Month (January–December)", "Gregorian year type"]
    )

    with date_tab:
        st.markdown("**No. 1 changes by day of the month**")
        if show_heatmaps:
            day_cells = [
                {
                    "label": _num1_ordinal(day),
                    "value": int(day_counts.loc[day]),
                    "value_text": f"{int(day_counts.loc[day])}",
                    "detail": "leadership changes",
                }
                for day in range(1, 32)
            ]
            _render_num1_heatmap_grid(day_cells, columns=7)
            st.caption("Cells run sequentially from the 1st through the 31st; columns do not represent weekdays.")
        else:
            st.info("Turn on 'Load charts' above to display the heatmap.")

        day_options = list(range(1, 32))
        day_default = (most_active_day - 1) if most_active_day else 0
        selected_day = st.selectbox(
            "Show every leadership change that occurred on this calendar date",
            day_options,
            index=day_default,
            format_func=_num1_ordinal,
            key="num1_leadership_selected_day",
        )
        day_events = changes.loc[changes["day"].eq(selected_day)]
        st.write(f"{len(day_events):,} change(s) on the {_num1_ordinal(selected_day)} across the selected period.")
        if day_events.empty:
            st.info("No No. 1 changes occurred on this calendar date in the selected period.")
        else:
            st.dataframe(_num1_change_display(day_events), width="stretch", hide_index=True)

    with month_tab:
        st.markdown("**No. 1 changes by calendar month**")
        if show_heatmaps:
            month_cells = [
                {
                    "label": month_names[month - 1],
                    "value": int(month_counts.loc[month]),
                    "value_text": f"{int(month_counts.loc[month])}",
                    "detail": "leadership changes",
                }
                for month in range(1, 13)
            ]
            _render_num1_heatmap_grid(month_cells, columns=4)
        else:
            st.info("Turn on 'Load charts' above to display the heatmap.")

        month_options = list(range(1, 13))
        month_default = (most_active_month - 1) if most_active_month else 0
        selected_month = st.selectbox(
            "Show every leadership change that occurred in this month",
            month_options,
            index=month_default,
            format_func=lambda month: month_names[month - 1],
            key="num1_leadership_selected_month",
        )
        month_events = changes.loc[changes["month"].eq(selected_month)]
        st.write(f"{len(month_events):,} change(s) in {month_names[selected_month - 1]} across the selected period.")
        if month_events.empty:
            st.info("No No. 1 changes occurred in this month in the selected period.")
        else:
            st.dataframe(_num1_change_display(month_events), width="stretch", hide_index=True)

    with year_type_tab:
        st.markdown("**No. 1 turnover by Gregorian calendar-year type**")
        year_groups = (
            in_range.groupby("year_type", dropna=False)
            .agg(
                years_represented=("year", "nunique"),
                chart_weeks_observed=("chart_date", "size"),
                chart_transitions=("has_previous_chart", "sum"),
                changes=("is_leadership_change", "sum"),
            )
            .reindex(YEAR_TYPE_LABELS)
        )
        year_groups["years_represented"] = year_groups["years_represented"].fillna(0).astype(int)
        year_groups["chart_weeks_observed"] = year_groups["chart_weeks_observed"].fillna(0).astype(int)
        year_groups["chart_transitions"] = year_groups["chart_transitions"].fillna(0).astype(int)
        year_groups["changes"] = year_groups["changes"].fillna(0).astype(int)
        year_groups["change_rate"] = year_groups.apply(
            lambda row: row["changes"] / row["chart_transitions"]
            if row["chart_transitions"] else float("nan"), axis=1
        )
        year_groups["changes_per_52"] = year_groups["change_rate"] * 52.0

        if show_heatmaps:
            type_cells: list[dict[str, object]] = []
            for kind in ["Common", "Leap"]:
                for weekday in YEAR_TYPE_WEEKDAYS:
                    label = f"{kind} year · {weekday}"
                    row = year_groups.loc[f"{kind} year starting {weekday}"]
                    if int(row["years_represented"]) == 0 or pd.isna(row["changes_per_52"]):
                        type_cells.append({
                            "label": label,
                            "value": None,
                            "value_text": "N/A",
                            "detail": "no historical observations",
                        })
                    else:
                        value = float(row["changes_per_52"])
                        type_cells.append({
                            "label": label,
                            "value": value,
                            "value_text": f"{value:.1f} / 52",
                            "detail": (
                                f"{int(row['changes']):,} changes · "
                                f"{int(row['years_represented'])} year(s)"
                            ),
                            "title": (
                                f"{label}: {value:.2f} changes per 52 chart transitions; "
                                f"{int(row['changes'])} changes across "
                                f"{int(row['chart_transitions'])} observed transitions."
                            ),
                        })
            _render_num1_heatmap_grid(type_cells, columns=7)
            st.caption(
                "Color intensity compares changes per 52 observed chart-to-chart transitions, "
                "not raw totals. This normalizes categories with different numbers of years or "
                "partial-year coverage."
            )
        else:
            st.info("Turn on 'Load charts' above to display the heatmap.")

        type_table = year_groups.reset_index().rename(columns={
            "year_type": "Year type",
            "years_represented": "Years represented",
            "chart_weeks_observed": "Chart weeks observed",
            "chart_transitions": "Chart-to-chart comparisons",
            "changes": "#1 changes",
        })
        type_table["Change rate"] = type_table.apply(
            lambda row: f"{row['change_rate'] * 100:.1f}%" if pd.notna(row["change_rate"]) else "N/A",
            axis=1,
        )
        type_table["Changes per 52 comparisons"] = type_table["changes_per_52"].map(
            lambda value: f"{value:.2f}" if pd.notna(value) else "N/A"
        )
        st.markdown("**All 14 Gregorian year types**")
        st.caption(
            "Leap year starting Saturday is currently N/A because the chart archive begins in 2003; "
            "the next Gregorian year of that type is 2028."
        )
        st.dataframe(
            type_table[[
                "Year type", "Years represented", "Chart weeks observed",
                "Chart-to-chart comparisons", "#1 changes", "Change rate",
                "Changes per 52 comparisons",
            ]],
            width="stretch",
            hide_index=True,
        )

        valid_rates = year_groups["changes_per_52"].dropna()
        default_type_index = (
            YEAR_TYPE_LABELS.index(valid_rates.idxmax()) if not valid_rates.empty else 0
        )
        selected_type = st.selectbox(
            "Explore a Gregorian year type",
            YEAR_TYPE_LABELS,
            index=default_type_index,
            key="num1_leadership_selected_year_type",
        )
        selected_type_events = changes.loc[changes["year_type"].eq(selected_type)]
        selected_type_years = in_range.loc[in_range["year_type"].eq(selected_type)].groupby(
            ["year", "year_type"], as_index=False
        ).agg(
            chart_weeks_observed=("chart_date", "size"),
            chart_transitions=("has_previous_chart", "sum"),
            changes=("is_leadership_change", "sum"),
        )
        if selected_type_years.empty:
            st.info("No historical observations for this year type in the selected chart-date range. It is shown as N/A, not zero activity.")
        else:
            selected_type_years["Change rate"] = selected_type_years.apply(
                lambda row: f"{row['changes'] / row['chart_transitions'] * 100:.1f}%"
                if row["chart_transitions"] else "N/A",
                axis=1,
            )
            selected_type_years = selected_type_years.rename(columns={
                "year": "Calendar year",
                "chart_weeks_observed": "Chart weeks observed",
                "chart_transitions": "Chart-to-chart comparisons",
                "changes": "#1 changes",
            })
            with st.expander("Calendar-year breakdown", expanded=False):
                st.dataframe(
                    selected_type_years[[
                        "Calendar year", "Chart weeks observed",
                        "Chart-to-chart comparisons", "#1 changes", "Change rate",
                    ]],
                    width="stretch",
                    hide_index=True,
                )
            st.write(
                f"{len(selected_type_events):,} leadership change(s) occurred in "
                f"{selected_type} year(s) in the selected period."
            )
            if selected_type_events.empty:
                st.info("No leadership changes occurred in the selected year type and date range.")
            else:
                st.dataframe(
                    _num1_change_display(selected_type_events),
                    width="stretch",
                    hide_index=True,
                )


def _render_years_eras(pkg: dict[str, pd.DataFrame], top_n: int) -> None:
    years = pkg["years"]
    if years.empty:
        st.info("No yearly rows available for the selected filters.")
        return
    render_kpis([
        ("Avg debuts/year", f"{years['debuts'].mean():.2f}"),
        ("Avg turnover/year", f"{years['avg_turnover'].mean():.2f}"),
        ("Avg chart age/year", f"{years['avg_chart_age'].mean():.2f}"),
        ("Avg Top 10 age/year", f"{years['avg_top10_age'].mean():.2f}"),
        ("Avg artists/year", f"{years['unique_artists'].mean():.2f}"),
        ("Avg #1 songs/year", f"{years['num1_songs'].mean():.2f}"),
    ])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Debuts by year**")
        st.line_chart(years.set_index("year")[["debuts"]], width="stretch")
        st.markdown("**Average chart age by year**")
        st.line_chart(years.set_index("year")[["avg_chart_age"]], width="stretch")
        st.markdown("**Unique artists by year**")
        st.line_chart(years.set_index("year")[["unique_artists"]], width="stretch")
    with c2:
        st.markdown("**Average Top 10 age by year**")
        st.line_chart(years.set_index("year")[["avg_top10_age"]], width="stretch")
        st.markdown("**Average turnover by year**")
        st.line_chart(years.set_index("year")[["avg_turnover"]], width="stretch")
        st.markdown("**#1 songs by year**")
        st.bar_chart(years.set_index("year")[["num1_songs"]], width="stretch")
    t1, t2 = st.columns(2)
    with t1:
        st.markdown("**Yearly summary**")
        _display_df(years.sort_values("year", ascending=False), ["year", "unique_songs", "unique_artists", "debuts", "reentries", "dropouts", "num1_songs", "avg_chart_age", "avg_top10_age", "avg_abs_move", "avg_turnover"])
        st.markdown("**Most stable years**")
        _display_df(years.sort_values(["avg_abs_move", "year"], ascending=[True, False]).head(top_n), ["year", "avg_abs_move", "avg_turnover", "avg_top10_churn", "avg_chart_age"])
    with t2:
        st.markdown("**Most chaotic years**")
        _display_df(years.sort_values(["avg_abs_move", "year"], ascending=[False, False]).head(top_n), ["year", "avg_abs_move", "avg_turnover", "avg_top10_churn", "avg_chart_age"])
        st.markdown("**Freshest / oldest years**")
        col_a, col_b = st.columns(2)
        with col_a:
            st.markdown("**Freshest years**")
            _display_df(years.sort_values(["avg_chart_age", "year"], ascending=[True, False]).head(top_n), ["year", "avg_chart_age", "avg_top10_age", "debuts", "avg_turnover"])
        with col_b:
            st.markdown("**Oldest years**")
            _display_df(years.sort_values(["avg_chart_age", "year"], ascending=[False, False]).head(top_n), ["year", "avg_chart_age", "avg_top10_age", "debuts", "avg_turnover"])


def _render_records_outliers(pkg: dict[str, pd.DataFrame], top_n: int, start_date: dt.date | None = None, end_date: dt.date | None = None) -> None:
    songs = pkg["songs"]
    artists = pkg["artists"]
    weekly = pkg["weekly"]
    chart = pkg["chart"]
    if songs.empty or artists.empty or weekly.empty:
        st.info("No records data available for the selected filters.")
        return

    def _analytics_table(title: str, df: pd.DataFrame, columns: list[str] | None = None) -> None:
        st.markdown(f"**{title}**")
        _display_df(df, columns)

    valid_moves = chart.loc[chart["move"].notna()].copy()
    render_kpis([
        ("All-time biggest climb", f"{int(valid_moves['move'].max()):+d}" if not valid_moves.empty else "—"),
        ("All-time biggest fall", f"{int(valid_moves['move'].min()):+d}" if not valid_moves.empty else "—"),
        ("Longest chart run", int(songs['total_chart_weeks'].max())),
        ("Longest Top 10 run", int(songs['longest_consecutive_top10_run'].max())),
        ("Longest #1 run", int(songs['longest_consecutive_num1_run'].max())),
        ("Highest debut", _fmt_rank(songs['debut_position'].min())),
        ("Most re-entries", int(songs['reentry_count'].max())),
        ("Most simultaneous entries", int(artists['max_simultaneous_entries'].fillna(0).max())),
    ])
    c1, c2 = st.columns(2)
    with c1:
        st.markdown("**Peak position vs total run length**")
        st.scatter_chart(songs[["peak_position", "total_chart_weeks"]].dropna(), x="peak_position", y="total_chart_weeks", width="stretch")
    with c2:
        st.markdown("**Artist depth scatter**")
        st.scatter_chart(artists[["distinct_songs", "total_chart_weeks"]].dropna(), x="distinct_songs", y="total_chart_weeks", width="stretch")

    st.markdown("### Song records")
    r1, r2, r3 = st.columns(3)
    with r1:
        _analytics_table("Longest chart runs", songs.sort_values(["total_chart_weeks", "peak_position"], ascending=[False, True]).head(top_n), ["title", "artist", "total_chart_weeks", "peak_position", "debut_position"])
        _analytics_table("Most Top 10 weeks", songs.sort_values(["top10_weeks", "peak_position"], ascending=[False, True]).head(top_n), ["title", "artist", "top10_weeks", "peak_position", "total_chart_weeks"])
    with r2:
        _analytics_table("Most #1 weeks", songs.sort_values(["num1_weeks", "longest_consecutive_num1_run"], ascending=[False, False]).head(top_n), ["title", "artist", "num1_weeks", "longest_consecutive_num1_run"])
        _analytics_table("Highest debuts", songs.sort_values(["debut_position", "peak_position"], ascending=[True, True]).head(top_n), ["title", "artist", "debut_position", "peak_position", "total_chart_weeks"])
    with r3:
        _analytics_table("Biggest climbers", songs.sort_values(["biggest_climb", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "biggest_climb", "peak_position", "total_chart_weeks"])
        _analytics_table("Most re-entries", songs.sort_values(["reentry_count", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["title", "artist", "reentry_count", "total_chart_weeks"])

    st.markdown("### Artist records")
    a1, a2 = st.columns(2)
    with a1:
        _analytics_table("Most artist chart weeks", artists.sort_values(["total_chart_weeks", "distinct_songs"], ascending=[False, False]).head(top_n), ["artist", "total_chart_weeks", "distinct_songs", "top10_hits", "num1_hits"])
        _analytics_table("Artists with most Top 10 hits", artists.sort_values(["top10_hits", "num1_hits"], ascending=[False, False]).head(top_n), ["artist", "top10_hits", "num1_hits", "distinct_songs"])
    with a2:
        _analytics_table("Artists with most distinct songs", artists.sort_values(["distinct_songs", "total_chart_weeks"], ascending=[False, False]).head(top_n), ["artist", "distinct_songs", "total_chart_weeks", "best_peak"])
        _analytics_table("Most simultaneous entries", artists.sort_values(["max_simultaneous_entries", "week_of_max_simultaneous_entries"], ascending=[False, False]).head(top_n), ["artist", "max_simultaneous_entries", "week_of_max_simultaneous_entries"])

    st.markdown("### Weekly records")
    w1, w2 = st.columns(2)
    with w1:
        _analytics_table("Most debuts in one week", weekly.sort_values(["debuts", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "debuts", "reentries", "dropouts", "turnover_total"])
        _analytics_table("Highest Top 10 churn", weekly.sort_values(["top10_churn", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "top10_churn", "avg_abs_move", "turnover_total"])
        _analytics_table("Oldest chart weeks", weekly.sort_values(["avg_chart_age", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "avg_chart_age", "avg_top10_age"])
    with w2:
        _analytics_table("Most re-entries in one week", weekly.sort_values(["reentries", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "reentries", "debuts", "turnover_total"])
        _analytics_table("Most movement-heavy weeks", weekly.sort_values(["avg_abs_move", "chart_date"], ascending=[False, False]).head(top_n), ["chart_date", "avg_abs_move", "debuts", "reentries", "dropouts"])
        _analytics_table("Freshest chart weeks", weekly.sort_values(["avg_chart_age", "chart_date"], ascending=[True, False]).head(top_n), ["chart_date", "avg_chart_age", "avg_top10_age"])



def _admin_table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name = ?",
        (table_name,),
    ).fetchone()
    return row is not None


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def _admin_table_columns(table_name: str) -> list[str]:
    conn = get_connection()
    if not _admin_table_exists(conn, table_name):
        return []
    rows = conn.execute(f"PRAGMA table_info({table_name})").fetchall()
    return [str(row[1]) for row in rows]


def _reset_app_caches() -> None:
    st.cache_data.clear()
    try:
        get_connection.clear()
    except Exception:
        pass



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_song_options() -> pd.DataFrame:
    conn = get_connection()
    if not _admin_table_exists(conn, "canonical_song"):
        return pd.DataFrame(columns=["canonical_song_id", "canonical_title", "canonical_artist", "chart_weeks"])
    return pd.read_sql_query(
        """
        SELECT
            cs.canonical_song_id,
            cs.canonical_title,
            COALESCE(cs.canonical_full_artist, cs.canonical_artist) AS canonical_artist,
            COUNT(DISTINCT e.entry_id) AS chart_weeks,
            MIN(cw.chart_date) AS first_chart_date,
            MAX(cw.chart_date) AS last_chart_date
        FROM canonical_song cs
        LEFT JOIN entry e ON e.canonical_song_id = cs.canonical_song_id
        LEFT JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        GROUP BY
            cs.canonical_song_id,
            cs.canonical_title,
            cs.canonical_artist,
            cs.canonical_full_artist
        ORDER BY LOWER(cs.canonical_title), LOWER(COALESCE(cs.canonical_full_artist, cs.canonical_artist)), cs.canonical_song_id
        """,
        conn,
    )

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_song_aliases(canonical_song_id: int) -> pd.DataFrame:
    conn = get_connection()
    if not _admin_table_exists(conn, "song_alias"):
        return pd.DataFrame(columns=["song", "artist", "chart_weeks", "week_count", "first_date", "last_date"])
    return pd.read_sql_query(
        """
        SELECT
            alias_song_title AS song,
            alias_artist AS artist,
            COALESCE(NULLIF(week_count, 0), entry_count, 0) AS chart_weeks,
            week_count,
            first_chart_date AS first_date,
            last_chart_date AS last_date
        FROM song_alias
        WHERE canonical_song_id = ?
        ORDER BY last_date DESC, week_count DESC, song, artist
        """,
        conn,
        params=(canonical_song_id,),
    )



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_song_artist_credit_defaults(canonical_song_id: int) -> dict[str, str]:
    conn = get_connection()
    out = {
        "canonical_title": "",
        "canonical_full_artist": "",
        "canonical_lead_artist": "",
        "canonical_featured_artist": "",
        "entry_full_artist": "",
        "entry_lead_artist": "",
        "entry_featured_artist": "",
    }
    if not _admin_table_exists(conn, "canonical_song"):
        return out
    row = conn.execute(
        """
        SELECT
            canonical_title,
            COALESCE(canonical_full_artist, canonical_artist, '') AS canonical_full_artist,
            COALESCE(canonical_lead_artist, canonical_artist, '') AS canonical_lead_artist,
            COALESCE(canonical_featured_artist, '') AS canonical_featured_artist
        FROM canonical_song
        WHERE canonical_song_id = ?
        """,
        (canonical_song_id,),
    ).fetchone()
    if row is not None:
        out.update({k: "" if row[k] is None else str(row[k]) for k in row.keys()})

    if _admin_table_exists(conn, "entry"):
        entry_rows = pd.read_sql_query(
            """
            SELECT
                COALESCE(full_artist_display, '') AS full_artist,
                COALESCE(lead_artist_display, artist_display, '') AS lead_artist,
                COALESCE(featured_artist_display, featured_display, '') AS featured_artist
            FROM entry
            WHERE canonical_song_id = ?
            """,
            conn,
            params=(canonical_song_id,),
        )
        for src_col, dest_key in [
            ("full_artist", "entry_full_artist"),
            ("lead_artist", "entry_lead_artist"),
            ("featured_artist", "entry_featured_artist"),
        ]:
            vals = entry_rows[src_col].dropna().astype(str).str.strip() if not entry_rows.empty else pd.Series(dtype=str)
            vals = vals[vals != ""]
            if not vals.empty:
                out[dest_key] = vals.mode().iloc[0]
    return out


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_song_artist_credit_summary(canonical_song_id: int) -> pd.DataFrame:
    conn = get_connection()
    if not _admin_table_exists(conn, "entry"):
        return pd.DataFrame(columns=["full_artist", "lead_artist", "featured_artist", "entry_count", "first_date", "last_date"])
    return pd.read_sql_query(
        """
        SELECT
            COALESCE(e.full_artist_display, '') AS full_artist,
            COALESCE(e.lead_artist_display, e.artist_display, '') AS lead_artist,
            COALESCE(e.featured_artist_display, e.featured_display, '') AS featured_artist,
            COUNT(*) AS entry_count,
            MIN(cw.chart_date) AS first_date,
            MAX(cw.chart_date) AS last_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.canonical_song_id = ?
        GROUP BY full_artist, lead_artist, featured_artist
        ORDER BY entry_count DESC, last_date DESC, full_artist, lead_artist, featured_artist
        """,
        conn,
        params=(canonical_song_id,),
    )


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_song_title_summary(canonical_song_id: int) -> pd.DataFrame:
    conn = get_connection()
    if not _admin_table_exists(conn, "entry"):
        return pd.DataFrame(columns=["song_title", "entry_count", "first_date", "last_date"])
    return pd.read_sql_query(
        """
        SELECT
            COALESCE(e.song_title_display, '') AS song_title,
            COUNT(*) AS entry_count,
            MIN(cw.chart_date) AS first_date,
            MAX(cw.chart_date) AS last_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.canonical_song_id = ?
        GROUP BY song_title
        ORDER BY entry_count DESC, last_date DESC, song_title
        """,
        conn,
        params=(canonical_song_id,),
    )


def _clean_song_title_text(value: object) -> str:
    text = "" if value is None else str(value)
    text = _fold_quotes(text).strip()
    text = re.sub(r"\s+", " ", text)
    return text.strip()


def _refresh_entry_fts_rows_for_title_artist(
    cur: sqlite3.Cursor,
    rows: list[sqlite3.Row],
    new_title: str,
    new_full_artist: str,
) -> None:
    # entry_fts is a contentless FTS5 table in this app. A normal DELETE is not allowed,
    # so remove old tokens via the special 'delete' command and then insert fresh tokens.
    try:
        for row in rows:
            cur.execute(
                """
                INSERT INTO entry_fts(entry_fts, rowid, song_title_display, full_artist_display, normalized_display, raw_slug, source_file)
                VALUES('delete', ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(row["entry_id"]),
                    row["old_song_title_display"] or "",
                    row["old_full_artist_display"] or "",
                    row["old_normalized_display"] or "",
                    row["raw_slug"] or "",
                    row["source_file"] or "",
                ),
            )
            new_normalized_display = normalize_search_text(
                f"{new_title or ''} {new_full_artist or ''} {row['raw_slug'] or ''}"
            )
            cur.execute(
                """
                INSERT INTO entry_fts(rowid, song_title_display, full_artist_display, normalized_display, raw_slug, source_file)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    int(row["entry_id"]),
                    new_title,
                    new_full_artist,
                    new_normalized_display,
                    row["raw_slug"] or "",
                    row["source_file"] or "",
                ),
            )
    except Exception:
        # Search indexing should never make the primary DB cleanup fail.
        pass


def admin_update_song_title_everywhere(
    canonical_song_id: int,
    new_title: str,
    update_alias_titles: bool = False,
) -> tuple[bool, str]:
    new_title = _clean_song_title_text(new_title)
    if not new_title:
        return False, "New song title cannot be blank."
    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"

    new_title_key = normalize_search_text(new_title)
    conn = sqlite3.connect(str(DB_PATH))
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        src = cur.execute(
            """
            SELECT
                canonical_song_id,
                canonical_title,
                COALESCE(canonical_full_artist, canonical_artist, '') AS canonical_artist,
                COALESCE(canonical_artist_key, '') AS canonical_artist_key
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (canonical_song_id,),
        ).fetchone()
        if src is None:
            return False, "Selected canonical song was not found."

        old_title = (src["canonical_title"] or "").strip()
        canonical_artist = (src["canonical_artist"] or "").strip()
        canonical_artist_key = normalize_search_text(src["canonical_artist_key"] or canonical_artist)
        old_title_key = normalize_search_text(old_title)
        title_key_changed = old_title_key != new_title_key

        new_group_key = f"{new_title_key}||{canonical_artist_key}"
        collision = cur.execute(
            """
            SELECT canonical_song_id
            FROM canonical_song
            WHERE canonical_group_key = ?
              AND canonical_song_id <> ?
            LIMIT 1
            """,
            (new_group_key, canonical_song_id),
        ).fetchone()
        if collision is not None:
            return False, "Another canonical song already uses this title + artist key. Merge those songs first, or choose a different title."

        entry_rows = cur.execute(
            """
            SELECT
                e.entry_id,
                e.song_title_display AS old_song_title_display,
                e.full_artist_display AS old_full_artist_display,
                e.normalized_display AS old_normalized_display,
                e.raw_slug,
                cw.source_file
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id = ?
            ORDER BY cw.chart_date, e.position, e.entry_id
            """,
            (canonical_song_id,),
        ).fetchall()
        if not entry_rows:
            return False, "No entry rows are attached to this canonical song."

        cur.execute("BEGIN")
        cur.execute(
            """
            UPDATE canonical_song
            SET canonical_title = ?,
                canonical_title_key = ?,
                canonical_group_key = ?
            WHERE canonical_song_id = ?
            """,
            (new_title, new_title_key, new_group_key, canonical_song_id),
        )
        cur.execute(
            """
            UPDATE entry
            SET song_title_display = ?,
                normalized_song_title = ?,
                canonical_title_key = ?,
                canonical_group_key = ?,
                normalized_display = LOWER(TRIM(? || ' ' || COALESCE(full_artist_display, '') || ' ' || COALESCE(raw_slug, '')))
            WHERE canonical_song_id = ?
            """,
            (new_title, new_title_key, new_title_key, new_group_key, new_title, canonical_song_id),
        )

        if title_key_changed:
            try:
                _insert_song_alias_row(cur, canonical_song_id, old_title, canonical_artist)
            except Exception:
                pass

        if update_alias_titles and _admin_table_exists(conn, "song_alias"):
            alias_rows = cur.execute(
                "SELECT alias_id, alias_artist FROM song_alias WHERE canonical_song_id = ?",
                (canonical_song_id,),
            ).fetchall()
            seen_alias_keys: set[str] = set()
            for alias in alias_rows:
                alias_artist = alias["alias_artist"] or canonical_artist
                alias_title_key = new_title_key
                alias_artist_key = normalize_search_text(alias_artist)
                alias_group_key = f"{alias_title_key}||{alias_artist_key}"
                alias_display_key = normalize_search_text(f"{new_title}||{alias_artist}")
                if alias_display_key in seen_alias_keys:
                    cur.execute("DELETE FROM song_alias WHERE alias_id = ?", (int(alias["alias_id"]),))
                    continue
                seen_alias_keys.add(alias_display_key)
                try:
                    cur.execute(
                        """
                        UPDATE song_alias
                        SET alias_song_title = ?,
                            alias_title_key = ?,
                            alias_group_key = ?,
                            alias_display_key = ?
                        WHERE alias_id = ?
                        """,
                        (new_title, alias_title_key, alias_group_key, alias_display_key, int(alias["alias_id"])),
                    )
                except sqlite3.IntegrityError:
                    cur.execute("DELETE FROM song_alias WHERE alias_id = ?", (int(alias["alias_id"]),))

        _refresh_entry_fts_rows_for_title_artist(cur, entry_rows, new_title, canonical_artist)
        _refresh_canonical_song_rollup(cur, canonical_song_id)
        conn.commit()
        _reset_app_caches()
        if title_key_changed:
            return True, f'Updated title from "{old_title}" to "{new_title}" across {len(entry_rows)} chart entr{"y" if len(entry_rows) == 1 else "ies"}.'
        alias_note = " and alias title strings" if update_alias_titles else ""
        return True, f'Unified the title as "{new_title}" across {len(entry_rows)} chart entr{"y" if len(entry_rows) == 1 else "ies"}{alias_note}.'
    except Exception as exc:
        conn.rollback()
        return False, f"Song title update failed: {exc}"
    finally:
        conn.close()


def _clean_artist_credit_text(value: object) -> str:
    text = "" if value is None else str(value)
    text = _fold_quotes(text).strip()
    text = re.sub(r"\s*;\s*", "; ", text)
    text = re.sub(r"\s+", " ", text)
    return text.strip(" ;")


def _build_full_artist_credit(lead_artist: str, featured_artist: str, full_artist: str = "") -> str:
    lead_artist = _clean_artist_credit_text(lead_artist)
    featured_artist = _clean_artist_credit_text(featured_artist)
    full_artist = _clean_artist_credit_text(full_artist)
    if full_artist:
        return full_artist
    parts = [p for p in [lead_artist, featured_artist] if p]
    return "; ".join(parts)


def _refresh_entry_fts_rows(cur: sqlite3.Cursor, rows: list[sqlite3.Row], full_artist: str) -> None:
    # entry_fts is a contentless FTS5 table in this app. A normal DELETE is not allowed,
    # so remove old tokens via the special 'delete' command and then insert fresh tokens.
    try:
        for row in rows:
            cur.execute(
                """
                INSERT INTO entry_fts(entry_fts, rowid, song_title_display, full_artist_display, normalized_display, raw_slug, source_file)
                VALUES('delete', ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(row["entry_id"]),
                    row["song_title_display"] or "",
                    row["old_full_artist_display"] or "",
                    row["old_normalized_display"] or "",
                    row["raw_slug"] or "",
                    row["source_file"] or "",
                ),
            )
            new_normalized_display = normalize_search_text(
                f"{row['song_title_display'] or ''} {full_artist} {row['raw_slug'] or ''}"
            )
            cur.execute(
                """
                INSERT INTO entry_fts(rowid, song_title_display, full_artist_display, normalized_display, raw_slug, source_file)
                VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    int(row["entry_id"]),
                    row["song_title_display"] or "",
                    full_artist,
                    new_normalized_display,
                    row["raw_slug"] or "",
                    row["source_file"] or "",
                ),
            )
    except Exception:
        # Search indexing should never make the primary DB cleanup fail.
        pass


def admin_update_song_artist_credits(
    canonical_song_id: int,
    lead_artist: str,
    featured_artist: str,
    full_artist: str,
    update_alias_artists: bool = True,
) -> tuple[bool, str]:
    lead_artist = _clean_artist_credit_text(lead_artist)
    featured_artist = _clean_artist_credit_text(featured_artist)
    full_artist = _build_full_artist_credit(lead_artist, featured_artist, full_artist)
    if not lead_artist:
        return False, "Lead artist cannot be blank."
    if not full_artist:
        return False, "Full artist credit cannot be blank."
    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"

    normalized_lead = normalize_search_text(lead_artist)
    normalized_featured = normalize_search_text(featured_artist)
    normalized_full = normalize_search_text(full_artist)

    conn = sqlite3.connect(str(DB_PATH))
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()
        src = cur.execute(
            """
            SELECT canonical_song_id, canonical_title, canonical_title_key
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (canonical_song_id,),
        ).fetchone()
        if src is None:
            return False, "Selected canonical song was not found."

        entry_rows = cur.execute(
            """
            SELECT
                e.entry_id,
                e.song_title_display,
                e.full_artist_display AS old_full_artist_display,
                e.normalized_display AS old_normalized_display,
                e.raw_slug,
                cw.source_file
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id = ?
            ORDER BY cw.chart_date, e.position, e.entry_id
            """,
            (canonical_song_id,),
        ).fetchall()
        if not entry_rows:
            return False, "No entry rows are attached to this canonical song."

        title_key = src["canonical_title_key"] or normalize_search_text(src["canonical_title"] or "")
        new_group_key = f"{title_key}||{normalized_full}"
        collision = cur.execute(
            """
            SELECT canonical_song_id
            FROM canonical_song
            WHERE canonical_group_key = ?
              AND canonical_song_id <> ?
            LIMIT 1
            """,
            (new_group_key, canonical_song_id),
        ).fetchone()
        if collision is not None:
            return False, "Another canonical song already uses this title + full artist key. Merge those songs first, or choose a different full artist credit."

        cur.execute("BEGIN")
        cur.execute(
            """
            UPDATE canonical_song
            SET canonical_artist = ?,
                canonical_full_artist = ?,
                canonical_lead_artist = ?,
                canonical_featured_artist = ?,
                canonical_artist_key = ?,
                canonical_group_key = ?
            WHERE canonical_song_id = ?
            """,
            (
                full_artist,
                full_artist,
                lead_artist,
                featured_artist,
                normalized_full,
                new_group_key,
                canonical_song_id,
            ),
        )

        cur.execute(
            """
            UPDATE entry
            SET artist_display = ?,
                featured_display = ?,
                full_artist_display = ?,
                lead_artist_display = ?,
                featured_artist_display = ?,
                normalized_artist = ?,
                normalized_featured = ?,
                normalized_full_artist = ?,
                normalized_lead_artist = ?,
                normalized_featured_artist = ?,
                canonical_artist_key = ?,
                canonical_group_key = ?,
                normalized_display = LOWER(TRIM(COALESCE(song_title_display, '') || ' ' || ? || ' ' || COALESCE(raw_slug, '')))
            WHERE canonical_song_id = ?
            """,
            (
                lead_artist,
                featured_artist,
                full_artist,
                lead_artist,
                featured_artist,
                normalized_lead,
                normalized_featured,
                normalized_full,
                normalized_lead,
                normalized_featured,
                normalized_full,
                new_group_key,
                full_artist,
                canonical_song_id,
            ),
        )

        if update_alias_artists and _admin_table_exists(conn, "song_alias"):
            alias_rows = cur.execute(
                "SELECT alias_id, alias_song_title FROM song_alias WHERE canonical_song_id = ?",
                (canonical_song_id,),
            ).fetchall()
            seen_alias_keys: set[str] = set()
            for alias in alias_rows:
                alias_title = alias["alias_song_title"] or src["canonical_title"] or ""
                alias_title_key = normalize_search_text(alias_title)
                alias_artist_key = normalized_full
                alias_group_key = f"{alias_title_key}||{alias_artist_key}"
                alias_display_key = normalize_search_text(f"{alias_title}||{full_artist}")
                if alias_display_key in seen_alias_keys:
                    cur.execute("DELETE FROM song_alias WHERE alias_id = ?", (int(alias["alias_id"]),))
                    continue
                seen_alias_keys.add(alias_display_key)
                try:
                    cur.execute(
                        """
                        UPDATE song_alias
                        SET alias_artist = ?,
                            alias_artist_key = ?,
                            alias_group_key = ?,
                            alias_display_key = ?
                        WHERE alias_id = ?
                        """,
                        (full_artist, alias_artist_key, alias_group_key, alias_display_key, int(alias["alias_id"])),
                    )
                except sqlite3.IntegrityError:
                    cur.execute("DELETE FROM song_alias WHERE alias_id = ?", (int(alias["alias_id"]),))

        try:
            _insert_song_alias_row(cur, canonical_song_id, src["canonical_title"] or "", full_artist)
        except Exception:
            pass

        _refresh_entry_fts_rows(cur, entry_rows, full_artist)
        _refresh_canonical_song_rollup(cur, canonical_song_id)
        conn.commit()
        _reset_app_caches()
        return True, f'Updated artist credits for "{src["canonical_title"]}" across {len(entry_rows)} chart entr{"y" if len(entry_rows) == 1 else "ies"}.'
    except Exception as exc:
        conn.rollback()
        return False, f"Artist credit update failed: {exc}"
    finally:
        conn.close()

def _insert_song_alias_row(cur: sqlite3.Cursor, canonical_song_id: int, old_title: str, old_artist: str) -> None:
    cols = _admin_table_columns("song_alias")
    if not cols:
        return

    payload: dict[str, object] = {}
    if "canonical_song_id" in cols:
        payload["canonical_song_id"] = canonical_song_id
    if "alias_song_title" in cols:
        payload["alias_song_title"] = old_title
    if "alias_artist" in cols:
        payload["alias_artist"] = old_artist
    alias_title_key = normalize_search_text(old_title)
    alias_artist_key = normalize_search_text(old_artist)
    alias_group_key = f"{alias_title_key}||{alias_artist_key}"
    if "alias_title_key" in cols:
        payload["alias_title_key"] = alias_title_key
    if "alias_artist_key" in cols:
        payload["alias_artist_key"] = alias_artist_key
    if "alias_group_key" in cols:
        payload["alias_group_key"] = alias_group_key
    if "week_count" in cols:
        payload["week_count"] = 0
    if "entry_count" in cols:
        payload["entry_count"] = 0
    if "first_chart_date" in cols:
        payload["first_chart_date"] = None
    if "last_chart_date" in cols:
        payload["last_chart_date"] = None
    if "alias_display_key" in cols:
        payload["alias_display_key"] = normalize_search_text(f"{old_title}||{old_artist}")

    if not payload or "canonical_song_id" not in payload or "alias_song_title" not in payload:
        return

    where_bits = []
    where_vals: list[object] = []
    for key in payload:
        if payload[key] is None:
            where_bits.append(f"{key} IS NULL")
        else:
            where_bits.append(f"{key} = ?")
            where_vals.append(payload[key])
    exists_sql = f"SELECT 1 FROM song_alias WHERE {' AND '.join(where_bits)} LIMIT 1"
    exists = cur.execute(exists_sql, tuple(where_vals)).fetchone()
    if exists:
        return

    insert_cols = list(payload.keys())
    insert_vals = [payload[c] for c in insert_cols]
    placeholders = ", ".join(["?"] * len(insert_cols))
    cur.execute(
        f"INSERT INTO song_alias ({', '.join(insert_cols)}) VALUES ({placeholders})",
        insert_vals,
    )


def admin_rename_canonical_song(canonical_song_id: int, new_title: str) -> tuple[bool, str]:
    new_title = (new_title or "").strip()
    if not new_title:
        return False, "New canonical song title cannot be blank."

    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"

    conn = sqlite3.connect(str(DB_PATH))
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        row = cur.execute(
            """
            SELECT
                canonical_song_id,
                canonical_title,
                COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (canonical_song_id,),
        ).fetchone()
        if row is None:
            return False, "Selected canonical song was not found."

        old_title = (row["canonical_title"] or "").strip()
        old_artist = (row["canonical_artist"] or "").strip()
        if normalize_search_text(old_title) == normalize_search_text(new_title):
            return False, "The new title matches the current canonical title."

        collision = cur.execute(
            """
            SELECT canonical_song_id
            FROM canonical_song
            WHERE LOWER(TRIM(canonical_title)) = LOWER(TRIM(?))
              AND canonical_song_id <> ?
            LIMIT 1
            """,
            (new_title, canonical_song_id),
        ).fetchone()
        if collision is not None:
            return False, "Another canonical song already uses that exact title."

        cur.execute("BEGIN")
        cur.execute(
            "UPDATE canonical_song SET canonical_title = ? WHERE canonical_song_id = ?",
            (new_title, canonical_song_id),
        )
        try:
            _insert_song_alias_row(cur, canonical_song_id, old_title, old_artist)
        except Exception:
            pass
        conn.commit()
        _reset_app_caches()
        return True, f'Renamed "{old_title}" to "{new_title}".'
    except Exception as exc:
        conn.rollback()
        return False, f"Song rename failed: {exc}"
    finally:
        conn.close()


def _refresh_canonical_song_rollup(cur: sqlite3.Cursor, canonical_song_id: int) -> None:
    row = cur.execute(
        """
        SELECT
            COUNT(*) AS entry_count,
            MIN(cw.chart_date) AS first_chart_date,
            MAX(cw.chart_date) AS last_chart_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.canonical_song_id = ?
        """,
        (canonical_song_id,),
    ).fetchone()
    entry_count = int(row[0] or 0) if row is not None else 0
    first_chart_date = row[1] if row is not None else None
    last_chart_date = row[2] if row is not None else None
    alias_count_row = cur.execute(
        "SELECT COUNT(*) FROM song_alias WHERE canonical_song_id = ?",
        (canonical_song_id,),
    ).fetchone()
    alias_count = int(alias_count_row[0] or 0) if alias_count_row is not None else 0
    cur.execute(
        """
        UPDATE canonical_song
        SET entry_count = ?, alias_count = ?, first_chart_date = ?, last_chart_date = ?
        WHERE canonical_song_id = ?
        """,
        (entry_count, alias_count, first_chart_date, last_chart_date, canonical_song_id),
    )


def _recalculate_derived_markers_with_cursor(cur: sqlite3.Cursor) -> tuple[int, int, int]:
    """Rebuild DEBUT / TOP DEBUT / RE-ENTRY flags from current canonical_song_id assignments."""
    rows = cur.execute(
        """
        SELECT
            e.entry_id,
            e.chart_week_id,
            e.position,
            e.canonical_song_id,
            e.normalized_song_title,
            e.normalized_full_artist,
            cw.chart_date
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        ORDER BY cw.chart_date, e.position, e.entry_id
        """
    ).fetchall()

    by_week: dict[int, list[sqlite3.Row]] = {}
    week_order: list[int] = []
    for row in rows:
        week_id = int(row["chart_week_id"])
        if week_id not in by_week:
            by_week[week_id] = []
            week_order.append(week_id)
        by_week[week_id].append(row)

    def _entry_song_key(row: sqlite3.Row) -> str:
        canonical_song_id = row["canonical_song_id"]
        if canonical_song_id is not None:
            return f"cs:{int(canonical_song_id)}"
        title_key = normalize_search_text(row["normalized_song_title"])
        artist_key = normalize_search_text(row["normalized_full_artist"])
        if title_key and artist_key:
            return f"fallback:{title_key}||{artist_key}"
        return f"entry:{int(row['entry_id'])}"

    seen_song_keys: set[str] = set()
    previous_week_song_keys: set[str] = set()
    updates: list[tuple[int, int, int, object, int]] = []
    debut_count = 0
    top_debut_count = 0
    reentry_count = 0

    for week_id in week_order:
        week_rows = by_week[week_id]
        week_updates: list[dict[str, object]] = []
        current_week_song_keys: set[str] = set()

        for row in week_rows:
            song_key = _entry_song_key(row)
            current_week_song_keys.add(song_key)
            is_debut = song_key not in seen_song_keys
            is_reentry = (not is_debut) and song_key not in previous_week_song_keys
            week_updates.append(
                {
                    "entry_id": int(row["entry_id"]),
                    "position": int(row["position"] or 9999),
                    "is_debut": bool(is_debut),
                    "is_top_debut": False,
                    "is_reentry": bool(is_reentry),
                    "marker": None,
                }
            )

        debut_rows = [u for u in week_updates if u["is_debut"]]
        if debut_rows:
            top_debut = min(debut_rows, key=lambda u: (int(u["position"]), int(u["entry_id"])))
            top_debut["is_top_debut"] = True

        for u in week_updates:
            if u["is_debut"]:
                debut_count += 1
                if u["is_top_debut"]:
                    top_debut_count += 1
                    u["marker"] = "TOP DEBUT"
                else:
                    u["marker"] = "DEBUT"
            elif u["is_reentry"]:
                reentry_count += 1
                u["marker"] = "RE-ENTRY"

            updates.append(
                (
                    1 if u["is_debut"] else 0,
                    1 if u["is_top_debut"] else 0,
                    1 if u["is_reentry"] else 0,
                    u["marker"],
                    int(u["entry_id"]),
                )
            )

        seen_song_keys.update(current_week_song_keys)
        previous_week_song_keys = current_week_song_keys

    cur.executemany(
        """
        UPDATE entry
        SET derived_is_debut = ?,
            derived_is_top_debut = ?,
            derived_is_reentry = ?,
            derived_marker = ?
        WHERE entry_id = ?
        """,
        updates,
    )
    return len(updates), debut_count, reentry_count


def admin_recalculate_derived_markers() -> tuple[bool, str]:
    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.cursor()
        cur.execute("BEGIN")
        total, debut_count, reentry_count = _recalculate_derived_markers_with_cursor(cur)
        conn.commit()
        _reset_app_caches()
        return True, f"Recalculated derived markers for {total:,} chart entries ({debut_count:,} debuts, {reentry_count:,} re-entries)."
    except Exception as exc:
        conn.rollback()
        return False, f"Derived marker recalculation failed: {exc}"
    finally:
        conn.close()


def admin_merge_canonical_songs(source_canonical_song_id: int, target_canonical_song_id: int) -> tuple[bool, str]:
    if source_canonical_song_id == target_canonical_song_id:
        return False, "Choose two different canonical songs."

    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"

    conn = sqlite3.connect(str(DB_PATH))
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        src = cur.execute(
            """
            SELECT canonical_song_id, canonical_title, COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist,
                   canonical_title_key, canonical_artist_key, canonical_group_key
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (source_canonical_song_id,),
        ).fetchone()
        tgt = cur.execute(
            """
            SELECT canonical_song_id, canonical_title, COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist,
                   canonical_title_key, canonical_artist_key, canonical_group_key
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (target_canonical_song_id,),
        ).fetchone()
        if src is None or tgt is None:
            return False, "Source or target canonical song was not found."

        cur.execute("BEGIN")

        cur.execute(
            """
            UPDATE entry
            SET canonical_song_id = ?,
                canonical_title_key = ?,
                canonical_artist_key = ?,
                canonical_group_key = ?
            WHERE canonical_song_id = ?
            """,
            (
                int(tgt["canonical_song_id"]),
                tgt["canonical_title_key"],
                tgt["canonical_artist_key"],
                tgt["canonical_group_key"],
                int(src["canonical_song_id"]),
            ),
        )

        try:
            _insert_song_alias_row(cur, int(tgt["canonical_song_id"]), (src["canonical_title"] or "").strip(), (src["canonical_artist"] or "").strip())
        except Exception:
            pass

        if "song_alias" in {row[0] for row in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}:
            alias_rows = cur.execute(
                """
                SELECT alias_song_title, alias_artist
                FROM song_alias
                WHERE canonical_song_id = ?
                """,
                (int(src["canonical_song_id"]),),
            ).fetchall()
            for alias_song_title, alias_artist in alias_rows:
                try:
                    _insert_song_alias_row(cur, int(tgt["canonical_song_id"]), alias_song_title, alias_artist)
                except Exception:
                    pass
            cur.execute("DELETE FROM song_alias WHERE canonical_song_id = ?", (int(src["canonical_song_id"]),))

        cur.execute("DELETE FROM canonical_song WHERE canonical_song_id = ?", (int(src["canonical_song_id"]),))
        _refresh_canonical_song_rollup(cur, int(tgt["canonical_song_id"]))
        _recalculate_derived_markers_with_cursor(cur)

        conn.commit()
        _reset_app_caches()
        return True, f'Merged "{src["canonical_title"]}" into "{tgt["canonical_title"]}".'
    except Exception as exc:
        conn.rollback()
        return False, f"Song merge failed: {exc}"
    finally:
        conn.close()




@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_entries_for_canonical_song(canonical_song_id: int) -> pd.DataFrame:
    conn = get_connection()
    if not _admin_table_exists(conn, "entry"):
        return pd.DataFrame(columns=["entry_id", "chart_date", "position", "song", "artist", "lead_artist", "featured_artist", "derived_marker"])
    return pd.read_sql_query(
        """
        SELECT
            e.entry_id,
            cw.chart_date,
            e.position,
            e.song_title_display AS song,
            e.full_artist_display AS artist,
            e.lead_artist_display AS lead_artist,
            e.featured_artist_display AS featured_artist,
            e.derived_marker
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        WHERE e.canonical_song_id = ?
        ORDER BY cw.chart_date, e.position, e.entry_id
        """,
        conn,
        params=(canonical_song_id,),
    )


def _song_key_parts(title: object, artist: object) -> tuple[str, str, str]:
    title_key = normalize_search_text(title)
    artist_key = normalize_search_text(artist)
    group_key = f"{title_key}||{artist_key}"
    return title_key, artist_key, group_key


def _create_canonical_song_row(cur: sqlite3.Cursor, title: str, artist: str) -> int:
    title = (title or "").strip()
    artist = (artist or "").strip()
    title_key, artist_key, group_key = _song_key_parts(title, artist)
    cur.execute(
        """
        INSERT INTO canonical_song (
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
        ) VALUES (?, ?, ?, ?, ?, 0, 0, NULL, NULL, ?, ?, '')
        """,
        (title, artist, title_key, artist_key, group_key, artist, artist),
    )
    return int(cur.lastrowid)


def admin_split_canonical_song(source_canonical_song_id: int, entry_ids: list[int], new_title: str, new_artist: str) -> tuple[bool, str]:
    entry_ids = [int(x) for x in (entry_ids or [])]
    new_title = (new_title or "").strip()
    new_artist = (new_artist or "").strip()

    if not entry_ids:
        return False, "Choose at least one chart entry to split out."
    if not new_title:
        return False, "New canonical song title cannot be blank."
    if not new_artist:
        return False, "New canonical artist cannot be blank."
    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"

    placeholders = ",".join("?" for _ in entry_ids)
    conn = sqlite3.connect(str(DB_PATH))
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        src = cur.execute(
            """
            SELECT canonical_song_id, canonical_title, COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (source_canonical_song_id,),
        ).fetchone()
        if src is None:
            return False, "Source canonical song was not found."

        selected = cur.execute(
            f"""
            SELECT
                e.entry_id,
                e.song_title_display,
                e.full_artist_display,
                cw.chart_date,
                e.position
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id = ?
              AND e.entry_id IN ({placeholders})
            ORDER BY cw.chart_date, e.position, e.entry_id
            """,
            (source_canonical_song_id, *entry_ids),
        ).fetchall()
        if len(selected) != len(set(entry_ids)):
            return False, "One or more selected entries no longer belongs to the source canonical song."

        title_key, artist_key, group_key = _song_key_parts(new_title, new_artist)

        cur.execute("BEGIN")

        existing_target = cur.execute(
            """
            SELECT canonical_song_id, canonical_title, COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist
            FROM canonical_song
            WHERE canonical_group_key = ?
            """,
            (group_key,),
        ).fetchone()
        created_new_canonical = False
        if existing_target is not None:
            new_canonical_song_id = int(existing_target["canonical_song_id"])
            if new_canonical_song_id == int(source_canonical_song_id):
                conn.rollback()
                return False, "The requested split title/artist resolves to the same canonical song. Use a different title or artist, or leave these entries in the source song."
        else:
            new_canonical_song_id = _create_canonical_song_row(cur, new_title, new_artist)
            created_new_canonical = True

        cur.execute(
            f"""
            UPDATE entry
            SET canonical_song_id = ?,
                canonical_title_key = ?,
                canonical_artist_key = ?,
                canonical_group_key = ?
            WHERE canonical_song_id = ?
              AND entry_id IN ({placeholders})
            """,
            (new_canonical_song_id, title_key, artist_key, group_key, source_canonical_song_id, *entry_ids),
        )

        # Preserve the selected visible variants as aliases for the new canonical song.
        for row in selected:
            try:
                _insert_song_alias_row(
                    cur,
                    new_canonical_song_id,
                    (row["song_title_display"] or "").strip() or new_title,
                    (row["full_artist_display"] or "").strip() or new_artist,
                )
            except Exception:
                pass

        # Also keep the new canonical label as an alias, which helps future imports land here.
        try:
            _insert_song_alias_row(cur, new_canonical_song_id, new_title, new_artist)
        except Exception:
            pass

        _refresh_canonical_song_rollup(cur, source_canonical_song_id)
        _refresh_canonical_song_rollup(cur, new_canonical_song_id)
        _recalculate_derived_markers_with_cursor(cur)

        conn.commit()
        _reset_app_caches()
        target_phrase = "new canonical song" if created_new_canonical else "existing canonical song"
        return True, f'Split {len(selected)} chart entr{"y" if len(selected) == 1 else "ies"} from "{src["canonical_title"]}" into {target_phrase} "{new_title}".'
    except Exception as exc:
        conn.rollback()
        return False, f"Song split failed: {exc}"
    finally:
        conn.close()

def _ensure_artist_key_override_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS artist_key_override (
            source_artist_key TEXT PRIMARY KEY,
            target_artist_key TEXT NOT NULL,
            preferred_display TEXT,
            updated_at TEXT DEFAULT CURRENT_TIMESTAMP
        )
        """
    )


def admin_save_artist_key_merge(source_artist_key: str, target_artist_key: str, preferred_display: str) -> tuple[bool, str]:
    source_key = normalize_search_text(source_artist_key)
    target_key = normalize_search_text(target_artist_key)
    preferred_display = (preferred_display or "").strip()
    if not source_key:
        return False, "Source artist key is blank."
    if not target_key:
        return False, "Target artist key is blank."

    conn = sqlite3.connect(str(DB_PATH))
    try:
        _ensure_artist_key_override_table(conn)
        conn.execute("BEGIN")
        conn.execute(
            """
            INSERT INTO artist_key_override (source_artist_key, target_artist_key, preferred_display, updated_at)
            VALUES (?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(source_artist_key) DO UPDATE SET
                target_artist_key = excluded.target_artist_key,
                preferred_display = CASE
                    WHEN excluded.preferred_display IS NULL OR excluded.preferred_display = '' THEN artist_key_override.preferred_display
                    ELSE excluded.preferred_display
                END,
                updated_at = CURRENT_TIMESTAMP
            """,
            (source_key, target_key, preferred_display or None),
        )
        if preferred_display:
            conn.execute(
                """
                INSERT INTO artist_key_override (source_artist_key, target_artist_key, preferred_display, updated_at)
                VALUES (?, ?, ?, CURRENT_TIMESTAMP)
                ON CONFLICT(source_artist_key) DO UPDATE SET
                    target_artist_key = excluded.target_artist_key,
                    preferred_display = excluded.preferred_display,
                    updated_at = CURRENT_TIMESTAMP
                """,
                (target_key, target_key, preferred_display),
            )
        conn.commit()
        _reset_app_caches()
        if source_key == target_key:
            return True, f'Saved preferred display for "{target_key}".'
        return True, f'Merged "{source_key}" into "{target_key}".'
    except Exception as exc:
        conn.rollback()
        return False, f"Artist merge failed: {exc}"
    finally:
        conn.close()


def admin_delete_artist_key_override(source_artist_key: str) -> tuple[bool, str]:
    source_key = normalize_search_text(source_artist_key)
    if not source_key:
        return False, "Source artist key is blank."

    conn = sqlite3.connect(str(DB_PATH))
    try:
        _ensure_artist_key_override_table(conn)
        cur = conn.cursor()
        cur.execute("BEGIN")
        cur.execute("DELETE FROM artist_key_override WHERE source_artist_key = ?", (source_key,))
        deleted = cur.rowcount
        conn.commit()
        _reset_app_caches()
        if deleted:
            return True, f'Deleted saved override for "{source_key}".'
        return False, f'No saved override exists for "{source_key}".'
    except Exception as exc:
        conn.rollback()
        return False, f"Delete override failed: {exc}"
    finally:
        conn.close()


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_artist_key_override_rows() -> pd.DataFrame:
    if not Path(DB_PATH).exists():
        return pd.DataFrame(columns=["source_artist_key", "target_artist_key", "preferred_display", "updated_at"])
    conn = sqlite3.connect(str(DB_PATH))
    try:
        tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "artist_key_override" not in tables:
            return pd.DataFrame(columns=["source_artist_key", "target_artist_key", "preferred_display", "updated_at"])
        return pd.read_sql_query(
            "SELECT source_artist_key, target_artist_key, COALESCE(preferred_display, '') AS preferred_display, updated_at FROM artist_key_override ORDER BY target_artist_key, source_artist_key",
            conn,
        )
    finally:
        conn.close()


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_artist_alias_audit() -> pd.DataFrame:
    chart = load_analytics_base()
    credits = build_artist_credit_rows(chart)
    if credits.empty:
        return pd.DataFrame(columns=["artist_key", "display_artist", "raw_artist_variants", "lead_weeks", "featured_weeks"])

    grouped = (
        credits.groupby(["artist_key"], dropna=True)
        .agg(
            raw_artist_variants=("artist", lambda s: int(s.dropna().astype(str).nunique())),
            lead_weeks=("artist_role_mode", lambda s: int((s == "Lead").sum())),
            featured_weeks=("artist_role_mode", lambda s: int((s == "Featured").sum())),
        )
        .reset_index()
    )
    name_map = (
        credits.groupby("artist_key", dropna=True)["artist"]
        .agg(lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else "")
        .reset_index()
        .rename(columns={"artist": "display_artist"})
    )
    out = grouped.merge(name_map, on="artist_key", how="left")
    out["display_artist"] = out.apply(
        lambda r: preferred_artist_display(r["artist_key"], r["display_artist"]),
        axis=1,
    )
    return out.sort_values(["raw_artist_variants", "lead_weeks", "display_artist"], ascending=[False, False, True])


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_artist_variants_for_key(artist_key: str) -> pd.DataFrame:
    chart = load_analytics_base()
    credits = build_artist_credit_rows(chart)
    if credits.empty:
        return pd.DataFrame(columns=["artist_variant", "role_mode", "chart_weeks", "first_date", "last_date", "best_peak"])
    subset = credits.loc[credits["artist_key"] == artist_key].copy()
    if subset.empty:
        return pd.DataFrame(columns=["artist_variant", "role_mode", "chart_weeks", "first_date", "last_date", "best_peak"])
    return (
        subset.groupby(["artist", "artist_role_mode"], dropna=True)
        .agg(
            chart_weeks=("entry_id", "nunique"),
            first_date=("chart_date", "min"),
            last_date=("chart_date", "max"),
            best_peak=("position", "min"),
        )
        .reset_index()
        .rename(columns={"artist": "artist_variant", "artist_role_mode": "role_mode"})
        .sort_values(["chart_weeks", "best_peak", "artist_variant"], ascending=[False, True, True])
    )


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_db_stats() -> dict[str, object]:
    conn = get_connection()

    def scalar(sql: str) -> object:
        row = conn.execute(sql).fetchone()
        return row[0] if row is not None else None

    stats = {
        "chart_weeks": scalar("SELECT COUNT(*) FROM chart_week") if _admin_table_exists(conn, "chart_week") else 0,
        "entries": scalar("SELECT COUNT(*) FROM entry") if _admin_table_exists(conn, "entry") else 0,
        "canonical_songs": scalar("SELECT COUNT(*) FROM canonical_song") if _admin_table_exists(conn, "canonical_song") else 0,
        "song_aliases": scalar("SELECT COUNT(*) FROM song_alias") if _admin_table_exists(conn, "song_alias") else 0,
        "first_chart_date": scalar("SELECT MIN(chart_date) FROM chart_week") if _admin_table_exists(conn, "chart_week") else None,
        "last_chart_date": scalar("SELECT MAX(chart_date) FROM chart_week") if _admin_table_exists(conn, "chart_week") else None,
    }
    artist_audit = admin_artist_alias_audit()
    stats["artist_keys"] = int(artist_audit["artist_key"].nunique()) if not artist_audit.empty else 0
    stats["artist_variants"] = int(artist_audit["raw_artist_variants"].sum()) if not artist_audit.empty else 0
    return stats




@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_known_anomalies() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "chart_date": "2004-02-24",
                "issue_type": "Source anomaly",
                "severity": "Info",
                "summary": "Original written chart duplicates Janet Jackson's 'Anyplace, Anyplace' at #19 and #23.",
                "status": "Preserve as written",
                "notes": "Treat as a documented historical source anomaly rather than a DB/import error.",
            },
        ]
    )

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def admin_data_quality_checks() -> dict[str, pd.DataFrame]:
    conn = get_connection()
    checks: dict[str, pd.DataFrame] = {}

    if _admin_table_exists(conn, "chart_week"):
        checks["duplicate_chart_dates"] = pd.read_sql_query(
            """
            SELECT chart_date, COUNT(*) AS chart_count
            FROM chart_week
            GROUP BY chart_date
            HAVING COUNT(*) > 1
            ORDER BY chart_date
            """,
            conn,
        )
    else:
        checks["duplicate_chart_dates"] = pd.DataFrame()

    if _admin_table_exists(conn, "entry") and _admin_table_exists(conn, "chart_week"):
        checks["entry_count_issues"] = pd.read_sql_query(
            """
            SELECT
                cw.chart_date,
                COUNT(*) AS entry_count
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            GROUP BY e.chart_week_id, cw.chart_date
            HAVING COUNT(*) <> 40
            ORDER BY cw.chart_date
            """,
            conn,
        )
        checks["duplicate_positions"] = pd.read_sql_query(
            """
            SELECT
                cw.chart_date,
                e.position,
                COUNT(*) AS row_count
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            GROUP BY e.chart_week_id, cw.chart_date, e.position
            HAVING COUNT(*) > 1
            ORDER BY cw.chart_date, e.position
            """,
            conn,
        )
        checks["duplicate_canonical_song_rows"] = pd.read_sql_query(
            """
            SELECT
                cw.chart_date,
                e.canonical_song_id,
                COALESCE(cs.canonical_title, e.song_title_display) AS song,
                COUNT(*) AS appearances
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            LEFT JOIN canonical_song cs ON cs.canonical_song_id = e.canonical_song_id
            WHERE e.canonical_song_id IS NOT NULL
            GROUP BY e.chart_week_id, cw.chart_date, e.canonical_song_id, song
            HAVING COUNT(*) > 1
            ORDER BY cw.chart_date, song
            """,
            conn,
        )
        checks["missing_song_mappings"] = pd.read_sql_query(
            """
            SELECT
                cw.chart_date,
                e.position,
                e.song_title_display AS song,
                e.full_artist_display AS artist
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id IS NULL
            ORDER BY cw.chart_date, e.position
            """,
            conn,
        )
    else:
        checks["entry_count_issues"] = pd.DataFrame()
        checks["duplicate_positions"] = pd.DataFrame()
        checks["duplicate_canonical_song_rows"] = pd.DataFrame()
        checks["missing_song_mappings"] = pd.DataFrame()

    return checks



# --- Year-End chart imports -------------------------------------------------
# Added by patch_tc_top40_year_end_imports.py

def _ye_clean_text(value: object) -> str:
    if value is None:
        return ""
    try:
        if pd.isna(value):
            return ""
    except Exception:
        pass
    return re.sub(r"\s+", " ", str(value).strip())


def _ye_norm(value: object) -> str:
    try:
        return normalize_search_text(value)
    except Exception:
        text = _ye_clean_text(value).lower()
        text = re.sub(r"[\u2018\u2019]", "'", text)
        text = re.sub(r"[\u201c\u201d]", '"', text)
        text = re.sub(r"\s+", " ", text).strip()
        return text


def _ye_full_artist(artist: object, featured: object = "") -> str:
    artist_txt = _ye_clean_text(artist)
    feat_txt = _ye_clean_text(featured)
    if artist_txt and feat_txt:
        return f"{artist_txt} feat. {feat_txt}"
    return artist_txt or feat_txt


def _ye_table_exists(conn: sqlite3.Connection, table_name: str) -> bool:
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (table_name,),
    ).fetchone()
    return row is not None


def _ye_table_cols(conn: sqlite3.Connection, table_name: str) -> set[str]:
    if not _ye_table_exists(conn, table_name):
        return set()
    return {str(r[1]) for r in conn.execute(f"PRAGMA table_info({table_name})").fetchall()}


def ensure_year_end_schema(conn: sqlite3.Connection | None = None) -> None:
    own_conn = conn is None
    if conn is None:
        conn = get_connection()
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS year_end_chart (
            year INTEGER PRIMARY KEY,
            source_name TEXT,
            source_file TEXT,
            row_count INTEGER NOT NULL DEFAULT 0,
            imported_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            notes TEXT
        );

        CREATE TABLE IF NOT EXISTS year_end_entry (
            year_end_entry_id INTEGER PRIMARY KEY AUTOINCREMENT,
            year INTEGER NOT NULL,
            position INTEGER NOT NULL,
            points REAL,
            raw_artist TEXT,
            raw_featured TEXT,
            raw_song_title TEXT,
            raw_slug TEXT,
            artist_display TEXT,
            featured_display TEXT,
            full_artist_display TEXT,
            song_title_display TEXT,
            normalized_artist TEXT,
            normalized_featured TEXT,
            normalized_full_artist TEXT,
            normalized_song_title TEXT,
            normalized_display TEXT,
            canonical_song_id INTEGER,
            source_file TEXT,
            source_row INTEGER,
            FOREIGN KEY(year) REFERENCES year_end_chart(year) ON DELETE CASCADE,
            UNIQUE(year, position)
        );

        CREATE INDEX IF NOT EXISTS idx_year_end_entry_year_pos
            ON year_end_entry(year, position);
        CREATE INDEX IF NOT EXISTS idx_year_end_entry_canonical_song
            ON year_end_entry(canonical_song_id);
        CREATE INDEX IF NOT EXISTS idx_year_end_entry_norm
            ON year_end_entry(normalized_song_title, normalized_full_artist);
        """
    )
    conn.commit()
    if own_conn and hasattr(conn, "close"):
        try:
            conn.close()
        except Exception:
            pass


_YE_COL_ALIASES = {
    "position": ["position", "pos", "rank", "ranking", "year end rank", "year-end rank", "year_end_rank", "#"],
    "song": ["song", "song title", "title", "track", "track title", "name"],
    "artist": ["artist", "lead artist", "main artist", "artist name", "artists"],
    "featured": ["featured", "feature", "featuring", "feat", "feat.", "guest", "guests"],
    "full_artist": ["full artist", "full_artist", "combined artist", "combined_artist", "artist + featured", "artist/featured"],
    "points": ["points", "pts", "score", "year end points", "year-end points", "plays", "playcount", "weighted plays"],
    "slug": ["slug", "raw slug", "crownnote slug", "url", "link"],
    "year": ["year", "chart year", "year-end year", "year_end_year"],
}


def _ye_col_key(col: object) -> str:
    return re.sub(r"[^0-9a-z]+", " ", _ye_clean_text(col).lower()).strip()


def _ye_find_col(columns: list[object], logical_name: str) -> object | None:
    keyed = {_ye_col_key(c): c for c in columns}
    for alias in _YE_COL_ALIASES.get(logical_name, []):
        key = _ye_col_key(alias)
        if key in keyed:
            return keyed[key]
    # Loose contains fallback, useful for exported headers like "Year End Points".
    aliases = [_ye_col_key(a) for a in _YE_COL_ALIASES.get(logical_name, [])]
    for key, original in keyed.items():
        if any(alias and alias in key for alias in aliases):
            return original
    return None


def _ye_year_from_text(text: object) -> int | None:
    s = _ye_clean_text(text)
    if not s:
        return None
    # Prefer explicit 4-digit years in filenames/sheets.
    years = [int(y) for y in re.findall(r"(?<!\d)(19\d{2}|20\d{2})(?!\d)", s)]
    if years:
        return years[-1]
    # Accept compact names such as TCTOP40YE23 only as a fallback.
    m = re.search(r"(?:^|[^0-9])([0-9]{2})(?:[^0-9]|$)", s)
    if m:
        yy = int(m.group(1))
        return 2000 + yy if yy <= 69 else 1900 + yy
    return None


def _ye_read_spreadsheet_bytes(name: str, raw: bytes) -> list[tuple[str, pd.DataFrame]]:
    import io as _io
    suffix = Path(name).suffix.lower()
    sheets: list[tuple[str, pd.DataFrame]] = []
    if suffix == ".csv":
        df = pd.read_csv(_io.BytesIO(raw), dtype=str, keep_default_na=False)
        sheets.append((Path(name).name, df))
    elif suffix in {".xlsx", ".xls"}:
        excel = pd.ExcelFile(_io.BytesIO(raw))
        for sheet in excel.sheet_names:
            df = pd.read_excel(excel, sheet_name=sheet, dtype=str, keep_default_na=False)
            if not df.empty:
                sheets.append((f"{Path(name).name}::{sheet}", df))
    return sheets


def _ye_uploaded_file_members(file_name: str, raw: bytes) -> list[tuple[str, bytes]]:
    import io as _io
    import zipfile as _zipfile
    suffix = Path(file_name).suffix.lower()
    if suffix == ".zip":
        out: list[tuple[str, bytes]] = []
        with _zipfile.ZipFile(_io.BytesIO(raw)) as zf:
            for member in sorted(zf.namelist()):
                if member.endswith("/"):
                    continue
                if Path(member).suffix.lower() in {".csv", ".xlsx", ".xls"}:
                    out.append((member, zf.read(member)))
        return out
    return [(file_name, raw)]


def _ye_coerce_position(value: object) -> int | None:
    text = _ye_clean_text(value).lstrip("#")
    if not text:
        return None
    try:
        return int(float(text))
    except Exception:
        m = re.search(r"\d+", text)
        return int(m.group(0)) if m else None


def _ye_coerce_points(value: object) -> float | None:
    text = _ye_clean_text(value).replace(",", "")
    if not text:
        return None
    try:
        return float(text)
    except Exception:
        return None


def parse_year_end_uploads(uploaded_files: list[object], default_year: int | None = None) -> tuple[pd.DataFrame, list[str]]:
    rows: list[dict[str, object]] = []
    issues: list[str] = []
    for uploaded in uploaded_files or []:
        file_name = getattr(uploaded, "name", "uploaded_file")
        raw = uploaded.getvalue() if hasattr(uploaded, "getvalue") else bytes(uploaded)
        try:
            members = _ye_uploaded_file_members(file_name, raw)
        except Exception as exc:
            issues.append(f"{file_name}: could not open file/zip ({exc})")
            continue
        if not members:
            issues.append(f"{file_name}: no CSV/XLSX/XLS files found")
            continue
        for member_name, member_bytes in members:
            try:
                sheets = _ye_read_spreadsheet_bytes(member_name, member_bytes)
            except Exception as exc:
                issues.append(f"{file_name} :: {member_name}: could not read ({exc})")
                continue
            for sheet_name, df in sheets:
                if df is None or df.empty:
                    continue
                df = df.dropna(how="all").copy()
                if df.empty:
                    continue
                columns = list(df.columns)
                pos_col = _ye_find_col(columns, "position")
                song_col = _ye_find_col(columns, "song")
                artist_col = _ye_find_col(columns, "artist")
                featured_col = _ye_find_col(columns, "featured")
                full_artist_col = _ye_find_col(columns, "full_artist")
                points_col = _ye_find_col(columns, "points")
                slug_col = _ye_find_col(columns, "slug")
                year_col = _ye_find_col(columns, "year")

                if pos_col is None or song_col is None or (artist_col is None and full_artist_col is None):
                    issues.append(
                        f"{file_name} :: {sheet_name}: missing required columns. Need rank/position, song/title, and artist/full artist. Found: {', '.join(map(str, columns))}"
                    )
                    continue

                guessed_year = _ye_year_from_text(sheet_name) or _ye_year_from_text(member_name) or _ye_year_from_text(file_name) or default_year
                for source_idx, row in df.reset_index(drop=True).iterrows():
                    position = _ye_coerce_position(row.get(pos_col))
                    if position is None:
                        continue
                    song = _ye_clean_text(row.get(song_col))
                    artist = _ye_clean_text(row.get(artist_col)) if artist_col is not None else ""
                    featured = _ye_clean_text(row.get(featured_col)) if featured_col is not None else ""
                    full_artist = _ye_clean_text(row.get(full_artist_col)) if full_artist_col is not None else _ye_full_artist(artist, featured)
                    if not artist and full_artist:
                        artist = full_artist
                    year_val = _ye_year_from_text(row.get(year_col)) if year_col is not None else guessed_year
                    if not year_val:
                        issues.append(f"{file_name} :: {sheet_name}: could not determine year; set Default year before import")
                        continue
                    if not song or not full_artist:
                        issues.append(f"{file_name} :: {sheet_name} row {source_idx + 2}: missing song or artist")
                        continue
                    slug = _ye_clean_text(row.get(slug_col)) if slug_col is not None else ""
                    points = _ye_coerce_points(row.get(points_col)) if points_col is not None else None
                    rows.append(
                        {
                            "year": int(year_val),
                            "position": int(position),
                            "points": points,
                            "song": song,
                            "artist": artist,
                            "featured": featured,
                            "full_artist": full_artist,
                            "slug": slug,
                            "source_file": Path(file_name).name if file_name != member_name else Path(member_name).name,
                            "source_member": member_name,
                            "source_row": int(source_idx + 2),
                        }
                    )
    out = pd.DataFrame(rows)
    if not out.empty:
        out = out.sort_values(["year", "position", "source_file", "source_row"]).reset_index(drop=True)
        dupes = out[out.duplicated(subset=["year", "position"], keep=False)]
        if not dupes.empty:
            pairs = dupes[["year", "position"]].drop_duplicates().head(12)
            issues.append("Duplicate year/position rows found: " + ", ".join(f"{int(r.year)} #{int(r.position)}" for r in pairs.itertuples()))
    return out, issues


def _ye_match_canonical_song_id(conn: sqlite3.Connection, song: str, full_artist: str, artist: str = "") -> int | None:
    song_n = _ye_norm(song)
    full_n = _ye_norm(full_artist)
    artist_n = _ye_norm(artist or full_artist)
    if not song_n:
        return None

    if _ye_table_exists(conn, "song_alias"):
        alias_cols = _ye_table_cols(conn, "song_alias")
        if {"canonical_song_id", "alias_song_title", "alias_artist"}.issubset(alias_cols):
            rows = conn.execute(
                "SELECT canonical_song_id, alias_song_title, alias_artist FROM song_alias WHERE COALESCE(alias_song_title, '') <> ''",
            ).fetchall()
            for r in rows:
                if _ye_norm(r[1]) == song_n and _ye_norm(r[2]) in {full_n, artist_n}:
                    try:
                        return int(r[0])
                    except Exception:
                        return None

    if _ye_table_exists(conn, "canonical_song"):
        cols = _ye_table_cols(conn, "canonical_song")
        title_col = "canonical_title" if "canonical_title" in cols else None
        id_col = "canonical_song_id" if "canonical_song_id" in cols else None
        artist_candidates = [c for c in ["canonical_full_artist", "canonical_artist", "canonical_lead_artist"] if c in cols]
        if title_col and id_col:
            select_cols = ", ".join([id_col, title_col] + artist_candidates)
            rows = conn.execute(f"SELECT {select_cols} FROM canonical_song WHERE COALESCE({title_col}, '') <> ''").fetchall()
            for r in rows:
                cid = r[0]
                title = r[1]
                artists = list(r[2:]) if len(r) > 2 else []
                if _ye_norm(title) == song_n and any(_ye_norm(a) in {full_n, artist_n} for a in artists if a is not None):
                    try:
                        return int(cid)
                    except Exception:
                        return None
    return None


def import_year_end_rows(preview_df: pd.DataFrame, replace_existing: bool = True) -> dict[str, object]:
    if preview_df is None or preview_df.empty:
        return {"years": [], "entries": 0, "matched": 0, "unmatched": 0, "issues": ["No rows to import."]}
    conn = get_connection()
    ensure_year_end_schema(conn)
    issues: list[str] = []
    years = sorted(int(y) for y in preview_df["year"].dropna().unique().tolist())
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("BEGIN")
        for year in years:
            exists = conn.execute("SELECT COUNT(*) FROM year_end_entry WHERE year = ?", (year,)).fetchone()[0]
            if exists and not replace_existing:
                issues.append(f"{year}: existing Year-End rows found; skipped because Replace existing is off")
                continue
            if replace_existing:
                conn.execute("DELETE FROM year_end_entry WHERE year = ?", (year,))
                conn.execute("DELETE FROM year_end_chart WHERE year = ?", (year,))
            year_rows = preview_df.loc[preview_df["year"] == year].sort_values(["position", "source_file", "source_row"]).copy()
            source_files = ", ".join(sorted(set(year_rows.get("source_file", pd.Series(dtype=str)).dropna().astype(str).tolist())))
            notes = None
            if year_rows["position"].duplicated().any():
                notes = "Duplicate positions were present in the source preview."
                issues.append(f"{year}: duplicate positions present; import will keep the last row for each position")
                year_rows = year_rows.drop_duplicates(subset=["position"], keep="last")
            conn.execute(
                """
                INSERT INTO year_end_chart(year, source_name, source_file, row_count, imported_at, notes)
                VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP, ?)
                """,
                (year, f"Torrey's Corner Top 40 Year-End {year}", source_files, int(len(year_rows)), notes),
            )
            for r in year_rows.itertuples(index=False):
                artist = _ye_clean_text(getattr(r, "artist", ""))
                featured = _ye_clean_text(getattr(r, "featured", ""))
                song = _ye_clean_text(getattr(r, "song", ""))
                full_artist = _ye_clean_text(getattr(r, "full_artist", "")) or _ye_full_artist(artist, featured)
                slug = _ye_clean_text(getattr(r, "slug", ""))
                normalized_display = _ye_norm(f"{song} {full_artist} {artist} {featured} {slug}")
                canonical_song_id = _ye_match_canonical_song_id(conn, song, full_artist, artist)
                conn.execute(
                    """
                    INSERT INTO year_end_entry (
                        year, position, points,
                        raw_artist, raw_featured, raw_song_title, raw_slug,
                        artist_display, featured_display, full_artist_display, song_title_display,
                        normalized_artist, normalized_featured, normalized_full_artist,
                        normalized_song_title, normalized_display, canonical_song_id,
                        source_file, source_row
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        int(getattr(r, "year")), int(getattr(r, "position")), getattr(r, "points", None),
                        artist, featured, song, slug,
                        artist, featured, full_artist, song,
                        _ye_norm(artist), _ye_norm(featured), _ye_norm(full_artist),
                        _ye_norm(song), normalized_display, canonical_song_id,
                        _ye_clean_text(getattr(r, "source_file", "")), int(getattr(r, "source_row", 0) or 0),
                    ),
                )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    imported = pd.read_sql_query(
        "SELECT COUNT(*) AS entries, SUM(CASE WHEN canonical_song_id IS NOT NULL THEN 1 ELSE 0 END) AS matched FROM year_end_entry WHERE year IN (%s)" % ",".join("?" for _ in years),
        conn,
        params=years,
    ) if years else pd.DataFrame([{"entries": 0, "matched": 0}])
    entries = int(imported["entries"].iloc[0] or 0)
    matched = int(imported["matched"].iloc[0] or 0)
    return {"years": years, "entries": entries, "matched": matched, "unmatched": entries - matched, "issues": issues}


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_year_end_years() -> list[int]:
    conn = get_connection()
    if not _ye_table_exists(conn, "year_end_chart"):
        return []
    rows = conn.execute("SELECT year FROM year_end_chart ORDER BY year DESC").fetchall()
    return [int(r[0]) for r in rows]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_year_end_chart(year: int) -> pd.DataFrame:
    conn = get_connection()
    if not _ye_table_exists(conn, "year_end_entry"):
        return pd.DataFrame()
    return pd.read_sql_query(
        """
        WITH weekly_year_positions AS (
            SELECT
                e.canonical_song_id,
                e.position,
                cw.chart_date
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id IS NOT NULL
              AND CAST(strftime('%Y', cw.chart_date) AS INTEGER) = ?
        ),
        weekly_year_peak AS (
            SELECT
                canonical_song_id,
                MIN(position) AS year_peak
            FROM weekly_year_positions
            GROUP BY canonical_song_id
        ),
        weekly_year_peak_date AS (
            SELECT
                wyp.canonical_song_id,
                wyp.year_peak,
                MIN(wyp_pos.chart_date) AS date_hit_year_peak
            FROM weekly_year_peak wyp
            JOIN weekly_year_positions wyp_pos
              ON wyp_pos.canonical_song_id = wyp.canonical_song_id
             AND wyp_pos.position = wyp.year_peak
            GROUP BY wyp.canonical_song_id, wyp.year_peak
        )
        SELECT
            yee.position AS Position,
            COALESCE(NULLIF(cs.canonical_title, ''), yee.song_title_display) AS Song,
            COALESCE(NULLIF(cs.canonical_full_artist, ''), NULLIF(cs.canonical_artist, ''), yee.full_artist_display) AS Artist,
            yee.points AS "Year-End Points",
            wypd.year_peak AS "Year Peak",
            wypd.date_hit_year_peak AS "Date Hit Year Peak",
            yee.source_file AS source_file,
            yee.source_row AS source_row
        FROM year_end_entry yee
        LEFT JOIN canonical_song cs ON cs.canonical_song_id = yee.canonical_song_id
        LEFT JOIN weekly_year_peak_date wypd ON wypd.canonical_song_id = yee.canonical_song_id
        WHERE yee.year = ?
        ORDER BY yee.position
        """,
        conn,
        params=(int(year), int(year)),
    )


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_year_end_for_canonical_song(canonical_song_id: int) -> pd.DataFrame:
    """Year-End rows linked to one canonical song.

    These are deliberately kept separate from weekly chart history so Year-End
    appearances do not inflate weekly chart-week totals, peaks, #1 counts, or
    other weekly records.
    """
    conn = get_connection()
    if not _ye_table_exists(conn, "year_end_entry"):
        return pd.DataFrame()
    return pd.read_sql_query(
        """
        SELECT
            yee.year AS Year,
            yee.position AS Position,
            yee.points AS Points,
            COALESCE(NULLIF(cs.canonical_title, ''), yee.song_title_display) AS Song,
            COALESCE(NULLIF(cs.canonical_full_artist, ''), NULLIF(cs.canonical_artist, ''), yee.full_artist_display) AS Artist,
            yee.song_title_display AS "Imported Song",
            yee.full_artist_display AS "Imported Artist",
            yee.source_file AS "Source file",
            yee.source_row AS "Source row"
        FROM year_end_entry yee
        LEFT JOIN canonical_song cs ON cs.canonical_song_id = yee.canonical_song_id
        WHERE yee.canonical_song_id = ?
        ORDER BY yee.year DESC, yee.position ASC
        """,
        conn,
        params=(int(canonical_song_id),),
    )


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_year_end_for_artist(artist_key: str, role_mode: str = "Full credit") -> pd.DataFrame:
    """Year-End rows linked to canonical songs for one artist credit.

    Uses linked canonical_song fields, then splits lead/featured credits the same
    way the weekly Artist History tab does. Unlinked Year-End rows are omitted
    because there is no reliable canonical artist identity yet.
    """
    conn = get_connection()
    if not _ye_table_exists(conn, "year_end_entry") or not _ye_table_exists(conn, "canonical_song"):
        return pd.DataFrame()

    base = pd.read_sql_query(
        """
        SELECT
            yee.year_end_entry_id,
            yee.year AS Year,
            yee.position AS Position,
            yee.points AS Points,
            COALESCE(NULLIF(cs.canonical_title, ''), yee.song_title_display) AS Song,
            COALESCE(NULLIF(cs.canonical_full_artist, ''), NULLIF(cs.canonical_artist, ''), yee.full_artist_display) AS full_artist,
            COALESCE(NULLIF(cs.canonical_lead_artist, ''), NULLIF(cs.canonical_artist, ''), yee.artist_display, yee.full_artist_display) AS lead_artist,
            COALESCE(cs.canonical_featured_artist, '') AS featured_artist,
            yee.song_title_display AS imported_song,
            yee.full_artist_display AS imported_artist,
            yee.source_file AS source_file,
            yee.source_row AS source_row
        FROM year_end_entry yee
        JOIN canonical_song cs ON cs.canonical_song_id = yee.canonical_song_id
        WHERE yee.canonical_song_id IS NOT NULL
        ORDER BY yee.year DESC, yee.position ASC
        """,
        conn,
    )
    if base.empty:
        return pd.DataFrame()

    target_key = resolve_artist_key_alias(artist_key)
    target_key = normalize_search_text(target_key)
    if not target_key:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    for row in base.to_dict("records"):
        lead_people = _split_credit_people(normalize_search_text(row.get("lead_artist")), row.get("lead_artist"))
        featured_people = _split_credit_people(normalize_search_text(row.get("featured_artist")), row.get("featured_artist"))
        for credit_role, people in [("Lead", lead_people), ("Featured", featured_people)]:
            for key, display_artist in people:
                if key != target_key:
                    continue
                rows.append({
                    "year_end_entry_id": row.get("year_end_entry_id"),
                    "Year": row.get("Year"),
                    "Position": row.get("Position"),
                    "Song": row.get("Song"),
                    "Artist": preferred_artist_display(key, display_artist),
                    "Credit": credit_role,
                    "Full Artist": row.get("full_artist"),
                    "Points": row.get("Points"),
                    "Imported Song": row.get("imported_song"),
                    "Imported Artist": row.get("imported_artist"),
                    "Source file": row.get("source_file"),
                    "Source row": row.get("source_row"),
                })

    if not rows:
        return pd.DataFrame()

    credits = pd.DataFrame(rows)
    selected_mode = role_mode if role_mode in {"Full credit", "Lead artist", "Featured artist"} else "Full credit"
    if selected_mode == "Lead artist":
        credits = credits.loc[credits["Credit"] == "Lead"].copy()
    elif selected_mode == "Featured artist":
        credits = credits.loc[credits["Credit"] == "Featured"].copy()
    if credits.empty:
        return credits

    # Collapse any accidental lead+featured duplicate for the same song/year row.
    def _credit_summary(values: pd.Series) -> str:
        roles = [str(v) for v in values.dropna().unique().tolist() if str(v).strip()]
        roles = sorted(set(roles), key=lambda role: {"Lead": 0, "Featured": 1}.get(role, 99))
        return " + ".join(roles)

    out = (
        credits.groupby("year_end_entry_id", dropna=False)
        .agg(
            Year=("Year", "first"),
            Position=("Position", "first"),
            Song=("Song", "first"),
            Artist=("Artist", "first"),
            Credit=("Credit", _credit_summary),
            **{
                "Full Artist": ("Full Artist", "first"),
                "Points": ("Points", "first"),
                "Imported Song": ("Imported Song", "first"),
                "Imported Artist": ("Imported Artist", "first"),
                "Source file": ("Source file", "first"),
                "Source row": ("Source row", "first"),
            },
        )
        .reset_index(drop=True)
        .sort_values(["Year", "Position", "Song"], ascending=[False, True, True])
        .reset_index(drop=True)
    )
    return out


def _render_year_end_history_table(df: pd.DataFrame, *, key_prefix: str, empty_message: str) -> None:
    """Display linked Year-End appearances without mixing them into weekly stats."""
    st.markdown("**Year-End chart appearances**")
    if df.empty:
        st.caption(empty_message)
        return

    pos = pd.to_numeric(df.get("Position"), errors="coerce")
    years = pd.to_numeric(df.get("Year"), errors="coerce")
    best = int(pos.min()) if pos.notna().any() else None
    first_year = int(years.min()) if years.notna().any() else None
    last_year = int(years.max()) if years.notna().any() else None
    year_span = f"{first_year}–{last_year}" if first_year is not None and last_year is not None and first_year != last_year else (str(first_year) if first_year is not None else "—")
    render_kpis([
        ("Year-End appearances", int(len(df))),
        ("Best Year-End rank", f"#{best}" if best is not None else "—"),
        ("Year span", year_span),
    ])

    controls = st.columns([1, 1, 2])
    show_imported = controls[0].checkbox("Show imported spellings", value=False, key=f"{key_prefix}_show_imported")
    show_source = controls[1].checkbox("Show source columns", value=False, key=f"{key_prefix}_show_source")

    base_cols = ["Year", "Position", "Song", "Artist", "Credit", "Full Artist", "Points"]
    imported_cols = ["Imported Song", "Imported Artist"]
    source_cols = ["Source file", "Source row"]
    cols = [c for c in base_cols if c in df.columns]
    if show_imported:
        cols += [c for c in imported_cols if c in df.columns and c not in cols]
    if show_source:
        cols += [c for c in source_cols if c in df.columns and c not in cols]
    _ye_display_df(df[cols])


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_year_end_unmatched(year: int | None = None) -> pd.DataFrame:
    conn = get_connection()
    if not _ye_table_exists(conn, "year_end_entry"):
        return pd.DataFrame()
    params: list[object] = []
    where = "WHERE yee.canonical_song_id IS NULL"
    if year is not None:
        where += " AND yee.year = ?"
        params.append(int(year))
    return pd.read_sql_query(
        f"""
        SELECT
            yee.year_end_entry_id AS year_end_entry_id,
            yee.year AS Year,
            yee.position AS Position,
            yee.song_title_display AS Song,
            yee.full_artist_display AS Artist,
            yee.source_file AS source_file,
            yee.source_row AS source_row
        FROM year_end_entry yee
        {where}
        ORDER BY yee.year DESC, yee.position
        """,
        conn,
        params=params,
    )


def _ye_display_df(df: pd.DataFrame, **kwargs) -> None:
    try:
        _display_df(df, **kwargs)
    except TypeError:
        _display_df(df)
    except NameError:
        st.dataframe(df, use_container_width=True, hide_index=True)


def resolve_year_end_entry_link(year_end_entry_id: int, canonical_song_id: int, add_alias: bool = True) -> tuple[bool, str]:
    """Link one imported Year-End row to an existing canonical song."""
    if not Path(DB_PATH).exists():
        return False, f"Database not found: {DB_PATH}"
    conn = sqlite3.connect(str(DB_PATH))
    conn.row_factory = sqlite3.Row
    try:
        cur = conn.cursor()
        ensure_year_end_schema(cur.connection)
        row = cur.execute(
            """
            SELECT year_end_entry_id, year, position, song_title_display, full_artist_display
            FROM year_end_entry
            WHERE year_end_entry_id = ?
            """,
            (int(year_end_entry_id),),
        ).fetchone()
        if row is None:
            return False, "That Year-End row was not found. Refresh and try again."

        target = cur.execute(
            """
            SELECT canonical_song_id, canonical_title,
                   COALESCE(canonical_full_artist, canonical_artist) AS canonical_artist
            FROM canonical_song
            WHERE canonical_song_id = ?
            """,
            (int(canonical_song_id),),
        ).fetchone()
        if target is None:
            return False, "The selected canonical song was not found."

        cur.execute("BEGIN")
        cur.execute(
            "UPDATE year_end_entry SET canonical_song_id = ? WHERE year_end_entry_id = ?",
            (int(canonical_song_id), int(year_end_entry_id)),
        )
        if add_alias:
            try:
                _insert_song_alias_row(
                    cur,
                    int(canonical_song_id),
                    _ye_clean_text(row["song_title_display"]),
                    _ye_clean_text(row["full_artist_display"]),
                )
            except Exception:
                # The link is the important part; alias insertion is best-effort.
                pass
        conn.commit()
        try:
            _reset_app_caches()
        except Exception:
            try:
                st.cache_data.clear()
            except Exception:
                pass
        return (
            True,
            f"Linked {int(row['year'])} #{int(row['position'])} — {row['song_title_display']} to "
            f"{target['canonical_title']} — {target['canonical_artist']}.",
        )
    except Exception as exc:
        conn.rollback()
        return False, f"Year-End link update failed: {exc}"
    finally:
        conn.close()


def _ye_candidate_label(row: object) -> str:
    """Human-readable label for canonical-song search results."""
    try:
        title = getattr(row, "canonical_title")
        artist = getattr(row, "canonical_artist")
        cid = int(getattr(row, "canonical_song_id"))
        weeks = getattr(row, "chart_weeks", "")
        peak = getattr(row, "peak", "")
        first_date = getattr(row, "first_date", "")
        last_date = getattr(row, "last_date", "")
    except Exception:
        return str(row)
    bits = [f"{title} — {artist}", f"ID {cid}"]
    if weeks not in (None, ""):
        try:
            bits.append(f"{int(weeks)} week(s)")
        except Exception:
            bits.append(f"{weeks} week(s)")
    if peak not in (None, "") and not pd.isna(peak):
        try:
            bits.append(f"peak #{int(peak)}")
        except Exception:
            bits.append(f"peak {peak}")
    if first_date and last_date:
        bits.append(f"{first_date} to {last_date}")
    return " | ".join(bits)



def render_year_end_charts_tab() -> None:
    st.subheader("Year-End charts")
    st.caption("Browse imported Year-End charts. Canonical titles/artists are shown automatically when a row has been linked; import and mismatch tools remain under Admin → Year-End Imports.")

    years = load_year_end_years()
    if not years:
        st.info("No Year-End charts have been imported yet. Use Admin → Year-End Imports to import yearly charts first.")
        return

    controls = st.columns([1, 1, 2])
    year = controls[0].selectbox("Year", years, index=0, key="year_end_charts_section_year")
    show_source = controls[1].checkbox(
        "Show import/source columns",
        value=False,
        key="year_end_charts_show_source_cols",
    )

    df = load_year_end_chart(int(year))
    st.markdown(f"### {int(year)} Year-End chart")
    st.caption("Year-End Points determine the annual ranking score. Year Peak shows the song's best weekly chart position during that calendar year.")
    if df.empty:
        st.info("No rows found for that year.")
        return

    peak_mask = pd.to_numeric(df.get("Year Peak"), errors="coerce").notna() if "Year Peak" in df.columns else pd.Series(False, index=df.index)
    render_kpis([
        ("Rows", len(df)),
        ("Year peaks found", int(peak_mask.sum())),
        ("Missing year peaks", int((~peak_mask).sum())),
    ])

    display = df.copy()
    if "Year Peak" in display.columns:
        display["Year Peak"] = pd.to_numeric(display["Year Peak"], errors="coerce").map(
            lambda v: "—" if pd.isna(v) else f"#{int(v)}"
        )
    if "Date Hit Year Peak" in display.columns:
        display["Date Hit Year Peak"] = pd.to_datetime(display["Date Hit Year Peak"], errors="coerce").dt.strftime("%Y-%m-%d")
        display["Date Hit Year Peak"] = display["Date Hit Year Peak"].fillna("—")

    display = display.rename(columns={
        "source_file": "Source file",
        "source_row": "Source row",
    })

    base_cols = ["Position", "Song", "Artist", "Year-End Points", "Year Peak", "Date Hit Year Peak"]
    source_cols = ["Source file", "Source row"]
    cols = [c for c in base_cols + (source_cols if show_source else []) if c in display.columns]
    _ye_display_df(display[cols])

    if not show_source and any(c in display.columns for c in source_cols):
        with st.expander("Show source/import details", expanded=False):
            detail_cols = [c for c in ["Position", "Song", "Artist", "Year Peak", "Date Hit Year Peak", "Source file", "Source row"] if c in display.columns]
            _ye_display_df(display[detail_cols])


def render_year_end_import_tab() -> None:
    st.markdown("### Year-End chart imports")
    st.caption("Imports yearly ranked charts into separate Year-End tables, leaving weekly chart rows untouched.")
    conn = get_connection()
    ensure_year_end_schema(conn)

    import_tab, unmatched_tab = st.tabs(["Import", "Unmatched review"])

    with import_tab:
        st.markdown("#### Upload Year-End chart file(s)")
        st.caption("Accepted formats: CSV, XLSX/XLS, or ZIP containing CSV/XLSX files. Required columns: Position/Rank, Song/Title, and Artist or Full Artist. Optional columns: Featured, Points, Slug, Year.")
        files = st.file_uploader(
            "Year-End chart files",
            type=["csv", "xlsx", "xls", "zip"],
            accept_multiple_files=True,
            key="year_end_import_files",
        )
        c1, c2 = st.columns([1, 1])
        default_year = int(c1.number_input("Default year if the file does not say", min_value=2003, max_value=2100, value=2025, step=1, key="year_end_default_year"))
        replace_existing = c2.checkbox("Replace existing rows for imported year(s)", value=True, key="year_end_replace_existing")

        if files:
            preview, issues = parse_year_end_uploads(files, default_year=default_year)
            if issues:
                with st.expander("Import warnings / parse notes", expanded=True):
                    for issue in issues[:50]:
                        st.warning(issue)
                    if len(issues) > 50:
                        st.info(f"{len(issues) - 50} additional warning(s) not shown.")
            if preview.empty:
                st.error("No importable Year-End rows were found.")
            else:
                years = ", ".join(str(int(y)) for y in sorted(preview["year"].unique()))
                st.success(f"Preview ready: {len(preview):,} row(s) across {years}.")
                preview_display = preview[["year", "position", "song", "full_artist", "points", "source_file", "source_row"]].copy()
                preview_display = preview_display.rename(columns={
                    "year": "Year",
                    "position": "Position",
                    "song": "Song",
                    "full_artist": "Artist",
                    "points": "Points",
                    "source_file": "Source file",
                    "source_row": "Source row",
                })
                _ye_display_df(preview_display.head(250))
                if len(preview_display) > 250:
                    st.caption(f"Showing first 250 of {len(preview_display):,} preview rows.")

                if st.button("Import Year-End chart rows", type="primary", key="year_end_import_btn"):
                    result = import_year_end_rows(preview, replace_existing=replace_existing)
                    try:
                        st.cache_data.clear()
                    except Exception:
                        pass
                    st.success(
                        f"Imported {result['entries']:,} Year-End row(s) across {len(result['years'])} year(s). "
                        f"Canonical matches: {result['matched']:,}; unmatched: {result['unmatched']:,}."
                    )
                    for issue in result.get("issues", []):
                        st.warning(issue)
                    st.rerun()
        else:
            st.info("Upload a Year-End CSV/XLSX/ZIP to preview it before importing.")

    with unmatched_tab:
        years = load_year_end_years()
        year_options = ["All years"] + [str(y) for y in years]
        choice = st.selectbox("Unmatched scope", year_options, key="year_end_unmatched_scope") if year_options else "All years"
        year_val = None if choice == "All years" else int(choice)
        unmatched = load_year_end_unmatched(year_val)
        if unmatched.empty:
            st.success("No unmatched Year-End entries in that scope.")
        else:
            st.caption("These imported rows did not auto-match to canonical_song/song_alias. Use the resolver below to link one row at a time to an existing canonical song.")
            display_cols = [c for c in unmatched.columns if c != "year_end_entry_id"]
            _ye_display_df(unmatched[display_cols])

            st.divider()
            st.markdown("#### Resolve selected Year-End row")
            st.caption("Pick the imported row, search the canonical-song table, then save the link. The weekly chart rows are not changed.")

            row_options: dict[str, int] = {}
            for r in unmatched.itertuples(index=False):
                entry_id = int(getattr(r, "year_end_entry_id"))
                label = f"{int(getattr(r, 'Year'))} #{int(getattr(r, 'Position'))} — {getattr(r, 'Song')} — {getattr(r, 'Artist')}"
                row_options[label] = entry_id

            selected_label = st.selectbox("Unmatched row", list(row_options.keys()), key="year_end_resolve_row")
            selected_entry_id = row_options[selected_label]
            selected_row = unmatched.loc[unmatched["year_end_entry_id"] == selected_entry_id].iloc[0]

            default_search = _ye_clean_text(selected_row.get("Song", ""))
            search_key = f"year_end_resolve_search_{selected_entry_id}"
            search_term = st.text_input("Search canonical songs", value=default_search, key=search_key)

            candidates = canonical_song_matches(search_term.strip(), limit=100) if search_term.strip() else pd.DataFrame()
            if candidates.empty:
                st.info("No canonical-song candidates found yet. Try a shorter title search, or fix/merge the song under Admin → Songs first.")
            else:
                preview_cols = [
                    "canonical_song_id", "canonical_title", "canonical_artist",
                    "chart_weeks", "peak", "first_date", "last_date",
                ]
                st.caption("Candidate matches")
                _ye_display_df(candidates[[c for c in preview_cols if c in candidates.columns]].head(25))

                candidate_options = {
                    _ye_candidate_label(r): int(r.canonical_song_id)
                    for r in candidates.itertuples(index=False)
                }
                candidate_label = st.selectbox(
                    "Canonical song to link",
                    list(candidate_options.keys()),
                    key=f"year_end_resolve_candidate_{selected_entry_id}",
                )
                add_alias = st.checkbox(
                    "Also add this Year-End spelling as a song alias for future imports",
                    value=True,
                    key=f"year_end_resolve_alias_{selected_entry_id}",
                )
                if st.button("Link Year-End row to selected canonical song", type="primary", key=f"year_end_resolve_btn_{selected_entry_id}"):
                    ok, msg = resolve_year_end_entry_link(selected_entry_id, candidate_options[candidate_label], add_alias=add_alias)
                    if ok:
                        st.success(msg)
                        st.rerun()
                    else:
                        st.error(msg)

# --- End Year-End chart imports ---------------------------------------------

def render_admin_tab() -> None:
    st.subheader("Admin")
    admin_section = st.selectbox(
        "Admin section",
        ["Songs", "Artists", "Year-End Imports", "Data Quality", "Data Health / Import QA", "Maintenance"],
        key="admin_section_selector",
    )

    if admin_section == "Year-End Imports":
        render_year_end_import_tab()
        return

    if admin_section == "Songs":
        st.markdown("### Canonical songs")
        songs = admin_song_options()
        if songs.empty:
            st.info("No canonical_song rows are available in the database.")
        else:
            song_options = {
                f"{row.canonical_title} — {row.canonical_artist} | {int(row.chart_weeks or 0)} weeks | {row.first_chart_date} to {row.last_chart_date}": int(row.canonical_song_id)
                for row in songs.itertuples(index=False)
            }

            st.markdown("#### Rename canonical song")
            selected_label = st.selectbox("Choose a canonical song to manage", list(song_options.keys()), key="admin_song_pick")
            selected_song_id = song_options[selected_label]
            selected_row = songs.loc[songs["canonical_song_id"] == selected_song_id].iloc[0]
            st.caption(f"Current canonical title: {selected_row['canonical_title']}")
            new_title = st.text_input("New canonical song title", value="", key="admin_song_new_title")
            if st.button("Rename canonical song", key="admin_song_rename_btn"):
                ok, msg = admin_rename_canonical_song(selected_song_id, new_title)
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)
            st.markdown("**Alias variants for this canonical song**")
            _display_df(admin_song_aliases(selected_song_id))

            st.markdown("#### Edit song title for this canonical song")
            st.caption("Use this when the title itself is wrong or inconsistent. This updates every chart entry attached to the selected canonical song, plus canonical title keys and search tokens, so Canonical Song History, Artist History, Analytics, search, and Admin labels all see the same title.")
            title_summary = admin_song_title_summary(selected_song_id)
            if not title_summary.empty:
                with st.expander("Current title variants attached to this song", expanded=False):
                    _display_df(title_summary)
            title_edit_value = st.text_input(
                "Correct song title display",
                value=str(selected_row["canonical_title"] or ""),
                key="admin_song_title_everywhere",
            )
            update_alias_titles = st.checkbox(
                "Also rewrite alias song-title strings for this canonical song",
                value=False,
                key="admin_song_title_update_aliases",
                help="Leave this off if the alias variants are legitimate historical/source-title variants. Turn it on when the aliases themselves are wrong and should all match the corrected title.",
            )
            if st.button("Update song title everywhere", key="admin_song_title_update_btn"):
                ok, msg = admin_update_song_title_everywhere(
                    selected_song_id,
                    title_edit_value,
                    update_alias_titles,
                )
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)


            st.markdown("#### Edit artist credits for this canonical song")
            st.caption("Use this when a song's artist credit is wrong or inconsistent. This updates every chart entry attached to the selected canonical song, plus the canonical-song artist fields, so Artist History, Analytics, search, and Admin labels all see the same credit.")
            credit_defaults = admin_song_artist_credit_defaults(selected_song_id)
            credit_summary = admin_song_artist_credit_summary(selected_song_id)
            if not credit_summary.empty:
                with st.expander("Current artist-credit variants attached to this song", expanded=False):
                    _display_df(credit_summary)
            credit_cols = st.columns([1.2, 1.2, 1.2])
            edit_lead_artist = credit_cols[0].text_input(
                "Lead artist display",
                value=credit_defaults.get("canonical_lead_artist") or credit_defaults.get("entry_lead_artist") or "",
                key="admin_song_credit_lead",
            )
            edit_featured_artist = credit_cols[1].text_input(
                "Featured artist display",
                value=credit_defaults.get("canonical_featured_artist") or credit_defaults.get("entry_featured_artist") or "",
                key="admin_song_credit_featured",
            )
            edit_full_artist = credit_cols[2].text_input(
                "Full artist display",
                value=credit_defaults.get("canonical_full_artist") or credit_defaults.get("entry_full_artist") or "",
                key="admin_song_credit_full",
                help="Leave this matching the exact full credit you want shown. If blank, the app combines Lead + Featured with a semicolon.",
            )
            update_alias_artists = st.checkbox(
                "Also update alias artist strings for this canonical song",
                value=True,
                key="admin_song_credit_update_aliases",
            )
            if st.button("Update artist credits for this song", key="admin_song_credit_update_btn"):
                ok, msg = admin_update_song_artist_credits(
                    selected_song_id,
                    edit_lead_artist,
                    edit_featured_artist,
                    edit_full_artist,
                    update_alias_artists,
                )
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)

            st.markdown("#### Merge duplicate canonical songs")
            merge_cols = st.columns([1.2, 1.2])
            merge_source_label = merge_cols[0].selectbox(
                "Duplicate/source canonical song",
                list(song_options.keys()),
                key="admin_song_merge_source",
            )
            merge_source_id = song_options[merge_source_label]
            target_labels = [label for label, cid in song_options.items() if cid != merge_source_id]
            if not target_labels:
                st.caption("No second canonical song is available to merge into.")
            else:
                merge_target_label = merge_cols[1].selectbox(
                    "Keep/target canonical song",
                    target_labels,
                    key="admin_song_merge_target",
                )
                merge_target_id = song_options[merge_target_label]
                st.caption("This rewrites entry rows in the DB to the kept canonical song, migrates aliases where possible, and deletes the duplicate canonical_song row.")
                if st.button("Merge canonical songs", key="admin_song_merge_btn"):
                    ok, msg = admin_merge_canonical_songs(merge_source_id, merge_target_id)
                    if ok:
                        st.success(msg)
                        st.rerun()
                    else:
                        st.error(msg)

            st.markdown("#### Split selected chart entries into a new canonical song")
            st.caption("Use this when a canonical song accidentally contains entries from two different songs. The selected chart rows are moved to a newly created canonical_song row; the original canonical song is kept for the unselected rows.")
            split_entries = admin_entries_for_canonical_song(selected_song_id)
            if split_entries.empty:
                st.caption("No chart entries are attached to this canonical song.")
            else:
                _display_df(split_entries, ["entry_id", "chart_date", "position", "song", "artist", "lead_artist", "featured_artist", "derived_marker"])
                split_label_map = {
                    f"{row.chart_date} | #{int(row.position)} | {row.song} — {row.artist} | entry {int(row.entry_id)}": int(row.entry_id)
                    for row in split_entries.itertuples(index=False)
                }
                split_labels = st.multiselect(
                    "Entries to split out",
                    list(split_label_map.keys()),
                    key="admin_song_split_entries",
                )
                default_split_title = str(selected_row["canonical_title"] or "")
                default_split_artist = str(selected_row["canonical_artist"] or "")
                split_cols = st.columns([1.2, 1.2])
                split_title = split_cols[0].text_input(
                    "New canonical title for selected entries",
                    value=default_split_title,
                    key="admin_song_split_title",
                )
                split_artist = split_cols[1].text_input(
                    "New canonical artist for selected entries",
                    value=default_split_artist,
                    key="admin_song_split_artist",
                )
                if st.button("Split selected entries", key="admin_song_split_btn"):
                    selected_entry_ids = [split_label_map[label] for label in split_labels]
                    ok, msg = admin_split_canonical_song(selected_song_id, selected_entry_ids, split_title, split_artist)
                    if ok:
                        st.success(msg)
                        st.rerun()
                    else:
                        st.error(msg)

            st.markdown("#### Repair derived debut/re-entry markers")
            st.caption("Use this after manual song cleanup if DEBUT, TOP DEBUT, or RE-ENTRY labels look stale. Merge and split actions also run this automatically.")
            if st.button("Recalculate debut/re-entry markers now", key="admin_song_recalc_markers_btn"):
                ok, msg = admin_recalculate_derived_markers()
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)

    elif admin_section == "Artists":
        st.markdown("### Artist alias audit")
        st.caption("Use this section to pick the correct display name for an artist key or merge one artist key into another. These saved DB overrides are used throughout artist analytics.")
        artist_audit = admin_artist_alias_audit()
        if artist_audit.empty:
            st.info("No artist-key rows are available to audit.")
        else:
            display_map = {
                f"{row.display_artist} | {int(row.raw_artist_variants)} raw variants | {int(row.lead_weeks)} lead weeks | {int(row.featured_weeks)} featured weeks": row.artist_key
                for row in artist_audit.head(3000).itertuples(index=False)
            }
            selected_artist_label = st.selectbox(
                "Choose an artist key",
                list(display_map.keys()),
                key="admin_artist_audit_pick",
            )
            selected_artist_key = display_map[selected_artist_label]
            selected_row = artist_audit.loc[artist_audit["artist_key"] == selected_artist_key].iloc[0]
            variants_df = admin_artist_variants_for_key(selected_artist_key)
            st.markdown("**Raw artist variants mapped to this artist key**")
            _display_df(variants_df)

            merge_cols = st.columns([1.2, 1.2])
            target_options = {row.artist_key: row.display_artist for row in artist_audit.itertuples(index=False)}
            default_target_index = list(target_options.keys()).index(selected_artist_key)
            target_artist_key = merge_cols[0].selectbox(
                "Merge selected key into",
                list(target_options.keys()),
                index=default_target_index,
                format_func=lambda k: f"{target_options[k]} [{k}]",
                key="admin_artist_merge_target",
            )
            preferred_choices = []
            if not variants_df.empty and "artist_variant" in variants_df.columns:
                preferred_choices = sorted({str(v) for v in variants_df["artist_variant"].dropna().tolist()})
            default_preferred = selected_row["display_artist"] if "display_artist" in selected_row else ""
            if preferred_choices:
                if default_preferred not in preferred_choices:
                    preferred_choices = [default_preferred] + preferred_choices
                preferred_display = merge_cols[1].selectbox(
                    "Correct display name",
                    preferred_choices,
                    index=preferred_choices.index(default_preferred) if default_preferred in preferred_choices else 0,
                    key="admin_artist_preferred_display",
                )
            else:
                preferred_display = merge_cols[1].text_input(
                    "Correct display name",
                    value=default_preferred,
                    key="admin_artist_preferred_display_text",
                )

            action_cols = st.columns([1, 1])
            if action_cols[0].button("Save artist merge", key="admin_artist_merge_btn"):
                ok, msg = admin_save_artist_key_merge(selected_artist_key, target_artist_key, preferred_display)
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)
            if action_cols[1].button("Delete saved override for selected key", key="admin_artist_delete_override_btn"):
                ok, msg = admin_delete_artist_key_override(selected_artist_key)
                if ok:
                    st.success(msg)
                    st.rerun()
                else:
                    st.error(msg)

            st.markdown("**Saved artist-key merges / display overrides**")
            overrides_df = admin_artist_key_override_rows()
            _display_df(overrides_df)

            if not overrides_df.empty:
                delete_label_map = {
                    f"{row.source_artist_key} → {row.target_artist_key} | {row.preferred_display}": row.source_artist_key
                    for row in overrides_df.itertuples(index=False)
                }
                delete_label = st.selectbox(
                    "Delete a specific saved override",
                    list(delete_label_map.keys()),
                    key="admin_artist_saved_override_pick",
                )
                if st.button("Delete selected saved override", key="admin_artist_delete_saved_override_btn"):
                    ok, msg = admin_delete_artist_key_override(delete_label_map[delete_label])
                    if ok:
                        st.success(msg)
                        st.rerun()
                    else:
                        st.error(msg)

            with st.expander("Artist-key audit summary", expanded=False):
                _display_df(artist_audit.head(400), ["display_artist", "artist_key", "raw_artist_variants", "lead_weeks", "featured_weeks"])

    elif admin_section == "Data Quality":
        st.markdown("### Data quality checks")
        checks = admin_data_quality_checks()
        sections = [
            ("Duplicate chart dates", "duplicate_chart_dates"),
            ("Charts with non-40 entry counts", "entry_count_issues"),
            ("Duplicate positions within a chart", "duplicate_positions"),
            ("Duplicate canonical-song rows within a chart", "duplicate_canonical_song_rows"),
            ("Rows missing canonical song mapping", "missing_song_mappings"),
        ]
        for title, key in sections:
            df = checks.get(key, pd.DataFrame())
            with st.expander(f"{title} ({len(df)})", expanded=False):
                if df.empty:
                    st.caption("No issues found.")
                else:
                    _display_df(df)

        st.markdown("### Known anomalies")
        st.caption("These are documented source-chart issues that should not be treated like ordinary import or database errors.")
        known_anomalies = admin_known_anomalies()
        with st.expander(f"Known anomalies ({len(known_anomalies)})", expanded=True):
            if known_anomalies.empty:
                st.caption("No known anomalies have been documented yet.")
            else:
                _display_df(known_anomalies, ["chart_date", "issue_type", "severity", "summary", "status", "notes"])

    elif admin_section == "Data Health / Import QA":
        render_data_health_tab()

    else:
        st.markdown("### Maintenance")
        stats = admin_db_stats()
        a1, a2, a3 = st.columns(3)
        a1.metric("Chart weeks", stats["chart_weeks"])
        a2.metric("Entries", stats["entries"])
        a3.metric("Canonical songs", stats["canonical_songs"])
        b1, b2, b3 = st.columns(3)
        b1.metric("Song aliases", stats["song_aliases"])
        b2.metric("Artist keys", stats["artist_keys"])
        b3.metric("Artist variants", stats["artist_variants"])
        st.caption(f"Coverage: {stats['first_chart_date'] or '—'} through {stats['last_chart_date'] or '—'}")
        if st.button("Clear cached data and reconnect", key="admin_clear_cache_btn"):
            _reset_app_caches()
            st.success("Cached data cleared.")
            st.rerun()

def render_analytics_tab() -> None:
    st.subheader("Analytics")
    min_date, max_date = load_analytics_date_bounds()
    if min_date is None or max_date is None:
        st.info("No analytics data is available in the database yet.")
        return

    controls = st.columns([1.4, 1.4, 1.0, 1.0])
    start_date = controls[0].date_input("Start date", value=min_date, min_value=min_date, max_value=max_date, key="analytics_start")
    end_date = controls[1].date_input("End date", value=max_date, min_value=min_date, max_value=max_date, key="analytics_end")
    include_reentries = controls[2].checkbox("Include re-entries", value=True, key="analytics_include_reentries")
    min_weeks = int(controls[3].number_input("Min weeks on chart", min_value=1, max_value=500, value=1, step=1, key="analytics_min_weeks"))

    section_cols = st.columns([1.8, 1.0, 1.0, 1.1])
    section = section_cols[0].selectbox("Analytics section", ANALYTICS_SECTIONS, key="analytics_section")
    is_num1_patterns = section == "No. 1 Leadership Patterns"
    if is_num1_patterns:
        top_n = 25  # Not used; leadership event tables always show every matching change.
        section_cols[1].caption("All matching records")
    else:
        top_n = int(section_cols[1].slider("Top N rows", 5, 100, 25, 5, key="analytics_top_n"))
    chart_key = "analytics_show_charts_" + re.sub(r"[^a-z0-9]+", "_", section.lower()).strip("_")
    show_charts = section_cols[2].checkbox(
        "Load heatmaps" if is_num1_patterns else "Load charts",
        value=is_num1_patterns,
        key=chart_key,
    )
    load_section_key = "analytics_load_section_" + re.sub(r"[^a-z0-9]+", "_", section.lower()).strip("_")
    load_section = section_cols[3].checkbox(
        "Load section",
        value=is_num1_patterns,
        key=load_section_key,
    )

    if start_date > end_date:
        st.error("Start date must be on or before end date.")
        return

    if not load_section:
        st.caption("Analytics section data is paused. Turn on 'Load section' when you want to render the selected Analytics view.")
        return

    if section == "No. 1 Leadership Patterns":
        _render_num1_leadership_patterns(start_date, end_date, show_heatmaps=show_charts)
        return

    artist_view = "Artist analytics"
    if section == "Artists":
        artist_view = st.radio(
            "Artists view",
            ["Artist analytics", "One-Hit Wonders"],
            horizontal=True,
            key="analytics_artists_view",
        )

    pkg = _analytics_pkg_for_section(
        section,
        start_date,
        end_date,
        include_reentries,
        min_weeks,
        artist_view,
    )

    def _render_selected_section() -> None:
        if section == "Overview":
            _render_overview(pkg, top_n)
        elif section == "Movement":
            _render_movement(pkg, top_n)
        elif section == "Longevity":
            _render_longevity(pkg, top_n)
        elif section == "Artists":
            _render_artists(pkg, top_n, artist_view)
        elif section == "Years & Eras":
            _render_years_eras(pkg, top_n)
        elif section == "Records & Outliers":
            _render_records_outliers(pkg, top_n, start_date, end_date)

    if show_charts:
        _render_selected_section()
    else:
        st.caption("Charts are hidden for this Analytics section. Turn on 'Load charts' to render the visualizations.")
        original_line_chart = st.line_chart
        original_bar_chart = st.bar_chart
        original_scatter_chart = st.scatter_chart
        original_altair_chart = st.altair_chart

        def _skip_chart(*args, **kwargs):
            return None

        try:
            st.line_chart = _skip_chart
            st.bar_chart = _skip_chart
            st.scatter_chart = _skip_chart
            st.altair_chart = _skip_chart
            _render_selected_section()
        finally:
            st.line_chart = original_line_chart
            st.bar_chart = original_bar_chart
            st.scatter_chart = original_scatter_chart
            st.altair_chart = original_altair_chart



def _weekly_top_artist_scores_from_chart(df_chart: pd.DataFrame, credit_mode: str) -> pd.DataFrame:
    """Build a normalized weekly artist leaderboard from chart rows already in memory."""
    if df_chart.empty:
        return pd.DataFrame()

    credits = build_artist_credit_rows(df_chart)
    if credits.empty:
        return pd.DataFrame()

    credits = credits.copy()
    credits["position"] = pd.to_numeric(credits["position"], errors="coerce")
    credits = credits.loc[credits["position"].between(1, 40, inclusive="both")].copy()
    if credits.empty:
        return pd.DataFrame()

    if credit_mode == "Lead artists only":
        credits = credits.loc[credits["artist_role_mode"] == "Lead"].copy()
        credits["credit_multiplier"] = 1.0
    else:
        credits["credit_multiplier"] = credits["artist_role_mode"].map({"Lead": 1.0, "Featured": 0.5}).fillna(0.0)
        credits = credits.loc[credits["credit_multiplier"] > 0].copy()

    if credits.empty:
        return pd.DataFrame()

    credits["base_points"] = (42 - credits["position"]).map(lambda v: math.log(float(v)) if pd.notna(v) and float(v) > 0 else 0.0)
    credits["weighted_points"] = credits["base_points"] * credits["credit_multiplier"]
    credits["lead_song_key"] = credits["song_key"].where(credits["artist_role_mode"].eq("Lead"))
    credits["featured_song_key"] = credits["song_key"].where(credits["artist_role_mode"].eq("Featured"))
    credits["top10_song_key"] = credits["song_key"].where(credits["position"].le(10))
    credits["num1_song_key"] = credits["song_key"].where(credits["position"].eq(1))

    top_rows = (
        credits.sort_values(["artist_key", "position", "weighted_points", "title"], ascending=[True, True, False, True])
        .drop_duplicates("artist_key")
        [["artist_key", "title", "artist", "position"]]
        .rename(columns={"title": "top_song", "position": "top_position", "artist": "display_artist"})
    )

    grouped = credits.groupby("artist_key", dropna=True).agg(
        raw_score=("weighted_points", "sum"),
        songs=("song_key", "nunique"),
        lead_songs=("lead_song_key", "nunique"),
        featured_songs=("featured_song_key", "nunique"),
        top_10_songs=("top10_song_key", "nunique"),
        num1_songs=("num1_song_key", "nunique"),
        best_position=("position", "min"),
    ).reset_index()

    out = grouped.merge(top_rows, on="artist_key", how="left")
    out["artist"] = out.apply(lambda r: preferred_artist_display(r["artist_key"], r.get("display_artist", "")), axis=1)
    max_raw = float(out["raw_score"].max()) if not out.empty else 0.0
    out["score"] = (out["raw_score"] / max_raw * 100.0) if max_raw > 0 else 0.0
    out = out.sort_values(
        ["score", "best_position", "lead_songs", "songs", "artist"],
        ascending=[False, True, False, False, True],
    ).reset_index(drop=True)
    out["rank"] = out.index + 1
    out["score"] = out["score"].round(1)
    out["raw_score"] = out["raw_score"].round(3)
    return out[[
        "rank", "artist", "score", "raw_score", "songs", "lead_songs", "featured_songs",
        "top_song", "top_position", "top_10_songs", "num1_songs", "artist_key", "best_position",
    ]]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_weekly_top_artist_scores(chart_date: str, credit_mode: str) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    selected = pd.to_datetime(chart_date)
    week = chart.loc[chart["chart_date"].eq(selected)].copy()
    return _weekly_top_artist_scores_from_chart(week, credit_mode)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_weekly_top_artist_history(credit_mode: str) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    rows: list[pd.DataFrame] = []
    for chart_date, week in chart.groupby("chart_date", sort=True):
        scores = _weekly_top_artist_scores_from_chart(week, credit_mode)
        if scores.empty:
            continue
        scores = scores.copy()
        scores.insert(0, "chart_date", chart_date)
        rows.append(scores)
    if not rows:
        return pd.DataFrame()
    return pd.concat(rows, ignore_index=True)


def _weekly_artist_num1_streaks(history: pd.DataFrame) -> pd.DataFrame:
    if history.empty:
        return pd.DataFrame()
    winners = history.loc[history["rank"].eq(1)].copy().sort_values("chart_date")
    if winners.empty:
        return pd.DataFrame()
    rows: list[dict[str, object]] = []
    cur_key = None
    cur_artist = ""
    start_date = None
    end_date = None
    weeks = 0
    songs: set[str] = set()

    for rec in winners.to_dict("records"):
        artist_key = rec.get("artist_key")
        if artist_key == cur_key:
            weeks += 1
            end_date = rec.get("chart_date")
        else:
            if cur_key is not None:
                rows.append({
                    "artist": cur_artist,
                    "weeks": weeks,
                    "start_date": start_date,
                    "end_date": end_date,
                    "songs_during_streak": "; ".join(sorted(s for s in songs if s)),
                })
            cur_key = artist_key
            cur_artist = rec.get("artist", "")
            start_date = rec.get("chart_date")
            end_date = rec.get("chart_date")
            weeks = 1
            songs = set()
        top_song = str(rec.get("top_song", "") or "")
        if top_song:
            songs.add(top_song)

    if cur_key is not None:
        rows.append({
            "artist": cur_artist,
            "weeks": weeks,
            "start_date": start_date,
            "end_date": end_date,
            "songs_during_streak": "; ".join(sorted(s for s in songs if s)),
        })

    out = pd.DataFrame(rows)
    if out.empty:
        return out
    return out.sort_values(["weeks", "end_date", "artist"], ascending=[False, False, True]).reset_index(drop=True)


def render_weekly_top_artists_tab() -> None:
    st.subheader("Weekly Top Artists")
    st.caption(
        "Artist scores use ln(42 − chart position), then normalize each chart week so that the #1 artist receives 100 points. "
        "In weighted mode, lead artists receive full credit and featured artists receive half credit."
    )

    chart_dates = load_chart_dates()
    if not chart_dates:
        st.info("No chart weeks are available yet.")
        return

    sorted_dates = sorted(chart_dates)
    controls = st.columns([1.4, 1.4, 1.0])
    selected_date = controls[0].selectbox(
        "Chart week",
        sorted_dates,
        index=len(sorted_dates) - 1,
        key="weekly_top_artists_chart_date",
    )
    credit_mode = controls[1].radio(
        "Credit mode",
        ["Lead + featured artists, weighted", "Lead artists only"],
        horizontal=False,
        key="weekly_top_artists_credit_mode",
    )
    top_n = int(controls[2].slider("Top N rows", 5, 100, 25, 5, key="weekly_top_artists_top_n"))

    view = st.selectbox(
        "Weekly Top Artists view",
        [
            "Weekly chart",
            "Artist #1 weeks",
            "Most artist #1s",
            "Longest #1 streaks",
            "Biggest artist weeks",
        ],
        key="weekly_top_artists_view",
    )

    weekly_scores = build_weekly_top_artist_scores(selected_date, credit_mode)
    if weekly_scores.empty:
        st.info("No artist-credit rows were available for that chart week.")
        return

    top_artist = weekly_scores.iloc[0]
    runner_up = weekly_scores.iloc[1] if len(weekly_scores) > 1 else None
    render_kpis([
        ("Chart week", selected_date),
        ("#1 artist", top_artist["artist"]),
        ("#1 raw score", f'{float(top_artist["raw_score"]):.3f}'),
        ("Runner-up", runner_up["artist"] if runner_up is not None else "—"),
        ("Artists ranked", len(weekly_scores)),
    ])

    display_cols = ["rank", "artist", "score", "raw_score", "songs", "lead_songs", "featured_songs", "top_song", "top_position", "top_10_songs", "num1_songs"]

    if view == "Weekly chart":
        st.markdown("**Weekly artist chart**")
        _display_df(weekly_scores.head(top_n), display_cols)
        return

    # The all-time artist-history table is the heaviest part of this section, so
    # build it only for views that actually need it. This avoids the old st.tabs
    # behavior where every tab's content could execute during a rerun.
    history = build_weekly_top_artist_history(credit_mode)
    if history.empty:
        st.info("No weekly artist history rows are available yet.")
        return

    winners = history.loc[history["rank"].eq(1)].copy().sort_values("chart_date", ascending=False)
    if not winners.empty:
        winners["year"] = pd.to_datetime(winners["chart_date"]).dt.year

    if view == "Artist #1 weeks":
        st.markdown("**Weekly #1 artists**")
        if winners.empty:
            st.info("No weekly #1 artist rows are available yet.")
        else:
            year_options = ["All"] + [str(y) for y in sorted(winners["year"].dropna().astype(int).unique(), reverse=True)]
            selected_year = st.selectbox(
                "Year",
                year_options,
                key="weekly_top_artists_num1_year",
            )
            display_winners = winners.copy()
            if selected_year != "All":
                display_winners = display_winners.loc[display_winners["year"].eq(int(selected_year))].copy()
                display_winners = display_winners.sort_values(["chart_date", "artist"], ascending=[True, True])
            st.caption(f"Showing {len(display_winners):,} weekly #1 artist row(s). This view ignores the Top N rows slider.")
            _display_df(display_winners, ["chart_date", "artist", "raw_score", "songs", "lead_songs", "featured_songs", "top_song", "top_position", "top_10_songs", "num1_songs"])
        return

    if view == "Most artist #1s":
        st.markdown("**Most weeks at #1 on the weekly artist chart**")
        if winners.empty:
            st.info("No weekly #1 artist rows are available yet.")
            return
        leaders = (
            winners.groupby(["artist_key", "artist"], dropna=True)
            .agg(
                artist_num1_weeks=("chart_date", "count"),
                first_num1_week=("chart_date", "min"),
                last_num1_week=("chart_date", "max"),
                best_raw_score=("raw_score", "max"),
                max_songs=("songs", "max"),
            )
            .reset_index()
            .sort_values(["artist_num1_weeks", "last_num1_week", "artist"], ascending=[False, False, True])
        )
        _display_df(leaders.head(top_n), ["artist", "artist_num1_weeks", "first_num1_week", "last_num1_week", "best_raw_score", "max_songs"])
        return

    if view == "Longest #1 streaks":
        st.markdown("**Longest consecutive runs as the weekly #1 artist**")
        streaks = _weekly_artist_num1_streaks(history)
        _display_df(streaks.head(top_n), ["artist", "weeks", "start_date", "end_date", "songs_during_streak"])
        return

    st.markdown("**Biggest raw artist weeks**")
    biggest = history.sort_values(["raw_score", "score", "songs", "chart_date"], ascending=[False, False, False, False]).copy()
    _display_df(biggest.head(top_n), ["chart_date", "rank", "artist", "score", "raw_score", "songs", "lead_songs", "featured_songs", "top_song", "top_position", "top_10_songs", "num1_songs"])



def _mode_value(series: pd.Series, fallback: str = "") -> str:
    """Pick a stable display value for grouped chart rows."""
    clean = series.dropna().astype(str)
    clean = clean.loc[clean.str.strip() != ""]
    if clean.empty:
        return fallback
    modes = clean.mode()
    return modes.iloc[0] if not modes.empty else clean.iloc[0]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_chart_dominance_base() -> pd.DataFrame:
    """Return row-level dominance inputs for Chart Dominance views."""
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()

    df = chart.copy()
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df = df.loc[df["position"].between(1, 40, inclusive="both")].copy()
    if df.empty:
        return df

    # Top-heavy but still explainable: lower ranks count, Top 10/Top 5/#1 weeks pop.
    df["dominance_score"] = (41 - df["position"]).pow(1.25)
    df["dominance_score"] += df["position"].eq(1).astype(float) * 25.0
    df["dominance_score"] += df["position"].le(5).astype(float) * 10.0
    df["dominance_score"] += df["position"].le(10).astype(float) * 5.0
    df["dominance_score"] = df["dominance_score"].round(4)

    df["chart_date"] = pd.to_datetime(df["chart_date"], errors="coerce")
    df["calendar_month"] = df["chart_date"].dt.strftime("%Y-%m")
    df["calendar_year"] = df["chart_date"].dt.year.astype("Int64")
    return df


def _build_chart_dominance_summary(df: pd.DataFrame, group_cols: list[str]) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()

    work = df.copy()
    grouped = work.groupby(group_cols + ["song_key"], dropna=False)
    out = grouped.agg(
        song=("title", _mode_value),
        artist=("artist", _mode_value),
        dominance_score=("dominance_score", "sum"),
        peak=("position", "min"),
        num1_weeks=("num1_flag", "sum"),
        top5_weeks=("top5_flag", "sum"),
        top10_weeks=("top10_flag", "sum"),
        chart_weeks=("entry_id", "nunique"),
        first_week=("chart_date", "min"),
        last_week=("chart_date", "max"),
    ).reset_index()

    if group_cols:
        period_totals = work.groupby(group_cols, dropna=False)["dominance_score"].sum().reset_index(name="period_dominance_total")
        out = out.merge(period_totals, on=group_cols, how="left")
    else:
        out["period_dominance_total"] = float(work["dominance_score"].sum())

    out["score_per_week"] = (out["dominance_score"] / pd.to_numeric(out["chart_weeks"], errors="coerce").replace(0, pd.NA)).round(2)
    out["dominance_share"] = (out["dominance_score"] / out["period_dominance_total"].replace(0, pd.NA) * 100).round(2)
    out["dominance_score"] = out["dominance_score"].round(2)
    out["peak"] = pd.to_numeric(out["peak"], errors="coerce").astype("Int64")
    for col in ["num1_weeks", "top5_weeks", "top10_weeks", "chart_weeks"]:
        out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0).astype(int)
    out["first_week"] = pd.to_datetime(out["first_week"], errors="coerce")
    out["last_week"] = pd.to_datetime(out["last_week"], errors="coerce")
    return out


def _build_artist_dominance_summary(df: pd.DataFrame, group_cols: list[str], credit_mode: str) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()

    credits = build_artist_credit_rows(df)
    if credits.empty:
        return pd.DataFrame()

    if credit_mode == "Lead artists only":
        credits = credits.loc[credits["artist_role_mode"].eq("Lead")].copy()
    elif credit_mode == "Featured artists only":
        credits = credits.loc[credits["artist_role_mode"].eq("Featured")].copy()
    else:
        credits = credits.loc[credits["artist_role_mode"].isin(["Lead", "Featured"])].copy()

    if credits.empty:
        return pd.DataFrame()

    # If the same person is credited more than once on the same entry after alias resolution,
    # count that chart appearance once for that artist.
    credits = credits.drop_duplicates(subset=group_cols + ["entry_id", "artist_key"]).copy()
    grouped = credits.groupby(group_cols + ["artist_key"], dropna=True)
    out = grouped.agg(
        artist=("artist", _mode_value),
        dominance_score=("dominance_score", "sum"),
        peak=("position", "min"),
        num1_weeks=("num1_flag", "sum"),
        top5_weeks=("top5_flag", "sum"),
        top10_weeks=("top10_flag", "sum"),
        chart_weeks=("entry_id", "nunique"),
        distinct_songs=("song_key", "nunique"),
        first_week=("chart_date", "min"),
        last_week=("chart_date", "max"),
    ).reset_index()
    if out.empty:
        return out

    if group_cols:
        period_totals = credits.groupby(group_cols, dropna=False)["dominance_score"].sum().reset_index(name="period_dominance_total")
        out = out.merge(period_totals, on=group_cols, how="left")
    else:
        out["period_dominance_total"] = float(credits["dominance_score"].sum())

    out["score_per_week"] = (out["dominance_score"] / pd.to_numeric(out["chart_weeks"], errors="coerce").replace(0, pd.NA)).round(2)
    out["dominance_share"] = (out["dominance_score"] / out["period_dominance_total"].replace(0, pd.NA) * 100).round(2)
    out["dominance_score"] = out["dominance_score"].round(2)
    out["artist"] = out.apply(lambda r: preferred_artist_display(r.get("artist_key"), r.get("artist", "")), axis=1)
    out["peak"] = pd.to_numeric(out["peak"], errors="coerce").astype("Int64")
    for col in ["num1_weeks", "top5_weeks", "top10_weeks", "chart_weeks", "distinct_songs"]:
        out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0).astype(int)
    out["first_week"] = pd.to_datetime(out["first_week"], errors="coerce")
    out["last_week"] = pd.to_datetime(out["last_week"], errors="coerce")
    return out


def _apply_chart_dominance_peak_filter(summary_df: pd.DataFrame, peak_filter: str) -> pd.DataFrame:
    if summary_df.empty or "peak" not in summary_df.columns:
        return summary_df
    peak = pd.to_numeric(summary_df["peak"], errors="coerce")
    if peak_filter == "#1":
        return summary_df.loc[peak.eq(1)].copy()
    if peak_filter == "Top 5":
        return summary_df.loc[peak.le(5)].copy()
    if peak_filter == "Top 10":
        return summary_df.loc[peak.le(10)].copy()
    if peak_filter == "Top 20":
        return summary_df.loc[peak.le(20)].copy()
    return summary_df


def _chart_dominance_display_table(
    df: pd.DataFrame,
    period_col: str | None = None,
    top_n: int = 100,
    entity: str = "song",
) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()

    name_col = "song" if entity == "song" else "artist"
    sort_cols = ["dominance_score", "score_per_week", "num1_weeks", "top5_weeks", "top10_weeks", "peak", "last_week", name_col]
    ascending = [False, False, False, False, False, True, False, True]
    out = df.sort_values(sort_cols, ascending=ascending).head(top_n).reset_index(drop=True).copy()
    out.insert(0, "rank", range(1, len(out) + 1))

    cols = ["rank"]
    if period_col and period_col in out.columns:
        cols.append(period_col)
    if entity == "song":
        cols += ["song", "artist"]
    else:
        cols += ["artist", "distinct_songs"]
    cols += [
        "dominance_score", "score_per_week", "dominance_share", "peak",
        "num1_weeks", "top5_weeks", "top10_weeks", "chart_weeks", "first_week", "last_week",
    ]
    out = out[[c for c in cols if c in out.columns]].copy()
    rename = {
        "rank": "Rank",
        "calendar_month": "Calendar Month",
        "calendar_year": "Year",
        "song": "Song",
        "artist": "Artist",
        "distinct_songs": "Distinct Songs",
        "dominance_score": "Dominance Score",
        "score_per_week": "Score Per Week",
        "dominance_share": "Dominance Share %",
        "peak": "Peak",
        "num1_weeks": "#1 Weeks",
        "top5_weeks": "Top 5 Weeks",
        "top10_weeks": "Top 10 Weeks",
        "chart_weeks": "Chart Weeks",
        "first_week": "First Week",
        "last_week": "Last Week",
    }
    out = out.rename(columns=rename)
    for date_col in ["First Week", "Last Week"]:
        if date_col in out.columns:
            out[date_col] = pd.to_datetime(out[date_col], errors="coerce").dt.strftime("%Y-%m-%d")
    for col in ["Dominance Score", "Score Per Week", "Dominance Share %"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
    return out


def _build_dominance_blowouts(summary: pd.DataFrame, period_col: str) -> pd.DataFrame:
    if summary.empty or period_col not in summary.columns:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    for period, group in summary.groupby(period_col, dropna=False):
        leaders = group.sort_values(
            ["dominance_score", "num1_weeks", "top5_weeks", "top10_weeks", "peak", "last_week", "song"],
            ascending=[False, False, False, False, True, False, True],
        ).head(2)
        if len(leaders) < 2:
            continue
        winner = leaders.iloc[0]
        runner = leaders.iloc[1]
        runner_score = float(runner.get("dominance_score", 0) or 0)
        winner_score = float(winner.get("dominance_score", 0) or 0)
        rows.append({
            period_col: period,
            "winner_song": winner.get("song", ""),
            "winner_artist": winner.get("artist", ""),
            "winner_score": round(winner_score, 2),
            "winner_share": winner.get("dominance_share", pd.NA),
            "runner_up_song": runner.get("song", ""),
            "runner_up_artist": runner.get("artist", ""),
            "runner_up_score": round(runner_score, 2),
            "margin": round(winner_score - runner_score, 2),
            "ratio": round(winner_score / runner_score, 2) if runner_score else pd.NA,
        })
    return pd.DataFrame(rows)


def _chart_dominance_blowout_display_table(df: pd.DataFrame, period_col: str, top_n: int) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    out = df.sort_values(["margin", "ratio", "winner_score"], ascending=[False, False, False]).head(top_n).reset_index(drop=True).copy()
    out.insert(0, "rank", range(1, len(out) + 1))
    out = out[[
        "rank", period_col, "winner_song", "winner_artist", "winner_score", "winner_share",
        "runner_up_song", "runner_up_artist", "runner_up_score", "margin", "ratio",
    ]].copy()
    rename = {
        "rank": "Rank",
        "calendar_month": "Calendar Month",
        "calendar_year": "Year",
        "winner_song": "Winner",
        "winner_artist": "Winner Artist",
        "winner_score": "Winner Score",
        "winner_share": "Winner Share %",
        "runner_up_song": "Runner-Up",
        "runner_up_artist": "Runner-Up Artist",
        "runner_up_score": "Runner-Up Score",
        "margin": "Margin",
        "ratio": "Ratio",
    }
    out = out.rename(columns=rename)
    for col in ["Winner Score", "Winner Share %", "Runner-Up Score", "Margin", "Ratio"]:
        if col in out.columns:
            out[col] = pd.to_numeric(out[col], errors="coerce").round(2)
    return out


def _dominant_without_num1_filter(summary: pd.DataFrame, peak_mode: str) -> pd.DataFrame:
    if summary.empty:
        return summary
    peak = pd.to_numeric(summary["peak"], errors="coerce")
    out = summary.loc[peak.gt(1)].copy()
    peak = pd.to_numeric(out["peak"], errors="coerce")
    if peak_mode == "Peak exactly #2":
        out = out.loc[peak.eq(2)].copy()
    elif peak_mode == "Top 3 but not #1":
        out = out.loc[peak.le(3)].copy()
    elif peak_mode == "Top 5 but not #1":
        out = out.loc[peak.le(5)].copy()
    elif peak_mode == "Top 10 but not #1":
        out = out.loc[peak.le(10)].copy()
    elif peak_mode == "Did not reach Top 10":
        out = out.loc[peak.gt(10)].copy()
    return out


def render_chart_dominance_tab() -> None:
    st.subheader("Chart Dominance")
    st.caption("Ranks the most dominant song and artist performances overall, by calendar month, and by calendar year.")

    base = load_chart_dominance_base()
    if base.empty:
        st.info("No chart data is available for Chart Dominance yet.")
        return

    with st.expander("Dominance score formula", expanded=False):
        st.markdown(
            """
The dominance score is intentionally top-heavy while still letting long strong runs matter.

```text
Weekly dominance score = (41 - chart position) ^ 1.25
                       + 25 if #1
                       + 10 if Top 5
                       + 5 if Top 10
```

Monthly performances use the song's appearances inside the actual calendar month from `chart_date`, such as `2026-05-01` through `2026-05-31`. They do **not** use the T-10 chart-month cutoff logic.

**Dominance Share %** is the song or artist's share of all dominance points in the selected universe. **Score Per Week** divides total dominance score by chart weeks, which helps surface short but explosive runs.
"""
        )

    section = st.radio(
        "Dominance section",
        ["Songs", "Artists", "Blowouts", "Dominant Without #1"],
        horizontal=True,
        key="chart_dominance_section_v2",
    )

    control_cols = st.columns(4)
    top_n = control_cols[0].slider("Rows", 10, 500, 100, 10, key="chart_dominance_top_n")
    min_chart_weeks = control_cols[1].slider("Minimum chart weeks", 1, 52, 1, 1, key="chart_dominance_min_weeks")
    peak_options = ["Any peak", "#1", "Top 5", "Top 10", "Top 20"]
    peak_filter = control_cols[2].selectbox("Peak filter", peak_options, key="chart_dominance_peak_filter")

    filtered = base.copy()

    if section == "Songs":
        view = st.radio(
            "Song dominance view",
            ["Overall", "Monthly", "Yearly"],
            horizontal=True,
            key="chart_dominance_song_view",
        )
        if view == "Overall":
            st.markdown("**Most dominant overall song performances**")
            st.caption("Sums each song's dominance score across its full chart run within the current filters.")
            summary = _build_chart_dominance_summary(filtered, [])
            summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
            summary = _apply_chart_dominance_peak_filter(summary, peak_filter)
            table = _chart_dominance_display_table(summary, None, top_n, entity="song")
            _display_df(table)

        elif view == "Monthly":
            mode = control_cols[3].radio(
                "Monthly mode",
                ["Best monthly performances all-time", "Selected calendar month"],
                key="chart_dominance_month_mode",
            )
            months = sorted(filtered["calendar_month"].dropna().unique().tolist(), reverse=True)
            if mode == "Selected calendar month":
                selected_month = st.selectbox("Calendar month", months, key="chart_dominance_selected_month")
                month_df = filtered.loc[filtered["calendar_month"] == selected_month].copy()
                summary = _build_chart_dominance_summary(month_df, ["calendar_month"])
                st.markdown(f"**Most dominant song performances for {selected_month}**")
            else:
                summary = _build_chart_dominance_summary(filtered, ["calendar_month"])
                st.markdown("**Best calendar-month song performances all-time**")
            summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
            summary = _apply_chart_dominance_peak_filter(summary, peak_filter)
            st.caption("Monthly performances are grouped by the actual calendar month of each chart date.")
            table = _chart_dominance_display_table(summary, "calendar_month", top_n, entity="song")
            _display_df(table)

        else:
            mode = control_cols[3].radio(
                "Yearly mode",
                ["Best yearly performances all-time", "Selected year"],
                key="chart_dominance_year_mode",
            )
            years = sorted([int(y) for y in filtered["calendar_year"].dropna().unique().tolist()], reverse=True)
            if mode == "Selected year":
                selected_year = st.selectbox("Year", years, key="chart_dominance_selected_year")
                year_df = filtered.loc[filtered["calendar_year"] == selected_year].copy()
                summary = _build_chart_dominance_summary(year_df, ["calendar_year"])
                st.markdown(f"**Most dominant song performances for {selected_year}**")
            else:
                summary = _build_chart_dominance_summary(filtered, ["calendar_year"])
                st.markdown("**Best calendar-year song performances all-time**")
            summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
            summary = _apply_chart_dominance_peak_filter(summary, peak_filter)
            table = _chart_dominance_display_table(summary, "calendar_year", top_n, entity="song")
            _display_df(table)

    elif section == "Artists":
        credit_mode = control_cols[3].selectbox(
            "Artist credit mode",
            ["Lead artists only", "Lead + featured artists", "Featured artists only"],
            key="chart_dominance_artist_credit_mode",
        )
        view = st.radio(
            "Artist dominance view",
            ["Overall", "Monthly", "Yearly"],
            horizontal=True,
            key="chart_dominance_artist_view",
        )
        if view == "Overall":
            st.markdown("**Most dominant overall artist performances**")
            summary = _build_artist_dominance_summary(filtered, [], credit_mode)
            period_col = None
        elif view == "Monthly":
            mode = st.radio(
                "Monthly artist mode",
                ["Best monthly artist performances all-time", "Selected calendar month"],
                horizontal=True,
                key="chart_dominance_artist_month_mode",
            )
            months = sorted(filtered["calendar_month"].dropna().unique().tolist(), reverse=True)
            if mode == "Selected calendar month":
                selected_month = st.selectbox("Calendar month", months, key="chart_dominance_artist_selected_month")
                work = filtered.loc[filtered["calendar_month"] == selected_month].copy()
                st.markdown(f"**Most dominant artists for {selected_month}**")
            else:
                work = filtered
                st.markdown("**Best calendar-month artist performances all-time**")
            summary = _build_artist_dominance_summary(work, ["calendar_month"], credit_mode)
            period_col = "calendar_month"
        else:
            mode = st.radio(
                "Yearly artist mode",
                ["Best yearly artist performances all-time", "Selected year"],
                horizontal=True,
                key="chart_dominance_artist_year_mode",
            )
            years = sorted([int(y) for y in filtered["calendar_year"].dropna().unique().tolist()], reverse=True)
            if mode == "Selected year":
                selected_year = st.selectbox("Year", years, key="chart_dominance_artist_selected_year")
                work = filtered.loc[filtered["calendar_year"] == selected_year].copy()
                st.markdown(f"**Most dominant artists for {selected_year}**")
            else:
                work = filtered
                st.markdown("**Best calendar-year artist performances all-time**")
            summary = _build_artist_dominance_summary(work, ["calendar_year"], credit_mode)
            period_col = "calendar_year"

        if summary.empty:
            st.info("No artist dominance rows match the current filters.")
        else:
            summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
            summary = _apply_chart_dominance_peak_filter(summary, peak_filter)
            table = _chart_dominance_display_table(summary, period_col, top_n, entity="artist")
            _display_df(table)

    elif section == "Blowouts":
        blowout_period = control_cols[3].radio(
            "Blowout period",
            ["Monthly", "Yearly"],
            key="chart_dominance_blowout_period",
        )
        period_col = "calendar_month" if blowout_period == "Monthly" else "calendar_year"
        summary = _build_chart_dominance_summary(filtered, [period_col])
        summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
        summary = _apply_chart_dominance_peak_filter(summary, peak_filter)
        blowouts = _build_dominance_blowouts(summary, period_col)
        st.markdown(f"**Biggest {blowout_period.lower()} song-dominance blowouts**")
        st.caption("Ranks periods by the margin between the #1 and #2 song dominance scores after the current filters are applied.")
        table = _chart_dominance_blowout_display_table(blowouts, period_col, top_n)
        _display_df(table)

    else:
        control_cols[3].caption("Overall song runs only")
        peak_mode = st.selectbox(
            "Non-#1 peak group",
            ["All non-#1 peaks", "Peak exactly #2", "Top 3 but not #1", "Top 5 but not #1", "Top 10 but not #1", "Did not reach Top 10"],
            key="chart_dominance_non_num1_peak_mode",
        )
        summary = _build_chart_dominance_summary(filtered, [])
        summary = summary.loc[summary["chart_weeks"] >= min_chart_weeks].copy()
        summary = _dominant_without_num1_filter(summary, peak_mode)
        st.markdown("**Most dominant songs that never reached #1**")
        st.caption("Overall song runs only. This is meant to surface big hits that were blocked from the top spot.")
        table = _chart_dominance_display_table(summary, None, top_n, entity="song")
        _display_df(table)


def render_forecast_lab_tab() -> None:
    st.subheader("Forecast Lab")
    st.caption(
        "Choose a historical chart forecast or a ListenBrainz play-data/composite model. "
        "ListenBrainz is the play-data source; its archive includes listening history imported "
        "through ListenBrainz's Last.fm importer."
    )

    forecast_mode = st.radio(
        "Forecast mode",
        [
            "Historical chart model",
            "ListenBrainz play data model",
            "ListenBrainz composite model",
        ],
        horizontal=True,
        key="forecast_lab_mode_v2",
    )
    top_n = int(st.slider("Top N rows", 5, 100, 25, 5, key="forecast_lab_top_n"))

    if forecast_mode == "ListenBrainz play data model":
        _render_listenbrainz_forecast_lab(top_n)
        return

    if forecast_mode == "ListenBrainz composite model":
        _render_listenbrainz_composite_forecast_lab(top_n)
        return

    base = load_analytics_base()
    if base.empty:
        st.info("No chart data is available in the database yet.")
        return
    _render_forecast_lab({"chart": base}, top_n)


def render_search_tab() -> None:
    st.subheader("Full-text search")
    query = st.text_input(
        "Search songs, artists, slugs, or mixed text",
        placeholder='Examples: "slow jamz", janet jackson, prof "big dog"',
    )
    filter_cols = st.columns(2)
    marker_filter = filter_cols[0].selectbox("Marker filter", ["All", "DEBUT", "TOP DEBUT", "RE-ENTRY"])
    limit = filter_cols[1].slider("Result limit", 10, 200, 50, 10, key="fts_limit")
    if query.strip():
        try:
            results = run_search(query.strip(), limit, marker_filter)
            st.write(f"{len(results):,} result(s)")
            _display_df(results)
        except Exception as exc:
            st.error(f"Search query could not be run: {exc}")
    else:
        st.info("Enter a search query to browse the database.")

def _week_row_label(row: pd.Series | None) -> str:
    if row is None:
        return "—"
    song = str(row.get("song", "") or "").strip()
    artist = str(row.get("artist", "") or "").strip()
    if song and artist:
        return f"{song} — {artist}"
    return song or artist or "—"


def _marker_contains(df: pd.DataFrame, text: str) -> pd.Series:
    if df.empty or "derived_marker" not in df.columns:
        return pd.Series(False, index=df.index)
    return df["derived_marker"].fillna("").astype(str).str.upper().str.contains(text.upper(), regex=False)


def _week_identity_set(df: pd.DataFrame) -> set[str]:
    if df.empty or "song_identity" not in df.columns:
        return set()
    return set(df["song_identity"].dropna().astype(str).tolist())


def _format_movement(value: object) -> str:
    iv = _safe_int(value)
    if iv is None:
        return "—"
    if iv > 0:
        return f"+{iv}"
    return str(iv)


def _format_signed_decimal(value: object, digits: int = 1) -> str:
    try:
        fv = float(value)
    except Exception:
        return "—"
    if math.isnan(fv):
        return "—"
    if fv > 0:
        return f"+{fv:.{digits}f}"
    return f"{fv:.{digits}f}"


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_chart_age_category_stats() -> dict[str, float]:
    """Return baseline chart-age stats for Week Browser category labels.

    The center point is the weighted overall average chart age across every
    chart entry. The spread is the population standard deviation of each
    chart week's average age, which keeps the labels aligned with the
    whole-chart weekly categories.
    """
    conn = get_connection()
    sql = ENTRY_STATS_CTE + """
        SELECT
            cw.chart_date,
            AVG(es.weeks_on_chart) AS avg_chart_age
        FROM entry e
        JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        WHERE es.weeks_on_chart IS NOT NULL
        GROUP BY cw.chart_date
        ORDER BY cw.chart_date
    """
    weekly = pd.read_sql_query(sql, conn)
    if weekly.empty or weekly["avg_chart_age"].dropna().empty:
        return {"overall_mean": float("nan"), "weekly_std": float("nan")}

    overall_sql = ENTRY_STATS_CTE + """
        SELECT AVG(es.weeks_on_chart) AS overall_mean
        FROM entry e
        LEFT JOIN entry_stats es ON es.entry_id = e.entry_id
        WHERE es.weeks_on_chart IS NOT NULL
    """
    overall_row = conn.execute(overall_sql).fetchone()
    overall_mean = float(overall_row["overall_mean"] if overall_row and overall_row["overall_mean"] is not None else weekly["avg_chart_age"].mean())
    weekly_std = float(pd.to_numeric(weekly["avg_chart_age"], errors="coerce").dropna().std(ddof=0))
    return {"overall_mean": overall_mean, "weekly_std": weekly_std}


def _chart_age_category(avg_chart_age: float) -> str:
    try:
        value = float(avg_chart_age)
    except Exception:
        return ""
    if math.isnan(value):
        return ""

    stats = load_chart_age_category_stats()
    mean = stats.get("overall_mean", float("nan"))
    std = stats.get("weekly_std", float("nan"))
    if math.isnan(mean) or math.isnan(std) or std <= 0:
        return ""

    half_std = std / 2
    if value < mean - std:
        return "Well below average"
    if value < mean - half_std:
        return "Below average"
    if value <= mean + half_std:
        return "Near average"
    if value <= mean + std:
        return "Above average"
    return "Well above average"


def _format_average_chart_age(avg_chart_age: float) -> str:
    if math.isnan(avg_chart_age):
        return "—"
    category = _chart_age_category(avg_chart_age)
    suffix = f" ({category})" if category else ""
    return f"{avg_chart_age:.1f} weeks{suffix}"


def _week_browser_summary(df: pd.DataFrame, previous_df: pd.DataFrame | None) -> dict[str, object]:
    if df.empty:
        return {
            "number_one": "—",
            "top_debut": "—",
            "biggest_climber": "—",
            "biggest_faller": "—",
            "average_chart_age": "—",
            "average_chart_movement": "—",
            "average_absolute_movement": "—",
            "debuts": 0,
            "reentries": 0,
            "dropouts": 0,
        }

    number_one_row = df.sort_values("position").head(1).iloc[0]

    debuts = df.loc[_marker_contains(df, "DEBUT")].sort_values("position")
    top_debuts = df.loc[_marker_contains(df, "TOP DEBUT")].sort_values("position")
    top_debut_row = None
    if not top_debuts.empty:
        top_debut_row = top_debuts.iloc[0]
    elif not debuts.empty:
        top_debut_row = debuts.iloc[0]

    movers = df.loc[df["movement"].notna()].copy() if "movement" in df.columns else pd.DataFrame()
    climbers = movers.loc[movers["movement"] > 0].sort_values(["movement", "position"], ascending=[False, True]) if not movers.empty else pd.DataFrame()
    fallers = movers.loc[movers["movement"] < 0].sort_values(["movement", "position"], ascending=[True, True]) if not movers.empty else pd.DataFrame()

    weeks_on_chart = pd.to_numeric(df.get("weeks_on_chart"), errors="coerce")
    avg_chart_age = float(weeks_on_chart.dropna().mean()) if weeks_on_chart.notna().any() else float("nan")
    movement_values = pd.to_numeric(movers.get("movement"), errors="coerce") if not movers.empty else pd.Series(dtype="float64")
    avg_chart_movement = float(movement_values.dropna().mean()) if movement_values.notna().any() else float("nan")
    avg_absolute_movement = float(movement_values.dropna().abs().mean()) if movement_values.notna().any() else float("nan")

    previous_count = 0
    if previous_df is not None and not previous_df.empty:
        current_ids = _week_identity_set(df)
        previous_count = int(~previous_df["song_identity"].astype(str).isin(current_ids).sum()) if False else 0
        previous_count = int(previous_df.loc[~previous_df["song_identity"].astype(str).isin(current_ids)].shape[0])

    return {
        "number_one": _week_row_label(number_one_row),
        "top_debut": _week_row_label(top_debut_row),
        "biggest_climber": (
            f"{_week_row_label(climbers.iloc[0])} ({_format_movement(climbers.iloc[0]['movement'])})"
            if not climbers.empty else "—"
        ),
        "biggest_faller": (
            f"{_week_row_label(fallers.iloc[0])} ({_format_movement(fallers.iloc[0]['movement'])})"
            if not fallers.empty else "—"
        ),
        "average_chart_age": _format_average_chart_age(avg_chart_age),
        "average_chart_movement": _format_signed_decimal(avg_chart_movement) if not math.isnan(avg_chart_movement) else "—",
        "average_absolute_movement": f"{avg_absolute_movement:.1f}" if not math.isnan(avg_absolute_movement) else "—",
        "debuts": int(_marker_contains(df, "DEBUT").sum()),
        "reentries": int(_marker_contains(df, "RE-ENTRY").sum()),
        "dropouts": previous_count,
    }


def _week_browser_display_table(df: pd.DataFrame) -> pd.DataFrame:
    visible_cols = [
        "position",
        "last_week_position",
        "weeks_on_chart",
        "movement",
        "song",
        "artist",
        "derived_marker",
        "peak_position",
        "week_hit_peak",
        "canonical_song_id",
        "raw_momentum_index",
        "normalized_momentum_index",
        "momentum_type",
    ]
    out = df[[c for c in visible_cols if c in df.columns]].copy()
    if "movement" in out.columns:
        out["movement"] = out["movement"].apply(_format_movement)
    rename_map = {
        "position": "Position",
        "last_week_position": "Last Week",
        "movement": "Movement",
        "weeks_on_chart": "Weeks",
        "song": "Song",
        "artist": "Artist",
        "derived_marker": "Marker",
        "peak_position": "Peak Position",
        "week_hit_peak": "Week Hit Peak",
        "canonical_song_id": "Canonical Song ID",
        "raw_momentum_index": "Raw Momentum Index",
        "normalized_momentum_index": "Normalized Index",
        "momentum_type": "Momentum Type",
    }
    out = out.rename(columns=rename_map)
    for col in ["Raw Momentum Index", "Normalized Index"]:
        if col in out.columns:
            out[col] = out[col].map(lambda v: "—" if pd.isna(v) else f"{float(v):.1f}")
    return out


def _week_artist_appearances(df: pd.DataFrame) -> pd.DataFrame:
    """Count artist appearances on the selected chart week using lead/featured credits when available."""
    if df.empty:
        return pd.DataFrame(columns=["Artist", "Appearances"])

    rows: list[dict[str, object]] = []
    for row in df.to_dict("records"):
        entry_key = row.get("song_identity") or row.get("canonical_song_id") or row.get("song")
        pairs = []
        pairs.extend(_split_credit_people(None, row.get("lead_artist")))
        pairs.extend(_split_credit_people(None, row.get("featured_artist")))
        if not pairs:
            pairs.extend(_split_credit_people(None, row.get("artist")))

        seen_in_entry: set[str] = set()
        for artist_key, artist in pairs:
            resolved = resolve_artist_key_alias(artist_key)
            if resolved is None or (isinstance(resolved, float) and pd.isna(resolved)):
                continue
            resolved_key = normalize_search_text(resolved)
            if not resolved_key or resolved_key in seen_in_entry:
                continue
            seen_in_entry.add(resolved_key)
            rows.append({
                "artist_key": resolved_key,
                "artist": preferred_artist_display(resolved_key, artist),
                "entry_key": entry_key,
            })

    if not rows:
        return pd.DataFrame(columns=["Artist", "Appearances"])

    artists = pd.DataFrame(rows)
    out = (
        artists.groupby("artist_key", dropna=True)
        .agg(
            Artist=("artist", lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else ""),
            Appearances=("entry_key", "nunique"),
        )
        .reset_index(drop=True)
        .sort_values(["Appearances", "Artist"], ascending=[False, True])
        .head(5)
    )
    return out


def _render_week_summary_expander(summary: dict[str, object]) -> None:
    summary_rows = pd.DataFrame([
        {"Metric": "#1 song", "Value": summary["number_one"]},
        {"Metric": "Top debut", "Value": summary["top_debut"]},
        {"Metric": "Dropouts", "Value": summary["dropouts"]},
        {"Metric": "Debuts", "Value": summary["debuts"]},
        {"Metric": "Re-entries", "Value": summary["reentries"]},
        {"Metric": "Biggest climber", "Value": summary["biggest_climber"]},
        {"Metric": "Biggest faller", "Value": summary["biggest_faller"]},
        {"Metric": "Average Chart Age", "Value": summary["average_chart_age"]},
        {"Metric": "Average Chart Movement", "Value": summary["average_chart_movement"]},
        {"Metric": "Average Absolute Movement", "Value": summary["average_absolute_movement"]},
    ])
    # Keep the compact summary Arrow-friendly: this column mixes text labels
    # and numeric counts, so render all values as strings.
    summary_rows["Value"] = summary_rows["Value"].map(lambda v: "—" if pd.isna(v) else str(v))
    with st.expander("Quick week summary"):
        st.markdown(
            """
            <style>
            div[data-testid="stExpander"] div[data-testid="stDataFrame"] {
                font-size: 0.85rem;
            }
            </style>
            """,
            unsafe_allow_html=True,
        )
        _display_df(summary_rows)


def _render_week_detail_tables(df: pd.DataFrame, previous_df: pd.DataFrame | None, selected_date: str) -> None:
    if df.empty:
        st.info("No chart rows are available for this week.")
        return

    current_ids = _week_identity_set(df)

    if previous_df is not None and not previous_df.empty and current_ids:
        dropouts = previous_df.loc[~previous_df["song_identity"].astype(str).isin(current_ids)].copy()
    else:
        dropouts = pd.DataFrame()

    debuts_reentries = df.loc[_marker_contains(df, "DEBUT") | _marker_contains(df, "RE-ENTRY")].copy()
    movers = df.loc[df["movement"].notna()].copy() if "movement" in df.columns else pd.DataFrame()
    gains = (
        movers.loc[movers["movement"] > 0]
        .sort_values(["movement", "position"], ascending=[False, True])
        .head(5)
        if not movers.empty else pd.DataFrame()
    )
    falls = (
        movers.loc[movers["movement"] < 0]
        .sort_values(["movement", "position"], ascending=[True, True])
        .head(5)
        if not movers.empty else pd.DataFrame()
    )

    new_peaks = df.loc[
        (pd.to_numeric(df.get("position"), errors="coerce") == pd.to_numeric(df.get("peak_position"), errors="coerce"))
        & (df.get("week_hit_peak", pd.Series(index=df.index, dtype=object)).astype(str) == selected_date)
    ].copy()
    artist_appearances = _week_artist_appearances(df)

    st.markdown("**Dropouts from previous chart**")
    if dropouts.empty:
        st.caption("No dropouts from the previous chart week.")
    else:
        dropouts_display = dropouts[["position", "song", "artist", "weeks_on_chart", "peak_position", "week_hit_peak"]].rename(columns={
            "position": "Previous Position",
            "song": "Song",
            "artist": "Artist",
            "weeks_on_chart": "Weeks",
            "peak_position": "Peak Position",
            "week_hit_peak": "Week Hit Peak",
        })
        _display_df(dropouts_display)

    st.markdown("**Debuts and re-entries**")
    if debuts_reentries.empty:
        st.caption("No debuts or re-entries this week.")
    else:
        _display_df(_week_browser_display_table(debuts_reentries))

    st.markdown("**Top 5 gains**")
    if gains.empty:
        st.caption("No upward movement this week.")
    else:
        _display_df(_week_browser_display_table(gains))

    st.markdown("**Top 5 falls**")
    if falls.empty:
        st.caption("No downward movement this week.")
    else:
        _display_df(_week_browser_display_table(falls))

    st.markdown("**Songs reaching new peaks**")
    if new_peaks.empty:
        st.caption("No songs reached their all-time peak for the first time this week.")
    else:
        _display_df(_week_browser_display_table(new_peaks))

    st.markdown("**Top 5 most artist appearances**")
    if artist_appearances.empty:
        st.caption("No artist appearance rows available.")
    else:
        _display_df(artist_appearances)


def render_week_browser_tab() -> None:
    st.subheader("Browse a chart week")
    dates = load_chart_dates()
    if dates:
        valid_dates = sorted(dates)
        min_date = dt.date.fromisoformat(valid_dates[0])
        max_date = dt.date.fromisoformat(valid_dates[-1])
        date_key = "week_browser_chart_date"
        nav_target_key = "week_browser_nav_target"
        if nav_target_key in st.session_state:
            nav_target = st.session_state.pop(nav_target_key)
            if nav_target in valid_dates:
                st.session_state[date_key] = dt.date.fromisoformat(nav_target)
        elif date_key not in st.session_state:
            st.session_state[date_key] = max_date

        selected_date_obj = st.date_input(
            "Chart date",
            min_value=min_date,
            max_value=max_date,
            format="YYYY-MM-DD",
            key=date_key,
        )
        selected_date, snapped = nearest_chart_date(selected_date_obj.isoformat(), valid_dates)

        selected_idx = valid_dates.index(selected_date) if selected_date in valid_dates else len(valid_dates) - 1
        nav_cols = st.columns([1, 1, 3])
        with nav_cols[0]:
            if st.button("◀ Previous chart week", disabled=selected_idx <= 0, key="week_browser_prev"):
                st.session_state[nav_target_key] = valid_dates[selected_idx - 1]
                st.rerun()
        with nav_cols[1]:
            if st.button("Next chart week ▶", disabled=selected_idx >= len(valid_dates) - 1, key="week_browser_next"):
                st.session_state[nav_target_key] = valid_dates[selected_idx + 1]
                st.rerun()

        if selected_date:
            if snapped:
                st.info(f"No chart exists for {selected_date_obj.isoformat()}. Showing nearest prior chart week: {selected_date}.")
            previous_date = valid_dates[selected_idx - 1] if selected_idx > 0 else None
            previous_df = load_chart(previous_date)[0] if previous_date else pd.DataFrame()

            df, meta = load_chart(selected_date)
            if meta:
                k1, k2, k3 = st.columns(3)
                k1.metric("Rows stored", meta["row_count"])
                k2.metric("Chart ID", meta["chart_id"] or "—")
                k3.metric("Source ZIP", meta["source_zip"] or "—")
                st.caption(f"Source file: {meta['source_file']}")
                if meta.get("notes"):
                    st.warning(meta["notes"])

            summary = _week_browser_summary(df, previous_df)
            _render_week_summary_expander(summary)

            _display_df(_week_browser_display_table(df))

            with st.expander("Week details"):
                _render_week_detail_tables(df, previous_df, selected_date)
    else:
        st.info("No chart weeks are available in the database.")


def _metadata_display_value(value: object, field_name: str = "") -> str:
    """Format scalar, date, and JSON-encoded metadata values for the detail view."""
    if value is None:
        return "—"
    try:
        if pd.isna(value):
            return "—"
    except (TypeError, ValueError):
        pass

    text = str(value).strip()
    if not text:
        return "—"

    # SQLite/Pandas can promote an integer column to float when a source row is
    # missing a value. Keep years and integer scores readable (1990, not 1990.0).
    if re.fullmatch(r"[+-]?\d+\.0+", text):
        try:
            text = str(int(float(text)))
        except (TypeError, ValueError, OverflowError):
            pass

    # Apple dates may arrive as full ISO timestamps, while other providers may
    # supply year-only values. Preserve year-only evidence and trim timestamps
    # to an actual calendar date for release-date fields.
    if field_name == "release_date" and re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return text[:10]
    if field_name in {"checked_at", "fetched_at", "updated_at"} and re.match(r"^\d{4}-\d{2}-\d{2}[T ]", text):
        try:
            stamp = pd.to_datetime(text, utc=True, errors="raise")
            return stamp.strftime("%Y-%m-%d %H:%M UTC")
        except (TypeError, ValueError):
            return text.replace("T", " ")[:19]

    if text[:1] in {"[", "{"}:
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return ", ".join(str(item) for item in parsed if item not in (None, ""))
            if isinstance(parsed, dict):
                return "; ".join(f"{key}: {value}" for key, value in parsed.items())
        except (TypeError, ValueError, json.JSONDecodeError):
            pass
    return text


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_song_metadata(canonical_song_id: int) -> tuple[dict[str, object] | None, pd.DataFrame, bool]:
    """Load one canonical song's normalized metadata and per-source evidence."""
    conn = get_connection()
    tables = {
        row[0]
        for row in conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        ).fetchall()
    }
    if "song_metadata" not in tables:
        return None, pd.DataFrame(), False

    metadata_row = conn.execute(
        "SELECT * FROM song_metadata WHERE canonical_song_id = ?",
        (int(canonical_song_id),),
    ).fetchone()
    metadata = dict(metadata_row) if metadata_row is not None else None

    if "song_metadata_evidence" in tables:
        evidence = pd.read_sql_query(
            """
            SELECT *
            FROM song_metadata_evidence
            WHERE canonical_song_id = ?
            ORDER BY source_name
            """,
            conn,
            params=(int(canonical_song_id),),
        )
    else:
        evidence = pd.DataFrame()

    return metadata, evidence, True


def _metadata_field_table(
    metadata: dict[str, object],
    fields: list[tuple[str, str]],
) -> pd.DataFrame:
    rows = []
    for label, column in fields:
        if column in metadata:
            value = _metadata_display_value(metadata.get(column), column)
            if value != "—":
                rows.append({"Field": label, "Value": value})
    return pd.DataFrame(rows, columns=["Field", "Value"])


def _render_song_metadata_detail(canonical_song_id: int) -> None:
    metadata, evidence, metadata_table_exists = load_song_metadata(canonical_song_id)

    if not metadata_table_exists:
        st.warning(
            "This database does not contain the song_metadata table. "
            "The metadata deployment copy may need to be rebuilt."
        )
        return

    if metadata is None:
        st.info("No metadata record has been created for this canonical song yet.")
    else:
        release_year = _metadata_display_value(metadata.get("release_year"))
        release_date = _metadata_display_value(metadata.get("release_date"), "release_date")
        year_status = _metadata_display_value(metadata.get("year_review_status"))
        lookup_status = _metadata_display_value(metadata.get("lookup_status"))
        genre = _metadata_display_value(metadata.get("genre"))

        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Release year", release_year)
        k2.metric("Release date", release_date)
        k3.metric("Year review", year_status)
        k4.metric("Lookup status", lookup_status)

        st.markdown("#### Release-year evidence")
        release_fields = [
            ("Release year", "release_year"),
            ("Release date", "release_date"),
            ("Review status", "year_review_status"),
            ("Evidence type", "year_evidence_type"),
            ("Evidence summary", "year_evidence_summary"),
            ("Source", "release_year_source"),
            ("Recording identification", "recording_identification_status"),
        ]
        release_table = _metadata_field_table(metadata, release_fields)
        if release_table.empty:
            st.info("No release-year evidence fields are populated for this song.")
        else:
            _display_df(release_table)

        release_source_url = str(metadata.get("release_year_source_url") or "").strip()
        if release_source_url.startswith(("https://", "http://")):
            st.link_button("Open release-year source", release_source_url)

        st.markdown("#### Genre evidence")
        st.caption(
            "Track, release, and artist-level genre evidence are kept separate. "
            "Artist-level tags are not presented as track-level classifications."
        )
        genre_fields = [
            ("Curated genre", "genre"),
            ("Genre list", "genres"),
            ("Genre evidence status", "genre_evidence_status"),
            ("Genre source", "genre_source"),
            ("Track genre", "track_genre"),
            ("Track genres", "track_genres"),
            ("Track genre sources", "track_genre_sources"),
            ("Release genre", "release_genre"),
            ("Release genres", "release_genres"),
            ("Release genre sources", "release_genre_sources"),
            ("Release styles", "release_styles"),
            ("Artist genre", "artist_genre"),
            ("Artist genres", "artist_genres"),
            ("Artist genre sources", "artist_genre_sources"),
        ]
        genre_table = _metadata_field_table(metadata, genre_fields)
        if genre_table.empty:
            st.info("No genre evidence fields are populated for this song.")
        else:
            _display_df(genre_table)

        with st.expander("Recording match and review details"):
            match_fields = [
                ("Lookup status", "lookup_status"),
                ("Metadata source", "metadata_source"),
                ("Sources checked", "metadata_sources_checked"),
                ("Matched title", "matched_title"),
                ("Matched artist", "matched_artist"),
                ("Match score", "match_score"),
                ("Artist-credit status", "artist_credit_status"),
                ("Artist-credit details", "artist_credit_details"),
                ("Full source matches", "source_full_match_count"),
                ("Partial source matches", "source_partial_match_count"),
                ("No-match sources", "source_none_match_count"),
                ("MusicBrainz recording ID", "musicbrainz_recording_id"),
                ("MusicBrainz recording URL", "musicbrainz_recording_url"),
                ("Last fetched", "fetched_at"),
                ("Last updated", "updated_at"),
            ]
            match_table = _metadata_field_table(metadata, match_fields)
            if not match_table.empty:
                _display_df(match_table)
            lookup_note = _metadata_display_value(metadata.get("lookup_note"))
            if lookup_note != "—":
                st.markdown("**Lookup note**")
                st.write(lookup_note)

            recording_url = str(metadata.get("musicbrainz_recording_url") or "").strip()
            if recording_url.startswith(("https://", "http://")):
                st.link_button("Open MusicBrainz recording", recording_url)

    st.markdown("#### Source-by-source evidence")
    if evidence.empty:
        st.info("No individual source-evidence rows are stored for this song.")
        return

    # Keep the always-visible comparison compact. The former all-fields table
    # was too wide for typical browser windows and hid its right-hand columns.
    summary_columns = [
        ("source_name", "Source"),
        ("source_status", "Status"),
        ("matched_title", "Matched title"),
        ("matched_artist", "Matched artist"),
        ("release_year", "Year"),
        ("release_date", "Release date"),
        ("genre", "Genre"),
        ("match_score", "Match score"),
    ]
    evidence_summary = pd.DataFrame()
    for source_column, display_column in summary_columns:
        if source_column in evidence.columns:
            evidence_summary[display_column] = evidence[source_column].map(
                lambda value, field=source_column: _metadata_display_value(value, field)
            )

    # Keep the narrow comparison table readable while retaining the exact
    # provider/source name in each expandable evidence panel below.
    compact_source_names = {
        "Apple iTunes Search API": "Apple iTunes",
    }
    if "Source" in evidence_summary.columns:
        evidence_summary["Source"] = evidence_summary["Source"].replace(compact_source_names)

    summary_config = {
        "Source": st.column_config.TextColumn("Source", width="medium"),
        "Status": st.column_config.TextColumn("Status", width="small"),
        "Matched title": st.column_config.TextColumn("Matched title", width="medium"),
        "Matched artist": st.column_config.TextColumn("Matched artist", width="medium"),
        "Year": st.column_config.TextColumn("Year", width="small"),
        "Release date": st.column_config.TextColumn("Release date", width="small"),
        "Genre": st.column_config.TextColumn("Genre", width="medium"),
        "Match score": st.column_config.TextColumn("Match score", width="small"),
    }
    st.dataframe(
        evidence_summary,
        width="stretch",
        hide_index=True,
        column_config=summary_config,
    )
    st.caption("Expand an individual source below to inspect its full evidence and attribution.")

    detail_fields = [
        ("Collection / release", "collection_name"),
        ("Styles", "styles"),
        ("Candidates checked", "candidate_count"),
        ("Artist-credit match", "artist_match_status"),
        ("Matched credited artists", "matched_credit_artists"),
        ("Missing credited artists", "missing_credit_artists"),
        ("Year evidence type", "year_evidence_type"),
        ("Genre evidence level", "genre_evidence_level"),
        ("Checked at", "checked_at"),
        ("Matching version", "matching_version"),
        ("Raw genre tags", "genre_tags_raw"),
        ("Search terms", "search_terms"),
        ("Source note", "note"),
    ]
    for row in evidence.to_dict(orient="records"):
        source_name = _metadata_display_value(row.get("source_name"))
        source_status = _metadata_display_value(row.get("source_status"))
        with st.expander(f"{source_name} · {source_status}"):
            detail_table = _metadata_field_table(row, detail_fields)
            if detail_table.empty:
                st.info("No additional detail is stored for this source.")
            else:
                _display_df(detail_table)

            source_url = str(row.get("source_url") or "").strip()
            if source_url.startswith(("https://", "http://")):
                st.link_button(f"Open {source_name} source", source_url)


def render_song_metadata_tab() -> None:
    st.subheader("Song metadata")
    st.caption(
        "Browse the enriched metadata attached to a canonical song, including "
        "release-year review, distinct genre evidence levels, recording-match details, "
        "and the underlying source records."
    )
    st.info(
        "Release-year and genre evidence are evaluated separately. Last.fm contributes "
        "genre/tag evidence only; it is not used to assign original release years."
    )

    song_term = st.text_input(
        "Find song or artist",
        placeholder="Type part of a title or artist",
        key="metadata_song_term",
    )
    if not song_term.strip():
        st.info("Enter part of a song title or artist to view its metadata.")
        return

    candidates = canonical_song_matches(song_term)
    if candidates.empty:
        st.info("No canonical songs matched that search.")
        return

    display_options: dict[str, int] = {}
    for row in candidates.itertuples(index=False):
        peak = _safe_int(row.peak)
        peak_label = f"#{peak}" if peak is not None else "—"
        display_label = (
            f"{row.canonical_title} — {row.canonical_artist} | "
            f"peak {peak_label} | {int(row.chart_weeks)} weeks | "
            f"ID {int(row.canonical_song_id)}"
        )
        display_options[display_label] = int(row.canonical_song_id)

    selected_label = st.selectbox(
        "Choose a canonical song",
        list(display_options.keys()),
        key="metadata_song_pick",
    )
    selected_song_id = display_options[selected_label]
    _render_song_metadata_detail(selected_song_id)


def render_song_history_tab() -> None:
    st.subheader("Canonical song history")
    song_term = st.text_input("Find song or artist", placeholder="Type part of a title or artist", key="song_term")
    if song_term.strip():
        candidates = canonical_song_matches(song_term)
        if candidates.empty:
            st.info("No canonical songs matched that search.")
        else:
            display_options = {
                f"{row.canonical_title} — {row.canonical_artist} | peak #{int(row.peak)} | {int(row.chart_weeks)} weeks | {row.first_date} to {row.last_date}": int(row.canonical_song_id)
                for row in candidates.itertuples(index=False)
            }
            selected_label = st.selectbox("Choose a canonical song", list(display_options.keys()))
            selected_song_id = display_options[selected_label]
            history, stats, aliases = canonical_song_history(selected_song_id)
            if stats:
                num1_streak = _top_streak_summary(history, 1)
                top10_streak = _top_streak_summary(history, 10)
                num1_value, num1_subtext = _streak_metric_parts(num1_streak)
                top10_value, top10_subtext = _streak_metric_parts(top10_streak)

                c1, c2, c3, c4, c5, c6, c7 = st.columns([0.7, 0.9, 0.9, 1.15, 1.15, 1.45, 1.55])
                c1.markdown(_metric_html("Peak", f"#{int(stats['peak'])}"), unsafe_allow_html=True)
                c2.markdown(_metric_html("Chart weeks", int(stats["chart_weeks"])), unsafe_allow_html=True)
                c3.markdown(_metric_html("Avg position", f"{float(stats.get('avg_position') or 0):.2f}"), unsafe_allow_html=True)
                c4.markdown(_metric_html("First week", stats["first_date"], value_font="1.05rem"), unsafe_allow_html=True)
                c5.markdown(_metric_html("Last week", stats["last_date"], value_font="1.05rem"), unsafe_allow_html=True)
                c6.markdown(_metric_html("Longest #1 / total", num1_value, num1_subtext, value_font="1.35rem"), unsafe_allow_html=True)
                c7.markdown(_metric_html("Longest Top 10 / total", top10_value, top10_subtext, value_font="1.35rem"), unsafe_allow_html=True)
                full_credit = _escape_streamlit_caption_text(stats['artist'])
                lead_credit = _escape_streamlit_caption_text(stats['lead_artist'])
                featured_credit = _escape_streamlit_caption_text(stats['featured_artist'] or '—')
                st.caption(
                    f"Canonical full credit: {full_credit} | "
                    f"Lead: {lead_credit} | "
                    f"Featured: {featured_credit} | "
                    f"Alias variants: {int(stats['alias_count'])}"
                )

                view = st.radio(
                    "Canonical song view",
                    ["History", "Lifecycle"],
                    horizontal=True,
                    key="canonical_song_history_view",
                )

                if view == "History":
                    chart_df = history.set_index("chart_date")["position"].sort_index()
                    st.line_chart((-chart_df).rename("inverted_position"))
                    st.caption("Line chart uses inverted positions so higher placements plot higher.")
                    st.markdown("**Week-by-week history**")
                    history_display = history.drop(
                        columns=["lead_artist", "featured_artist", "row_count", "source_file"],
                        errors="ignore",
                    )
                    _display_df(history_display)
                    st.markdown("**Alias variants in this canonical song**")
                    _display_df(aliases)
                else:
                    st.caption("Milestone arc for this canonical song: debut, Top 20/10/5, #1, peak, final week, and trajectory type.")
                    render_kpis([("Lifecycle type", _classify_song_lifecycle(history))])
                    st.markdown("**Milestone timeline**")
                    _display_df(_song_lifecycle_table(history))
                    st.markdown("**Position history**")
                    chart_line = history.copy()
                    chart_line["chart_date"] = pd.to_datetime(chart_line["chart_date"])
                    chart_line["position"] = pd.to_numeric(chart_line["position"], errors="coerce")
                    st.line_chart(chart_line.set_index("chart_date")[["position"]], width="stretch")
                    st.markdown("**Full history**")
                    history_display = history.drop(
                        columns=["lead_artist", "featured_artist", "row_count", "source_file"],
                        errors="ignore",
                    )
                    _display_df(history_display)
                    if not aliases.empty:
                        with st.expander("Aliases / source variants"):
                            _display_df(aliases)

                year_end_history = load_year_end_for_canonical_song(selected_song_id)
                _render_year_end_history_table(
                    year_end_history,
                    key_prefix=f"canonical_song_year_end_{selected_song_id}",
                    empty_message="No linked Year-End chart appearances for this canonical song yet.",
                )
    else:
        st.info("Type part of a title or artist to load a canonical song history.")

def render_artist_history_tab() -> None:
    st.subheader("Artist history")
    artist_cols = st.columns([2, 1])
    artist_term = artist_cols[0].text_input("Find artist", placeholder="Type part of an artist name", key="artist_term")
    role_mode = artist_cols[1].selectbox("Browse by", ["Full credit", "Lead artist", "Featured artist"])
    if artist_term.strip():
        candidates = artist_matches(artist_term, role_mode)
        if candidates.empty:
            st.info(f"No {artist_role_config(role_mode)['label']} matches found.")
        else:
            display_options = {
                f"{row.display_artist} | peak #{int(row.peak)} | {int(row.chart_weeks)} weeks | {row.first_date} to {row.last_date}": row.normalized_artist
                for row in candidates.itertuples(index=False)
            }
            selected_label = st.selectbox("Choose an artist", list(display_options.keys()), key="artist_pick")
            selected_artist = display_options[selected_label]
            history, stats, songs = artist_history(selected_artist, role_mode)
            if stats:
                c1, c2, c3, c4, c5 = st.columns([1, 1, 1, 1, 1.5])
                c1.metric("Chart weeks", int(stats["chart_weeks"]))
                c2.metric("Distinct songs", int(stats["distinct_songs"]))
                c3.metric("#1 songs", int(stats.get("num1_songs", 0)))
                c4.metric("Top 10 songs", int(stats.get("top10_songs", 0)))
                span_text = f"{stats['first_date']} to {stats['last_date']}"
                c5.markdown(
                    """
                    <div style="line-height:1.15; padding-top:0.15rem;">
                        <div style="font-size:0.875rem; color:rgba(49,51,63,0.75); margin-bottom:0.35rem;">Span</div>
                        <div style="font-size:1.35rem; font-weight:400; white-space:normal; overflow-wrap:anywhere;">{span_text}</div>
                    </div>
                    """.format(span_text=span_text),
                    unsafe_allow_html=True,
                )
                st.caption(f"Mode: {artist_role_config(role_mode)['label']}")

                view = st.radio(
                    "Artist view",
                    ["History", "Career timeline"],
                    horizontal=True,
                    key="artist_history_view",
                )

                if view == "History":
                    st.markdown("**Song summary**")
                    song_summary_display = songs.rename(columns={"week_hit_peak": "Week Hit Peak"})
                    _display_df(song_summary_display)
                    st.markdown("**Full week-by-week history**")
                    _display_df(history)
                else:
                    st.caption("Milestone view for this artist: first charting week, first Top 20/Top 10/Top 5/#1, signature songs, and yearly activity.")
                    h = history.copy()
                    h["chart_date"] = pd.to_datetime(h["chart_date"])
                    h["position"] = pd.to_numeric(h["position"], errors="coerce")
                    milestones = []
                    for name, subset in [
                        ("First chart appearance", h.head(1)),
                        ("First Top 20", h.loc[h["position"] <= 20].head(1)),
                        ("First Top 10", h.loc[h["position"] <= 10].head(1)),
                        ("First Top 5", h.loc[h["position"] <= 5].head(1)),
                        ("First #1", h.loc[h["position"] == 1].head(1)),
                    ]:
                        if not subset.empty:
                            r = subset.iloc[0]
                            milestones.append({"Milestone": name, "Chart date": _date_string(r["chart_date"]), "Song": r.get("song", ""), "Position": _fmt_rank(r.get("position"))})
                    st.markdown("**Career milestones**")
                    _display_df(pd.DataFrame(milestones))
                    st.markdown("**Signature songs**")
                    _display_df(songs.head(25), ["song", "chart_weeks", "first_date", "last_date", "peak"])
                    yearly = h.groupby(h["chart_date"].dt.year).agg(
                        chart_weeks=("song", "count"),
                        distinct_songs=("song", "nunique"),
                        best_peak=("position", "min"),
                    ).reset_index().rename(columns={"chart_date": "year"})
                    yearly.columns = ["year", "chart_weeks", "distinct_songs", "best_peak"]
                    st.markdown("**Yearly activity**")
                    _display_df(yearly.sort_values("year"))
                    st.markdown("**Full artist history**")
                    _display_df(history)

                year_end_artist = load_year_end_for_artist(selected_artist, role_mode)
                _render_year_end_history_table(
                    year_end_artist,
                    key_prefix=f"artist_year_end_{normalize_search_text(selected_artist)}_{normalize_search_text(role_mode)}",
                    empty_message=f"No linked Year-End chart appearances for this {artist_role_config(role_mode)['label']} yet.",
                )
    else:
        st.info("Type part of an artist name to load an artist history.")

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_num1_gains(limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["chart_date", "title", "artist", "last_week_position", "gain_to_num1", "weeks_on_chart"])
    out = chart.loc[
        chart["position"].eq(1)
        & chart["last_week_position"].notna()
        & (chart["last_week_position"] > 1)
        & ~chart["is_debut"]
        & ~chart["is_reentry"]
    , ["chart_date", "title", "artist", "last_week_position", "weeks_on_chart"]].copy()
    if out.empty:
        return out
    out["gain_to_num1"] = pd.to_numeric(out["last_week_position"], errors="coerce") - 1
    out = out.sort_values(["gain_to_num1", "chart_date", "title"], ascending=[False, False, True]).head(limit)
    return out.rename(columns={
        "chart_date": "Chart date",
        "title": "Song",
        "artist": "Artist",
        "last_week_position": "Last week",
        "gain_to_num1": "Gain to #1",
        "weeks_on_chart": "Weeks",
    })


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_num1_falls(limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["chart_date", "title", "artist", "position", "fall_from_num1", "weeks_on_chart"])
    out = chart.loc[
        chart["last_week_position"].eq(1)
        & chart["position"].notna()
        & (chart["position"] > 1)
        & ~chart["is_debut"]
        & ~chart["is_reentry"]
    , ["chart_date", "title", "artist", "position", "weeks_on_chart"]].copy()
    if out.empty:
        return out
    out["fall_from_num1"] = pd.to_numeric(out["position"], errors="coerce") - 1
    out = out.sort_values(["fall_from_num1", "chart_date", "title"], ascending=[False, False, True]).head(limit)
    return out.rename(columns={
        "chart_date": "Chart date",
        "title": "Song",
        "artist": "Artist",
        "position": "This week",
        "fall_from_num1": "Fall from #1",
        "weeks_on_chart": "Weeks",
    })


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_from_position_to_num1(start_position: int, limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["chart_date", "title", "artist", "weeks_on_chart"])
    out = chart.loc[
        chart["position"].eq(1)
        & chart["last_week_position"].eq(start_position)
        & ~chart["is_debut"]
        & ~chart["is_reentry"]
    , ["chart_date", "title", "artist", "weeks_on_chart"]].copy()
    out = out.sort_values(["chart_date", "title"], ascending=[False, True]).head(limit)
    return out.rename(columns={
        "chart_date": "Chart date",
        "title": "Song",
        "artist": "Artist",
        "weeks_on_chart": "Weeks",
    })


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_from_num1_to_position(target_position: int, limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    display_columns = ["Chart date", "Song", "Artist", "Weeks"]
    if chart.empty:
        return pd.DataFrame(columns=display_columns)
    out = chart.loc[
        chart["last_week_position"].eq(1)
        & chart["position"].eq(target_position)
        & ~chart["is_debut"]
        & ~chart["is_reentry"]
    , ["chart_date", "title", "artist", "weeks_on_chart"]].copy()
    if out.empty:
        return pd.DataFrame(columns=display_columns)
    out = out.sort_values(["chart_date", "title"], ascending=[False, True]).head(limit)
    out = out.rename(columns={
        "chart_date": "Chart date",
        "title": "Song",
        "artist": "Artist",
        "weeks_on_chart": "Weeks",
    })
    return out[display_columns]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_debut_position_to_num1(start_position: int, limit: int = 100) -> pd.DataFrame:
    songs = build_song_summary(load_analytics_base())
    if songs.empty:
        return pd.DataFrame(columns=["Debut date", "Song", "Artist", "Peak date", "#1 weeks", "Chart weeks"])
    out = songs.loc[
        pd.to_numeric(songs.get("debut_position"), errors="coerce").eq(start_position)
        & pd.to_numeric(songs.get("peak_position"), errors="coerce").eq(1)
    , ["first_chart_date", "title", "artist", "peak_date", "num1_weeks", "total_chart_weeks"]].copy()
    if out.empty:
        return pd.DataFrame(columns=["Debut date", "Song", "Artist", "Peak date", "#1 weeks", "Chart weeks"])
    out = out.sort_values(["first_chart_date", "peak_date", "title"], ascending=[False, False, True]).head(limit)
    return out.rename(columns={
        "first_chart_date": "Debut date",
        "title": "Song",
        "artist": "Artist",
        "peak_date": "Peak date",
        "num1_weeks": "#1 weeks",
        "total_chart_weeks": "Chart weeks",
    })

@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_top10_hits(selected_years: tuple[int, ...] | tuple() = (), limit: int = 1000000) -> pd.DataFrame:
    songs = build_song_summary(load_analytics_base())
    if songs.empty:
        return pd.DataFrame(columns=["First Top 10 Week", "Song", "Artist", "Weeks in Top 10", "Peak"])

    songs = songs.loc[pd.to_numeric(songs.get("top10_weeks"), errors="coerce").fillna(0) > 0].copy()
    if songs.empty:
        return pd.DataFrame(columns=["First Top 10 Week", "Song", "Artist", "Weeks in Top 10", "Peak"])

    chart = load_analytics_base()
    top10_rows = chart.loc[chart["position"].le(10), ["song_key", "chart_date"]].copy()
    if top10_rows.empty:
        return pd.DataFrame(columns=["First Top 10 Week", "Song", "Artist", "Weeks in Top 10", "Peak"])

    first_top10 = (
        top10_rows.groupby("song_key", dropna=False)["chart_date"]
        .min()
        .reset_index()
        .rename(columns={"chart_date": "first_top10_week"})
    )
    top10_rows = top10_rows.assign(top10_year=pd.to_datetime(top10_rows["chart_date"]).dt.year)
    top10_by_year = (
        top10_rows
        .groupby(["song_key", "top10_year"], dropna=False)
        .size()
        .reset_index(name="top10_weeks_in_selected_years")
    )

    out = songs.merge(first_top10, on="song_key", how="left")
    if selected_years:
        yrs = sorted({int(y) for y in selected_years})
        selected_top10_rows = top10_rows.loc[top10_rows["top10_year"].isin(yrs)].copy()
        eligible_keys = set(selected_top10_rows["song_key"].tolist())
        out = out.loc[out["song_key"].isin(eligible_keys)].copy()
        if out.empty or selected_top10_rows.empty:
            return pd.DataFrame(columns=["First Top 10 Week", "Song", "Artist", "Weeks in Top 10 in Selected Year(s)", "Weeks in Top 10", "Peak"])
        first_top10_selected = (
            selected_top10_rows.groupby("song_key", dropna=False)["chart_date"]
            .min()
            .reset_index()
            .rename(columns={"chart_date": "first_top10_week_selected"})
        )
        yr_counts = (
            selected_top10_rows.groupby("song_key", dropna=False)
            .size()
            .reset_index(name="top10_weeks_in_selected_years")
        )
        out = out.merge(first_top10_selected, on="song_key", how="left")
        out = out.merge(yr_counts, on="song_key", how="left")
        out["first_top10_week"] = out["first_top10_week_selected"]
        out = out.sort_values(["first_top10_week", "title", "artist"], ascending=[True, True, True]).head(limit)
        out = out.rename(columns={
            "first_top10_week": "First Top 10 Week",
            "title": "Song",
            "artist": "Artist",
            "top10_weeks_in_selected_years": "Weeks in Top 10 in Selected Year(s)",
            "top10_weeks": "Weeks in Top 10",
            "peak_position": "Peak",
        })
        return out[["First Top 10 Week", "Song", "Artist", "Weeks in Top 10 in Selected Year(s)", "Weeks in Top 10", "Peak"]]

    out = out.sort_values(["first_top10_week", "title", "artist"], ascending=[False, True, True]).head(limit)
    out = out.rename(columns={
        "first_top10_week": "First Top 10 Week",
        "title": "Song",
        "artist": "Artist",
        "top10_weeks": "Weeks in Top 10",
        "peak_position": "Peak",
    })
    return out[["First Top 10 Week", "Song", "Artist", "Weeks in Top 10", "Peak"]]


def _consecutive_run_len(dates: list[pd.Timestamp], ordered_dates: list[pd.Timestamp]) -> int:
    if not dates:
        return 0
    idx_map = {d: i for i, d in enumerate(ordered_dates)}
    idxs = sorted(idx_map[d] for d in dates if d in idx_map)
    if not idxs:
        return 0
    best = cur = 1
    for prev, cur_idx in zip(idxs, idxs[1:]):
        if cur_idx == prev + 1:
            cur += 1
        else:
            best = max(best, cur)
            cur = 1
    return max(best, cur)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_num1_runs_by_year() -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["Year", "Song", "Artist", "Consecutive weeks at #1", "Reign dates"])
    num1 = chart.loc[chart["position"].eq(1)].copy()
    if num1.empty:
        return pd.DataFrame(columns=["Year", "Song", "Artist", "Consecutive weeks at #1", "Reign dates"])

    rows: list[dict[str, object]] = []
    for year, year_rows in num1.groupby("year", sort=True):
        year_dates = sorted(chart.loc[chart["year"] == year, "chart_date"].dropna().unique())
        idx_map = {d: i for i, d in enumerate(year_dates)}
        best_len = 0
        best_song = None
        best_artist = None
        best_start = None
        best_end = None

        for _, sg in year_rows.groupby("song_key", sort=False):
            sg = sg.sort_values(["chart_date", "entry_id"]).copy()
            dates = [d for d in sg["chart_date"].tolist() if d in idx_map]
            if not dates:
                continue
            run_start = dates[0]
            run_prev = dates[0]
            cur_len = 1
            cur_best_len = 1
            cur_best_start = dates[0]
            cur_best_end = dates[0]
            for d in dates[1:]:
                if idx_map[d] == idx_map[run_prev] + 1:
                    cur_len += 1
                else:
                    if cur_len > cur_best_len:
                        cur_best_len = cur_len
                        cur_best_start = run_start
                        cur_best_end = run_prev
                    run_start = d
                    cur_len = 1
                run_prev = d
            if cur_len > cur_best_len:
                cur_best_len = cur_len
                cur_best_start = run_start
                cur_best_end = run_prev

            challenger_start = cur_best_start
            if (cur_best_len > best_len) or (cur_best_len == best_len and cur_best_len > 0 and (best_start is None or challenger_start < best_start)):
                best_len = cur_best_len
                best_song = sg["title"].iloc[0]
                best_artist = sg["artist"].iloc[0]
                best_start = cur_best_start
                best_end = cur_best_end

        if best_len > 0:
            reign_dates = str(pd.to_datetime(best_start).date())
            if best_end is not None and best_end != best_start:
                reign_dates = f"{pd.to_datetime(best_start).date()} – {pd.to_datetime(best_end).date()}"
            rows.append({
                "Year": int(year),
                "Song": best_song,
                "Artist": best_artist,
                "Consecutive weeks at #1": int(best_len),
                "Reign dates": reign_dates,
            })

    out = pd.DataFrame(rows)
    if out.empty:
        return out
    return out.sort_values(["Year", "Consecutive weeks at #1", "Song"], ascending=[False, False, True])



def _quick_number_one_artist_credits() -> pd.DataFrame:
    """Artist-credit rows for #1 entries, including lead and featured artists."""
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()

    date_order = (
        chart[["chart_date", "year"]]
        .drop_duplicates()
        .sort_values(["year", "chart_date"])
        .copy()
    )
    date_order["chart_week_number"] = date_order.groupby("year").cumcount() + 1

    num1 = chart.loc[chart["position"].eq(1)].copy()
    if num1.empty:
        return pd.DataFrame()

    num1 = num1.merge(date_order[["chart_date", "chart_week_number"]], on="chart_date", how="left")
    credits = build_artist_credit_rows(num1)
    if credits.empty:
        return pd.DataFrame()

    credits["year"] = pd.to_numeric(credits["year"], errors="coerce").astype("Int64")
    credits["chart_week_number"] = pd.to_numeric(credits["chart_week_number"], errors="coerce").astype("Int64")
    credits = credits.loc[credits["artist_key"].notna() & credits["year"].notna()].copy()
    return credits


def _quick_join_unique(values: pd.Series) -> str:
    vals = [str(v).strip() for v in values.dropna().tolist() if str(v).strip()]
    return " | ".join(dict.fromkeys(vals))


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_artist_num1_year_streaks(song_mode: str = "All #1 songs") -> pd.DataFrame:
    """
    Artists credited on #1 songs in two or more consecutive calendar years.

    song_mode options:
    - "Same song only": keep streaks where at least one #1 song appears in multiple years of the streak.
    - "Different songs only": keep only streaks where every #1 song appears in exactly one year of the streak.
    - anything else: keep all consecutive-year artist #1 streaks.
    """
    credits = _quick_number_one_artist_credits()
    empty_cols = ["Rank", "Artist", "Start Year", "End Year", "Years", "Year Streak", "#1 Weeks During Streak", "#1 Songs"]
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)

    yearly = (
        credits.groupby(["artist_key", "artist", "year"], dropna=True)
        .agg(
            number_one_weeks=("chart_date", "nunique"),
            number_one_songs=("title", _quick_join_unique),
            number_one_song_keys=("song_key", _quick_join_unique),
            first_number_one_date=("chart_date", "min"),
        )
        .reset_index()
        .sort_values(["artist_key", "year", "first_number_one_date"])
    )

    rows: list[dict[str, object]] = []
    for (artist_key, artist), g in yearly.groupby(["artist_key", "artist"], dropna=True, sort=False):
        g = g.sort_values("year").reset_index(drop=True)
        run: list[pd.Series] = [g.iloc[0]]

        for i in range(1, len(g)):
            prev_year = int(run[-1]["year"])
            cur_year = int(g.iloc[i]["year"])
            if cur_year == prev_year + 1:
                run.append(g.iloc[i])
            else:
                if len(run) >= 2 and _quick_artist_num1_year_run_matches_mode(run, song_mode):
                    rows.append(_quick_artist_num1_year_streak_row(str(artist), run))
                run = [g.iloc[i]]

        if len(run) >= 2 and _quick_artist_num1_year_run_matches_mode(run, song_mode):
            rows.append(_quick_artist_num1_year_streak_row(str(artist), run))

    if not rows:
        return pd.DataFrame(columns=empty_cols)

    out = pd.DataFrame(rows)
    out = out.sort_values(["Years", "Start Year", "Artist"], ascending=[False, True, True]).reset_index(drop=True)
    out.insert(0, "Rank", range(1, len(out) + 1))
    return out


def _quick_song_keys_for_year_row(row: pd.Series) -> list[str]:
    raw = str(row.get("number_one_song_keys", "") or "")
    return [part.strip() for part in raw.split(" | ") if part.strip()]


def _quick_artist_num1_year_run_song_counts(run_rows: list[pd.Series]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for row in run_rows:
        # Count whether a song appears in a year, not how many #1 weeks it had within that year.
        for song_key in set(_quick_song_keys_for_year_row(row)):
            counts[song_key] = counts.get(song_key, 0) + 1
    return counts


def _quick_artist_num1_year_run_matches_mode(run_rows: list[pd.Series], song_mode: str) -> bool:
    song_counts = _quick_artist_num1_year_run_song_counts(run_rows)
    if not song_counts:
        return False
    if song_mode == "Same song only":
        return any(count > 1 for count in song_counts.values())
    if song_mode == "Different songs only":
        return all(count == 1 for count in song_counts.values())
    return True


def _quick_artist_num1_year_streak_row(artist: str, run_rows: list[pd.Series]) -> dict[str, object]:
    years = [int(r["year"]) for r in run_rows]
    song_bits = [f"{int(r['year'])}: {r['number_one_songs']}" for r in run_rows]
    return {
        "Artist": artist,
        "Start Year": min(years),
        "End Year": max(years),
        "Years": len(years),
        "Year Streak": f"{min(years)}–{max(years)}",
        "#1 Weeks During Streak": int(sum(int(r["number_one_weeks"]) for r in run_rows)),
        "#1 Songs": "; ".join(song_bits),
    }


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_artist_num1_same_chart_week_streaks() -> pd.DataFrame:
    """Artists credited on #1 songs in the same sequential chart week across consecutive years."""
    credits = _quick_number_one_artist_credits()
    empty_cols = ["Rank", "Artist", "Chart Week #", "Start Year", "End Year", "Years", "Year Streak", "#1 Songs"]
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)

    weekly = (
        credits.groupby(["artist_key", "artist", "year", "chart_week_number"], dropna=True)
        .agg(
            number_one_songs=("title", _quick_join_unique),
            first_number_one_date=("chart_date", "min"),
        )
        .reset_index()
        .sort_values(["artist_key", "chart_week_number", "year", "first_number_one_date"])
    )

    rows: list[dict[str, object]] = []
    for (artist_key, artist, chart_week_number), g in weekly.groupby(["artist_key", "artist", "chart_week_number"], dropna=True, sort=False):
        g = g.sort_values("year").reset_index(drop=True)
        run: list[pd.Series] = [g.iloc[0]]

        for i in range(1, len(g)):
            prev_year = int(run[-1]["year"])
            cur_year = int(g.iloc[i]["year"])
            if cur_year == prev_year + 1:
                run.append(g.iloc[i])
            else:
                if len(run) >= 2:
                    rows.append(_quick_artist_num1_same_week_row(str(artist), int(chart_week_number), run))
                run = [g.iloc[i]]

        if len(run) >= 2:
            rows.append(_quick_artist_num1_same_week_row(str(artist), int(chart_week_number), run))

    if not rows:
        return pd.DataFrame(columns=empty_cols)

    out = pd.DataFrame(rows)
    out = out.sort_values(["Years", "Start Year", "Chart Week #", "Artist"], ascending=[False, True, True, True]).reset_index(drop=True)
    out.insert(0, "Rank", range(1, len(out) + 1))
    return out


def _quick_artist_num1_same_week_row(artist: str, chart_week_number: int, run_rows: list[pd.Series]) -> dict[str, object]:
    years = [int(r["year"]) for r in run_rows]
    song_bits = [f"{int(r['year'])}: {r['number_one_songs']}" for r in run_rows]
    return {
        "Artist": artist,
        "Chart Week #": int(chart_week_number),
        "Start Year": min(years),
        "End Year": max(years),
        "Years": len(years),
        "Year Streak": f"{min(years)}–{max(years)}",
        "#1 Songs": "; ".join(song_bits),
    }


def _quick_mode_value(values: pd.Series) -> str:
    vals = [str(v).strip() for v in values.dropna().tolist() if str(v).strip()]
    if not vals:
        return ""
    return pd.Series(vals).mode().iloc[0]


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_artist_num1_droughts(
    credit_mode: str = "Lead + featured artists",
    song_mode: str = "Different songs only",
    min_drought_weeks: int = 52,
    limit: int = 100,
) -> pd.DataFrame:
    """Longest gaps between #1 appearances by artist-credit row."""
    empty_cols = [
        "Rank",
        "Artist",
        "Drought weeks",
        "Approx. years",
        "From #1 song",
        "From week",
        "To #1 song",
        "To week",
        "Credit type",
    ]
    credits = _quick_number_one_artist_credits()
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)

    if credit_mode == "Lead artists only":
        credits = credits.loc[credits["artist_role_mode"].eq("Lead")].copy()
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)

    credits = credits.loc[credits["artist_key"].notna() & credits["chart_date"].notna() & credits["song_key"].notna()].copy()
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)

    credits["chart_date"] = pd.to_datetime(credits["chart_date"])
    all_chart_dates = sorted(load_analytics_base()["chart_date"].dropna().unique())
    date_index = {d: i for i, d in enumerate(all_chart_dates)}
    credits["chart_index"] = credits["chart_date"].map(date_index)
    credits = credits.loc[credits["chart_index"].notna()].copy()
    if credits.empty:
        return pd.DataFrame(columns=empty_cols)
    credits["chart_index"] = credits["chart_index"].astype(int)

    appearances = (
        credits.groupby(["artist_key", "chart_date", "chart_index", "song_key"], dropna=True)
        .agg(
            Artist=("artist", _quick_mode_value),
            Song=("title", _quick_mode_value),
            Roles=("artist_role_mode", _quick_join_unique),
        )
        .reset_index()
        .sort_values(["artist_key", "chart_index", "Song"])
    )

    rows: list[dict[str, object]] = []
    for artist_key, g in appearances.groupby("artist_key", dropna=True, sort=False):
        g = g.sort_values(["chart_index", "Song"]).reset_index(drop=True)
        if g.empty:
            continue

        first = g.iloc[0].to_dict()
        cur_run = {
            "artist": preferred_artist_display(artist_key, first.get("Artist", "")),
            "song_key": first.get("song_key"),
            "song": first.get("Song", ""),
            "start_date": first.get("chart_date"),
            "end_date": first.get("chart_date"),
            "start_index": int(first.get("chart_index")),
            "end_index": int(first.get("chart_index")),
            "start_roles": first.get("Roles", ""),
            "end_roles": first.get("Roles", ""),
        }
        runs: list[dict[str, object]] = []

        for i in range(1, len(g)):
            rec = g.iloc[i].to_dict()
            rec_idx = int(rec.get("chart_index"))
            rec_song_key = rec.get("song_key")
            # Consecutive weeks at #1 by the same song/artist are one reign.
            if rec_song_key == cur_run["song_key"] and rec_idx == cur_run["end_index"] + 1:
                cur_run["end_date"] = rec.get("chart_date")
                cur_run["end_index"] = rec_idx
                cur_run["end_roles"] = rec.get("Roles", cur_run["end_roles"])
            else:
                runs.append(cur_run)
                cur_run = {
                    "artist": preferred_artist_display(artist_key, rec.get("Artist", "")),
                    "song_key": rec_song_key,
                    "song": rec.get("Song", ""),
                    "start_date": rec.get("chart_date"),
                    "end_date": rec.get("chart_date"),
                    "start_index": rec_idx,
                    "end_index": rec_idx,
                    "start_roles": rec.get("Roles", ""),
                    "end_roles": rec.get("Roles", ""),
                }
        runs.append(cur_run)

        for prev_run, next_run in zip(runs, runs[1:]):
            if song_mode == "Different songs only" and prev_run["song_key"] == next_run["song_key"]:
                continue
            drought_weeks = int(next_run["start_index"] - prev_run["end_index"])
            if drought_weeks < int(min_drought_weeks):
                continue
            rows.append({
                "Artist": prev_run["artist"],
                "Drought weeks": drought_weeks,
                "Approx. years": round(drought_weeks / 52.0, 1),
                "From #1 song": prev_run["song"],
                "From week": pd.to_datetime(prev_run["end_date"]).strftime("%Y-%m-%d"),
                "To #1 song": next_run["song"],
                "To week": pd.to_datetime(next_run["start_date"]).strftime("%Y-%m-%d"),
                "Credit type": f"{prev_run['end_roles']} → {next_run['start_roles']}",
            })

    if not rows:
        return pd.DataFrame(columns=empty_cols)

    out = pd.DataFrame(rows)
    out = out.sort_values(["Drought weeks", "To week", "Artist"], ascending=[False, False, True]).head(int(limit)).reset_index(drop=True)
    out.insert(0, "Rank", range(1, len(out) + 1))
    return out


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_artist_exclusive_top25(limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame(columns=["Chart date", "Artist", "Exclusive tier", "Songs"])
    top5 = chart.loc[chart["position"].between(1, 5)].copy()
    if top5.empty:
        return pd.DataFrame(columns=["Chart date", "Artist", "Exclusive tier", "Songs"])

    rows: list[dict[str, object]] = []
    for chart_date, g in top5.groupby("chart_date", sort=True):
        g = g.copy()
        pos_to_keys: dict[int, set[str]] = {}
        pos_to_title: dict[int, str] = {}
        artist_display_by_key: dict[str, str] = {}
        for _, row in g.iterrows():
            pos = _safe_int(row.get("position"))
            if pos is None or pos < 1 or pos > 5:
                continue
            pairs = _split_credit_people(row.get("normalized_lead_artist"), row.get("lead_artist"))
            pairs.extend(_split_credit_people(row.get("normalized_featured_artist"), row.get("featured_artist")))
            entry_keys: set[str] = set()
            for raw_key, raw_display in pairs:
                if not raw_key:
                    continue
                key = normalize_search_text(raw_key)
                if not key:
                    continue
                entry_keys.add(key)
                artist_display_by_key.setdefault(key, preferred_artist_display(key, raw_display or key))
            pos_to_keys[pos] = entry_keys
            pos_to_title[pos] = str(row.get("title", "") or "")

        exclusive_tier = None
        exclusive_artists: set[str] = set()
        for tier in (5, 4, 3, 2):
            required_positions = list(range(1, tier + 1))
            if sorted(pos for pos in required_positions if pos in pos_to_keys) != required_positions:
                continue
            common_keys: set[str] | None = None
            valid = True
            for pos in required_positions:
                entry_keys = pos_to_keys.get(pos, set())
                if not entry_keys:
                    valid = False
                    break
                common_keys = entry_keys if common_keys is None else (common_keys & entry_keys)
                if not common_keys:
                    valid = False
                    break
            if valid and common_keys:
                exclusive_tier = tier
                exclusive_artists = common_keys
                break

        if exclusive_tier is None or not exclusive_artists:
            continue

        songs = [f"#{pos} {pos_to_title.get(pos, '')}" for pos in range(1, exclusive_tier + 1)]
        for artist_key in sorted(exclusive_artists):
            rows.append({
                "Chart date": str(pd.to_datetime(chart_date).date()),
                "Artist": preferred_artist_display(artist_key, artist_display_by_key.get(artist_key, artist_key)),
                "Exclusive tier": f"Top {exclusive_tier}",
                "Songs": " | ".join(songs),
            })

    out = pd.DataFrame(rows)
    if out.empty:
        return out
    tier_order = {"Top 5": 5, "Top 4": 4, "Top 3": 3, "Top 2": 2}
    out["__tier_order"] = out["Exclusive tier"].map(tier_order).fillna(0)
    out = out.sort_values(["__tier_order", "Chart date", "Artist"], ascending=[False, False, True]).drop(columns=["__tier_order"])
    return out.head(limit)



# -----------------------------------------------------------------------------
# New historian/workflow sections: recap, QA, lifecycle, career timeline,
# forecast scorecard, and head-to-head rivalries.
# -----------------------------------------------------------------------------


def _date_string(value: object) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "—"
    try:
        return pd.to_datetime(value).strftime("%Y-%m-%d")
    except Exception:
        return str(value)


def _song_artist_label_from_row(row: pd.Series | dict[str, object], song_col: str = "song", artist_col: str = "artist") -> str:
    getter = row.get if hasattr(row, "get") else lambda k, d=None: d
    song = str(getter(song_col, "") or getter("title", "") or "").strip()
    artist = str(getter(artist_col, "") or "").strip()
    if song and artist:
        return f"{song} — {artist}"
    return song or artist or "—"


def _chart_date_selectbox(label: str, key: str, default_latest: bool = True) -> str | None:
    dates = load_chart_dates()
    if not dates:
        st.info("No chart dates are available.")
        return None
    return st.selectbox(label, dates, index=0 if default_latest else len(dates) - 1, key=key)


def _previous_chart_for_date(chart_date: str) -> tuple[str | None, pd.DataFrame]:
    dates = sorted(load_chart_dates())
    prior = [d for d in dates if d < chart_date]
    if not prior:
        return None, pd.DataFrame()
    prev_date = prior[-1]
    prev_df, _ = load_chart(prev_date)
    return prev_date, prev_df


def _build_chart_recap_text(chart_date: str, df: pd.DataFrame, previous_df: pd.DataFrame) -> str:
    if df.empty:
        return "No chart rows are available for this date."

    top = df.sort_values("position").iloc[0]
    prev_no1 = ""
    if previous_df is not None and not previous_df.empty:
        prev_top = previous_df.sort_values("position").iloc[0]
        prev_no1 = _song_artist_label_from_row(prev_top)
    no1_label = _song_artist_label_from_row(top)
    last_week = _safe_int(top.get("last_week_position"))
    no1_move = f" moves #{last_week} → #1" if last_week and last_week != 1 else " holds at #1" if last_week == 1 else " is #1"

    movers = df.loc[df.get("movement", pd.Series(index=df.index, dtype="float64")).notna()].copy()
    climbers = movers.loc[movers["movement"] > 0].sort_values(["movement", "position"], ascending=[False, True]) if not movers.empty else pd.DataFrame()
    fallers = movers.loc[movers["movement"] < 0].sort_values(["movement", "position"], ascending=[True, True]) if not movers.empty else pd.DataFrame()
    debuts = df.loc[_marker_contains(df, "DEBUT")].sort_values("position")
    reentries = df.loc[_marker_contains(df, "RE-ENTRY")].sort_values("position")
    top10_arrivals = df.loc[(pd.to_numeric(df.get("last_week_position"), errors="coerce") > 10) & (pd.to_numeric(df.get("position"), errors="coerce") <= 10)].sort_values("position")
    veterans = df.sort_values("weeks_on_chart", ascending=False).head(3) if "weeks_on_chart" in df.columns else pd.DataFrame()

    def labels(table: pd.DataFrame, n: int = 3) -> str:
        if table.empty:
            return "none"
        return "; ".join(_song_artist_label_from_row(r) for _, r in table.head(n).iterrows())

    if prev_no1 and prev_no1 != no1_label:
        p1 = f"This week's Torrey's Corner Top 40 ({chart_date}) gets a new #1 as {no1_label}{no1_move}. Last week's leader was {prev_no1}, so the top slot changes hands this week."
    else:
        p1 = f"This week's Torrey's Corner Top 40 ({chart_date}) is led by {no1_label}, which{no1_move}."

    if not climbers.empty:
        climber = climbers.iloc[0]
        climber_text = f"The biggest upward move belongs to {_song_artist_label_from_row(climber)}, climbing {_format_movement(climber.get('movement'))} spots."
    else:
        climber_text = "There were no ranked upward moves among returning songs."
    if not fallers.empty:
        faller = fallers.iloc[0]
        faller_text = f"The sharpest decline is {_song_artist_label_from_row(faller)}, falling {_format_movement(faller.get('movement'))} spots."
    else:
        faller_text = "There were no ranked declines among returning songs."
    p2 = f"Movement is headlined by the returning songs: {climber_text} {faller_text} Top 10 movement includes {labels(top10_arrivals)}."

    p3 = f"Fresh activity includes {len(debuts)} debut(s) and {len(reentries)} re-entry/re-entries. The top debut group is {labels(debuts)}, while the re-entry list is {labels(reentries)}. The chart veterans worth watching are {labels(veterans)}, giving the week a mix of new arrivals, return traffic, and long-running holdovers."
    return "\n\n".join([p1, p2, p3])


def render_chart_recap_tab() -> None:
    st.subheader("Chart Recap Generator")
    st.caption("Creates a copy-ready weekly summary draft from the selected chart week.")
    selected_date = _chart_date_selectbox("Chart week", "chart_recap_date")
    if not selected_date:
        return
    df, meta = load_chart(selected_date)
    prev_date, prev_df = _previous_chart_for_date(selected_date)
    if df.empty:
        st.info("No chart rows are available for this week.")
        return
    summary = _week_browser_summary(df, prev_df)
    render_kpis([
        ("#1", summary["number_one"]),
        ("Top debut", summary["top_debut"]),
        ("Biggest climber", summary["biggest_climber"]),
        ("Debuts", summary["debuts"]),
        ("Re-entries", summary["reentries"]),
        ("Dropouts", summary["dropouts"]),
    ])
    if prev_date:
        st.caption(f"Previous chart used for dropout comparison: {prev_date}")
    recap = _build_chart_recap_text(selected_date, df, prev_df)

    # Use a date-specific widget key so Streamlit does not preserve an old/blank
    # text-area value when the user switches chart weeks. With a fixed key,
    # Streamlit session state can ignore the newly generated default text.
    st.text_area(
        "Generated recap draft",
        recap,
        height=260,
        key=f"chart_recap_text_{selected_date}",
    )

    with st.expander("Show source chart rows"):
        _display_df(_week_browser_display_table(df))


def _db_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    try:
        return {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    except Exception:
        return set()


def _db_has_table(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    return row is not None


def _query_df(conn: sqlite3.Connection, sql: str, params: tuple[object, ...] = ()) -> pd.DataFrame:
    try:
        return pd.read_sql_query(sql, conn, params=params)
    except Exception as exc:
        return pd.DataFrame({"error": [str(exc)]})


def render_data_health_tab() -> None:
    st.subheader("Data Health / Import QA")
    st.caption("Sanity checks for imports, canonical IDs, markers, chart-week row counts, and duplicate-looking records.")
    conn = get_connection()
    top_n = st.slider("Rows per check", 10, 500, 100, 10, key="data_health_rows")

    checks: list[tuple[str, str, pd.DataFrame]] = []
    checks.append((
        "Chart weeks with row count not equal to 40",
        "Useful after imports; every weekly chart should normally have exactly 40 rows.",
        _query_df(conn, """
            SELECT cw.chart_date, COUNT(e.entry_id) AS entry_rows, cw.row_count, cw.source_file
            FROM chart_week cw
            LEFT JOIN entry e ON e.chart_week_id = cw.chart_week_id
            GROUP BY cw.chart_week_id, cw.chart_date, cw.row_count, cw.source_file
            HAVING COUNT(e.entry_id) <> 40 OR COALESCE(cw.row_count, 40) <> 40
            ORDER BY cw.chart_date DESC
            LIMIT ?
        """, (top_n,)),
    ))
    checks.append((
        "Entries missing canonical_song_id",
        "These usually appear right after import before the artist-role/canonical assignment script is run.",
        _query_df(conn, """
            SELECT cw.chart_date, e.position, e.song_title_display AS song, e.full_artist_display AS artist, e.derived_marker
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.canonical_song_id IS NULL
            ORDER BY cw.chart_date DESC, e.position
            LIMIT ?
        """, (top_n,)),
    ))
    checks.append((
        "Duplicate chart dates",
        "Flags cases where more than one chart_week row has the same chart_date.",
        _query_df(conn, """
            SELECT chart_date, COUNT(*) AS chart_week_rows, GROUP_CONCAT(chart_week_id) AS chart_week_ids
            FROM chart_week
            GROUP BY chart_date
            HAVING COUNT(*) > 1
            ORDER BY chart_date DESC
            LIMIT ?
        """, (top_n,)),
    ))
    checks.append((
        "Duplicate positions within a chart week",
        "A chart week should not have two entries with the same position.",
        _query_df(conn, """
            SELECT cw.chart_date, e.position, COUNT(*) AS entries_at_position,
                   GROUP_CONCAT(e.song_title_display || ' — ' || e.full_artist_display, ' | ') AS entries
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            GROUP BY cw.chart_week_id, cw.chart_date, e.position
            HAVING COUNT(*) > 1
            ORDER BY cw.chart_date DESC, e.position
            LIMIT ?
        """, (top_n,)),
    ))
    checks.append((
        "Invalid chart positions",
        "Flags positions outside the expected 1–40 range.",
        _query_df(conn, """
            SELECT cw.chart_date, e.position, e.song_title_display AS song, e.full_artist_display AS artist
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE e.position < 1 OR e.position > 40 OR e.position IS NULL
            ORDER BY cw.chart_date DESC, e.position
            LIMIT ?
        """, (top_n,)),
    ))
    checks.append((
        "Rows marked as both debut and re-entry",
        "Derived debut/re-entry flags should be mutually exclusive.",
        _query_df(conn, """
            SELECT cw.chart_date, e.position, e.song_title_display AS song, e.full_artist_display AS artist,
                   e.derived_marker, e.derived_is_debut, e.derived_is_reentry
            FROM entry e
            JOIN chart_week cw ON cw.chart_week_id = e.chart_week_id
            WHERE COALESCE(e.derived_is_debut, 0) = 1 AND COALESCE(e.derived_is_reentry, 0) = 1
            ORDER BY cw.chart_date DESC, e.position
            LIMIT ?
        """, (top_n,)),
    ))
    if _db_has_table(conn, "canonical_song"):
        checks.append((
            "Canonical songs with zero attached entries",
            "Usually harmless after editing, but worth reviewing if the count grows.",
            _query_df(conn, """
                SELECT cs.canonical_song_id, cs.canonical_title AS song,
                       COALESCE(cs.canonical_full_artist, cs.canonical_artist) AS artist
                FROM canonical_song cs
                LEFT JOIN entry e ON e.canonical_song_id = cs.canonical_song_id
                GROUP BY cs.canonical_song_id, cs.canonical_title, cs.canonical_artist, cs.canonical_full_artist
                HAVING COUNT(e.entry_id) = 0
                ORDER BY cs.canonical_song_id DESC
                LIMIT ?
            """, (top_n,)),
        ))
        checks.append((
            "Possible duplicate canonical songs by normalized title + artist",
            "These are candidates for manual merge review, not automatic errors.",
            _query_df(conn, """
                SELECT LOWER(TRIM(canonical_title)) AS title_key,
                       LOWER(TRIM(COALESCE(canonical_full_artist, canonical_artist))) AS artist_key,
                       COUNT(*) AS canonical_rows,
                       GROUP_CONCAT(canonical_song_id) AS canonical_song_ids,
                       GROUP_CONCAT(canonical_title || ' — ' || COALESCE(canonical_full_artist, canonical_artist), ' | ') AS labels
                FROM canonical_song
                GROUP BY title_key, artist_key
                HAVING COUNT(*) > 1
                ORDER BY canonical_rows DESC, title_key
                LIMIT ?
            """, (top_n,)),
        ))

    overview_rows = []
    for title, _, df in checks:
        issue_count = 0 if df.empty else len(df)
        if "error" in df.columns:
            status = "Check error"
        elif issue_count == 0:
            status = "OK"
        else:
            status = f"Review {issue_count:,} row(s)"
        overview_rows.append({"Check": title, "Status": status})
    st.markdown("**QA summary**")
    _display_df(pd.DataFrame(overview_rows))

    for title, help_text, df in checks:
        with st.expander(title, expanded=not df.empty and "error" not in df.columns):
            st.caption(help_text)
            if df.empty:
                st.success("No issues found.")
            else:
                _display_df(df)


def _song_lifecycle_table(history: pd.DataFrame) -> pd.DataFrame:
    if history.empty:
        return pd.DataFrame()
    h = history.copy()
    h["chart_date"] = pd.to_datetime(h["chart_date"])
    h["position"] = pd.to_numeric(h["position"], errors="coerce")
    milestones: list[dict[str, object]] = []
    checks = [
        ("Debut", h.head(1)),
        ("First Top 20", h.loc[h["position"] <= 20].head(1)),
        ("First Top 10", h.loc[h["position"] <= 10].head(1)),
        ("First Top 5", h.loc[h["position"] <= 5].head(1)),
        ("First #1", h.loc[h["position"] == 1].head(1)),
    ]
    peak_pos = h["position"].min()
    checks.append(("Peak", h.loc[h["position"] == peak_pos].head(1)))
    checks.append(("Final chart week", h.tail(1)))
    for name, rows in checks:
        if rows.empty:
            continue
        r = rows.iloc[0]
        milestones.append({
            "Milestone": name,
            "Chart date": _date_string(r.get("chart_date")),
            "Position": _fmt_rank(r.get("position")),
            "Last Week": _fmt_rank(r.get("last_week_position")),
            "Weeks on chart": _safe_int(r.get("weeks_on_chart")) or "—",
            "Marker": r.get("derived_marker", ""),
        })
    return pd.DataFrame(milestones)


def _classify_song_lifecycle(history: pd.DataFrame) -> str:
    if history.empty:
        return "Unknown"
    h = history.copy()
    h["position"] = pd.to_numeric(h["position"], errors="coerce")
    weeks = len(h)
    peak = int(h["position"].min())
    weeks_to_peak = int(h["position"].idxmin()) if h.index.is_monotonic_increasing else int(h.reset_index(drop=True)["position"].idxmin())
    reentries = int(_marker_contains(h, "RE-ENTRY").sum())
    if peak == 1 and weeks >= 20:
        return "Blockbuster / long-running #1"
    if weeks_to_peak >= 8 and peak <= 10:
        return "Slow-burn climber"
    if weeks <= 4 and peak <= 10:
        return "Flash hit"
    if reentries > 0:
        return "Comeback / re-entry runner"
    if weeks >= 20:
        return "Long-runner"
    return "Standard chart run"


def render_song_lifecycle_tab() -> None:
    st.subheader("Song Lifecycle")
    st.caption("Turns a canonical song history into a milestone arc: debut, Top 20/10/5, #1, peak, final week, and trajectory type.")
    term = st.text_input("Find a song", key="song_lifecycle_search", placeholder="Search title or artist")
    if not term.strip():
        st.info("Search for a canonical song to view its lifecycle.")
        return
    matches = canonical_song_matches(term, 200)
    if matches.empty:
        st.warning("No canonical songs matched that search.")
        return
    matches["label"] = matches.apply(lambda r: f"{r['canonical_title']} — {r['canonical_artist']} ({int(r['chart_weeks'] or 0)} weeks, peak #{int(r['peak']) if pd.notna(r['peak']) else '—'})", axis=1)
    choice = st.selectbox("Canonical song", matches["label"].tolist(), key="song_lifecycle_choice")
    song_id = int(matches.loc[matches["label"] == choice, "canonical_song_id"].iloc[0])
    history, stats, aliases = canonical_song_history(song_id)
    if history.empty or stats is None:
        st.info("No history rows are attached to this canonical song.")
        return
    render_kpis([
        ("Peak", _fmt_rank(stats.get("peak"))),
        ("Chart weeks", stats.get("chart_weeks", "—")),
        ("Avg position", f"{float(stats.get('avg_position') or 0):.2f}"),
        ("First week", stats.get("first_date", "—")),
        ("Last week", stats.get("last_date", "—")),
        ("Lifecycle type", _classify_song_lifecycle(history)),
    ])
    st.markdown("**Milestone timeline**")
    _display_df(_song_lifecycle_table(history))
    st.markdown("**Position history**")
    chart_line = history.copy()
    chart_line["chart_date"] = pd.to_datetime(chart_line["chart_date"])
    chart_line["position"] = pd.to_numeric(chart_line["position"], errors="coerce")
    st.line_chart(chart_line.set_index("chart_date")[["position"]], width="stretch")
    st.markdown("**Full history**")
    _display_df(history)
    if not aliases.empty:
        with st.expander("Aliases / source variants"):
            _display_df(aliases)


def render_artist_career_timeline_tab() -> None:
    st.subheader("Artist Career Timeline")
    st.caption("Milestone view for an artist: first charting week, first Top 10/Top 5/#1, signature songs, yearly activity, and gaps.")
    role_mode = st.radio("Credit mode", ["Full credit", "Lead artist", "Featured artist"], horizontal=True, key="artist_career_role")
    term = st.text_input("Find an artist", key="artist_career_search", placeholder="Search artist name")
    if not term.strip():
        st.info("Search for an artist to view their career timeline.")
        return
    matches = artist_matches(term, role_mode, 200)
    if matches.empty:
        st.warning("No artists matched that search.")
        return
    matches["label"] = matches.apply(lambda r: f"{r['display_artist']} ({int(r['chart_weeks'] or 0)} weeks, peak #{int(r['peak']) if pd.notna(r['peak']) else '—'})", axis=1)
    choice = st.selectbox("Artist", matches["label"].tolist(), key="artist_career_choice")
    artist_key = str(matches.loc[matches["label"] == choice, "normalized_artist"].iloc[0])
    history, stats, songs = artist_history(artist_key, role_mode)
    if history.empty or stats is None:
        st.info("No chart history is available for this artist under the selected credit mode.")
        return
    h = history.copy()
    h["chart_date"] = pd.to_datetime(h["chart_date"])
    h["position"] = pd.to_numeric(h["position"], errors="coerce")
    milestones = []
    for name, subset in [
        ("First chart appearance", h.head(1)),
        ("First Top 20", h.loc[h["position"] <= 20].head(1)),
        ("First Top 10", h.loc[h["position"] <= 10].head(1)),
        ("First Top 5", h.loc[h["position"] <= 5].head(1)),
        ("First #1", h.loc[h["position"] == 1].head(1)),
    ]:
        if not subset.empty:
            r = subset.iloc[0]
            milestones.append({"Milestone": name, "Chart date": _date_string(r["chart_date"]), "Song": r.get("song", ""), "Position": _fmt_rank(r.get("position"))})
    render_kpis([
        ("Chart weeks", stats.get("chart_weeks", "—")),
        ("Distinct songs", stats.get("distinct_songs", "—")),
        ("Peak", _fmt_rank(stats.get("peak"))),
        ("First week", stats.get("first_date", "—")),
        ("Last week", stats.get("last_date", "—")),
    ])
    st.markdown("**Career milestones**")
    _display_df(pd.DataFrame(milestones))
    st.markdown("**Signature songs**")
    _display_df(songs.head(25), ["song", "chart_weeks", "first_date", "last_date", "peak"])
    yearly = h.groupby(h["chart_date"].dt.year).agg(
        chart_weeks=("song", "count"),  # one deduped history row per actual chart appearance
        distinct_songs=("song", "nunique"),
        best_peak=("position", "min"),
    ).reset_index().rename(columns={"chart_date": "year"})
    yearly.columns = ["year", "chart_weeks", "distinct_songs", "best_peak"]
    st.markdown("**Yearly activity**")
    _display_df(yearly.sort_values("year"))
    st.markdown("**Full artist history**")
    _display_df(history)


def _forecast_backtest_rows(limit_weeks: int, max_neighbors: int) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    chart = _add_num1_reign_features(chart)
    dates = sorted(pd.to_datetime(chart.loc[chart["next_chart_date"].notna(), "chart_date"].dropna().unique()))
    if not dates:
        return pd.DataFrame()
    dates = dates[-limit_weeks:]
    rows: list[pd.DataFrame] = []
    for d in dates:
        forecast, _ = _forecast_for_chart_date(chart, d, max_neighbors=max_neighbors)
        if forecast.empty:
            continue
        actual = chart.loc[chart["chart_date"] == d, ["title", "artist", "position", "next_position", "dropped_out_next_week"]].copy()
        comp = forecast.merge(actual, on=["title", "artist", "position"], how="left")
        comp["backtest_chart_date"] = d
        rows.append(comp)
    if not rows:
        return pd.DataFrame()
    out = pd.concat(rows, ignore_index=True)
    out["rank_error"] = (pd.to_numeric(out["expected_next_position"], errors="coerce") - pd.to_numeric(out["next_position"], errors="coerce")).abs()
    out["predicted_top10"] = pd.to_numeric(out["top10_probability"], errors="coerce") >= 0.5
    out["actual_top10"] = pd.to_numeric(out["next_position"], errors="coerce") <= 10
    out["predicted_dropout"] = pd.to_numeric(out["dropout_risk"], errors="coerce") >= 0.5
    out["actual_dropout"] = out["dropped_out_next_week"].fillna(False).astype(bool)
    return out


def render_forecast_scorecard_tab() -> None:
    st.subheader("Forecast Lab Scorecard")
    st.caption("Backtests the historical-neighbor Forecast Lab across recent historical weeks with known next-week outcomes.")
    cols = st.columns(2)
    weeks = cols[0].slider("Historical weeks to test", 5, 300, 20, 5, key="forecast_scorecard_weeks")
    max_neighbors = cols[1].slider("Similar cases per song", 25, 250, 100, 25, key="forecast_scorecard_neighbors")
    if not st.checkbox("Run scorecard", value=False, key="forecast_scorecard_run"):
        st.info("Turn on the checkbox to run the backtest. This is intentionally gated because it loops through multiple forecast weeks.")
        return
    scored = _forecast_backtest_rows(weeks, max_neighbors)
    if scored.empty:
        st.info("No backtest rows were available.")
        return
    present = scored.loc[scored["next_position"].notna()].copy()
    avg_rank_error = present["rank_error"].mean() if not present.empty else float("nan")
    top10_accuracy = (scored["predicted_top10"] == scored["actual_top10"]).mean()
    dropout_accuracy = (scored["predicted_dropout"] == scored["actual_dropout"]).mean()
    num1_hits = []
    for d, g in scored.groupby("backtest_chart_date"):
        pred = g.sort_values("projected_rank").head(1)
        actual = g.loc[g["next_position"] == 1].head(1)
        if not pred.empty and not actual.empty:
            num1_hits.append(str(pred.iloc[0]["title"]) == str(actual.iloc[0]["title"]))
    render_kpis([
        ("Rows tested", f"{len(scored):,}"),
        ("Avg rank error", f"{avg_rank_error:.2f}" if pd.notna(avg_rank_error) else "—"),
        ("Top 10 accuracy", f"{top10_accuracy * 100:.1f}%"),
        ("Dropout accuracy", f"{dropout_accuracy * 100:.1f}%"),
        ("#1 exact hit rate", f"{(sum(num1_hits) / len(num1_hits) * 100):.1f}%" if num1_hits else "—"),
    ])
    by_week = scored.groupby("backtest_chart_date").agg(
        rows=("title", "count"),
        avg_rank_error=("rank_error", "mean"),
        top10_accuracy=("predicted_top10", lambda s: float((s == scored.loc[s.index, "actual_top10"]).mean())),
        dropout_accuracy=("predicted_dropout", lambda s: float((s == scored.loc[s.index, "actual_dropout"]).mean())),
    ).reset_index()
    st.markdown("**Week-by-week scorecard**")
    _display_df(by_week.sort_values("backtest_chart_date", ascending=False))
    st.markdown("**Largest rank misses**")
    _display_df(
        _format_probability_columns(scored.sort_values("rank_error", ascending=False).head(50)),
        ["backtest_chart_date", "title", "artist", "position", "projected_rank", "expected_next_position", "next_position", "rank_error", "dropout_risk", "top10_probability"],
    )


def _battle_summary(a: pd.DataFrame, b: pd.DataFrame, a_name: str, b_name: str) -> tuple[pd.DataFrame, list[tuple[str, object]]]:
    if a.empty or b.empty:
        return pd.DataFrame(), []
    aa = a.copy()
    bb = b.copy()
    aa["chart_date"] = pd.to_datetime(aa["chart_date"])
    bb["chart_date"] = pd.to_datetime(bb["chart_date"])
    aa["position"] = pd.to_numeric(aa["position"], errors="coerce")
    bb["position"] = pd.to_numeric(bb["position"], errors="coerce")
    aa = aa.sort_values(["chart_date", "position"]).drop_duplicates("chart_date")[["chart_date", "position", "song"]].rename(columns={"position": f"{a_name} position", "song": f"{a_name} song"})
    bb = bb.sort_values(["chart_date", "position"]).drop_duplicates("chart_date")[["chart_date", "position", "song"]].rename(columns={"position": f"{b_name} position", "song": f"{b_name} song"})
    both = aa.merge(bb, on="chart_date", how="inner")
    if both.empty:
        metrics = [
            (f"{a_name} chart weeks", len(a)),
            (f"{b_name} chart weeks", len(b)),
            ("Same-week battles", 0),
        ]
        return both, metrics
    both["winner"] = both.apply(lambda r: a_name if r[f"{a_name} position"] < r[f"{b_name} position"] else b_name if r[f"{b_name} position"] < r[f"{a_name} position"] else "Tie", axis=1)
    both["rank_gap"] = (both[f"{a_name} position"] - both[f"{b_name} position"]).abs()
    metrics = [
        (f"{a_name} chart weeks", len(a)),
        (f"{b_name} chart weeks", len(b)),
        ("Same-week battles", len(both)),
        (f"{a_name} wins", int((both["winner"] == a_name).sum())),
        (f"{b_name} wins", int((both["winner"] == b_name).sum())),
        ("Ties", int((both["winner"] == "Tie").sum())),
    ]
    return both.sort_values("chart_date", ascending=False), metrics


def render_rivalries_tab() -> None:
    st.subheader("Rivalries / Head-to-Head")
    st.caption("Compare two songs or two artists on chart weeks, peaks, #1 weeks, and same-week battles.")
    mode = st.radio("Comparison type", ["Songs", "Artists"], horizontal=True, key="rivalry_mode")
    if mode == "Songs":
        c1, c2 = st.columns(2)
        term_a = c1.text_input("Song/artist A search", key="rival_song_a")
        term_b = c2.text_input("Song/artist B search", key="rival_song_b")
        if not term_a.strip() or not term_b.strip():
            st.info("Search and select two canonical songs.")
            return
        ma = canonical_song_matches(term_a, 100)
        mb = canonical_song_matches(term_b, 100)
        if ma.empty or mb.empty:
            st.warning("One of the searches returned no canonical song matches.")
            return
        ma["label"] = ma.apply(lambda r: f"{r['canonical_title']} — {r['canonical_artist']}", axis=1)
        mb["label"] = mb.apply(lambda r: f"{r['canonical_title']} — {r['canonical_artist']}", axis=1)
        la = c1.selectbox("Song A", ma["label"].tolist(), key="rival_song_a_choice")
        lb = c2.selectbox("Song B", mb["label"].tolist(), key="rival_song_b_choice")
        ha, sa, _ = canonical_song_history(int(ma.loc[ma["label"] == la, "canonical_song_id"].iloc[0]))
        hb, sb, _ = canonical_song_history(int(mb.loc[mb["label"] == lb, "canonical_song_id"].iloc[0]))
        a_name = str(sa.get("song", la)) if sa else la
        b_name = str(sb.get("song", lb)) if sb else lb
    else:
        c1, c2 = st.columns(2)
        role_mode = st.radio("Credit mode", ["Full credit", "Lead artist", "Featured artist"], horizontal=True, key="rival_artist_role")
        term_a = c1.text_input("Artist A search", key="rival_artist_a")
        term_b = c2.text_input("Artist B search", key="rival_artist_b")
        if not term_a.strip() or not term_b.strip():
            st.info("Search and select two artists.")
            return
        ma = artist_matches(term_a, role_mode, 100)
        mb = artist_matches(term_b, role_mode, 100)
        if ma.empty or mb.empty:
            st.warning("One of the searches returned no artist matches.")
            return
        ma["label"] = ma["display_artist"]
        mb["label"] = mb["display_artist"]
        la = c1.selectbox("Artist A", ma["label"].tolist(), key="rival_artist_a_choice")
        lb = c2.selectbox("Artist B", mb["label"].tolist(), key="rival_artist_b_choice")
        ha, sa, _ = artist_history(str(ma.loc[ma["label"] == la, "normalized_artist"].iloc[0]), role_mode)
        hb, sb, _ = artist_history(str(mb.loc[mb["label"] == lb, "normalized_artist"].iloc[0]), role_mode)
        a_name = str(sa.get("artist", la)) if sa else la
        b_name = str(sb.get("artist", lb)) if sb else lb

    battle, metrics = _battle_summary(ha, hb, a_name, b_name)
    if metrics:
        render_kpis(metrics)
    st.markdown("**Same-week battles**")
    if battle.empty:
        st.info("These two did not overlap on the chart under the selected comparison mode.")
    else:
        _display_df(battle)
    st.markdown("**A history**")
    _display_df(ha.head(200))
    st.markdown("**B history**")
    _display_df(hb.head(200))


def _mode_or_first(series: pd.Series) -> str:
    vals = series.dropna().astype(str)
    if vals.empty:
        return ""
    modes = vals.mode()
    return modes.iloc[0] if not modes.empty else vals.iloc[0]


def _summer_song_base() -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    df = chart.copy()
    df["chart_date"] = pd.to_datetime(df["chart_date"], errors="coerce")
    df["position"] = pd.to_numeric(df["position"], errors="coerce")
    df = df.loc[df["chart_date"].notna() & df["position"].between(1, 40, inclusive="both")].copy()
    if df.empty:
        return df
    df = df.loc[df["chart_date"].dt.month.between(6, 8, inclusive="both")].copy()
    if df.empty:
        return df
    df["summer_year"] = df["chart_date"].dt.year.astype(int)
    # Option C: base rank points plus stacked dominance bonuses.
    df["summer_points"] = 41 - df["position"]
    df["summer_points"] += df["position"].eq(1).astype(int) * 20
    df["summer_points"] += df["position"].le(5).astype(int) * 8
    df["summer_points"] += df["position"].le(10).astype(int) * 4
    return df


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def load_quick_summer_years() -> list[int]:
    df = _summer_song_base()
    if df.empty:
        return []
    return sorted(df["summer_year"].dropna().astype(int).unique().tolist(), reverse=True)


def _aggregate_summer_songs(df: pd.DataFrame, group_cols: list[str]) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    grouped = (
        df.groupby(group_cols, dropna=False)
        .agg(
            song=("title", _mode_or_first),
            artist=("artist", _mode_or_first),
            summer_points=("summer_points", "sum"),
            summer_weeks=("entry_id", "nunique"),
            peak=("position", "min"),
            num1_weeks=("position", lambda s: int(pd.to_numeric(s, errors="coerce").eq(1).sum())),
            top10_weeks=("position", lambda s: int(pd.to_numeric(s, errors="coerce").le(10).sum())),
            first_summer_week=("chart_date", "min"),
            last_summer_week=("chart_date", "max"),
        )
        .reset_index()
    )
    for col in ["summer_points", "summer_weeks", "peak", "num1_weeks", "top10_weeks"]:
        grouped[col] = pd.to_numeric(grouped[col], errors="coerce").fillna(0).astype(int)
    return grouped


def _format_summer_song_table(df: pd.DataFrame, include_year: bool = False) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()
    out = df.copy().sort_values(
        ["summer_points", "num1_weeks", "top10_weeks", "summer_weeks", "peak", "last_summer_week", "song"],
        ascending=[False, False, False, False, True, False, True],
    ).reset_index(drop=True)
    out.insert(0, "rank", range(1, len(out) + 1))
    for col in ["first_summer_week", "last_summer_week"]:
        if col in out.columns:
            out[col] = pd.to_datetime(out[col], errors="coerce").dt.strftime("%Y-%m-%d")
    cols = ["rank"]
    if include_year and "summer_year" in out.columns:
        cols.append("summer_year")
    cols += [
        "song", "artist", "summer_points", "summer_weeks", "peak",
        "num1_weeks", "top10_weeks", "first_summer_week", "last_summer_week",
    ]
    out = out[[c for c in cols if c in out.columns]].copy()
    return out.rename(columns={
        "rank": "Rank",
        "summer_year": "Summer Year",
        "song": "Song",
        "artist": "Artist",
        "summer_points": "Summer Points",
        "summer_weeks": "Summer Weeks",
        "peak": "Peak",
        "num1_weeks": "#1 Weeks",
        "top10_weeks": "Top 10 Weeks",
        "first_summer_week": "First Summer Week",
        "last_summer_week": "Last Summer Week",
    })


def _display_chart_feat_song_rows(rows: list[dict[str, object]], limit: int) -> pd.DataFrame:
    if not rows:
        return pd.DataFrame()
    out = pd.DataFrame(rows)
    return out.head(limit).copy()


def _fmt_date_short(value: object) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "—"
    try:
        return pd.to_datetime(value).strftime("%Y-%m-%d")
    except Exception:
        text = "" if value is None else str(value)
        return text[:10] if text else "—"


def _song_mode_value(series: pd.Series) -> str:
    vals = series.dropna().astype(str)
    return vals.mode().iloc[0] if not vals.empty else ""


def _song_identity_table(chart: pd.DataFrame) -> pd.DataFrame:
    if chart.empty:
        return pd.DataFrame(columns=["song_key", "Song", "Artist"])
    return (
        chart.groupby("song_key", dropna=False)
        .agg(Song=("title", _song_mode_value), Artist=("artist", _song_mode_value))
        .reset_index()
    )




def _credit_role_summary(rows: pd.DataFrame) -> str:
    if rows.empty or "artist_role_mode" not in rows.columns:
        return ""
    roles = []
    for role in ["Lead", "Featured", "Full"]:
        if role in set(rows["artist_role_mode"].dropna().astype(str)) and role not in roles:
            roles.append(role)
    return " + ".join(roles)

def _available_date_index(chart: pd.DataFrame) -> dict[pd.Timestamp, int]:
    dates = sorted(pd.to_datetime(chart["chart_date"].dropna().unique()))
    return {d: i for i, d in enumerate(dates)}


def _run_count_for_mask(g: pd.DataFrame, mask: pd.Series, date_index: dict[pd.Timestamp, int]) -> int:
    g = g.sort_values(["chart_date", "position", "entry_id"]).copy()
    mask = mask.reindex(g.index).fillna(False).astype(bool)
    count = 0
    in_run = False
    prev_date = None
    for idx, row in g.iterrows():
        cur_date = pd.to_datetime(row["chart_date"])
        consecutive = prev_date is not None and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
        if bool(mask.loc[idx]):
            if not in_run or not consecutive:
                count += 1
            in_run = True
        else:
            in_run = False
        prev_date = cur_date
    return int(count)


def _longest_true_streak_for_song(g: pd.DataFrame, mask: pd.Series, date_index: dict[pd.Timestamp, int]) -> tuple[int, object, object]:
    g = g.sort_values(["chart_date", "position", "entry_id"]).copy()
    mask = mask.reindex(g.index).fillna(False).astype(bool)
    best = cur = 0
    best_start = best_end = None
    cur_start = None
    prev_date = None
    for idx, row in g.iterrows():
        cur_date = pd.to_datetime(row["chart_date"])
        consecutive = prev_date is not None and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
        if bool(mask.loc[idx]):
            if cur > 0 and consecutive:
                cur += 1
            else:
                cur = 1
                cur_start = cur_date
            if cur > best:
                best = cur
                best_start = cur_start
                best_end = cur_date
        else:
            cur = 0
            cur_start = None
        prev_date = cur_date
    return int(best), best_start, best_end


def _nth_weekday_of_month(year: int, month: int, weekday: int, n: int) -> dt.date:
    """Return the nth weekday in a month. Monday=0, Sunday=6."""
    first = dt.date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + dt.timedelta(days=offset + 7 * (n - 1))


def _last_weekday_of_month(year: int, month: int, weekday: int) -> dt.date:
    """Return the last weekday in a month. Monday=0, Sunday=6."""
    if month == 12:
        cur = dt.date(year + 1, 1, 1) - dt.timedelta(days=1)
    else:
        cur = dt.date(year, month + 1, 1) - dt.timedelta(days=1)
    return cur - dt.timedelta(days=(cur.weekday() - weekday) % 7)


def _easter_date(year: int) -> dt.date:
    """Gregorian Easter date using the Meeus/Jones/Butcher algorithm."""
    a = year % 19
    b = year // 100
    c = year % 100
    d = b // 4
    e = b % 4
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i = c // 4
    k = c % 4
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return dt.date(year, month, day)


def _holiday_dates_for_year(year: int) -> dict[str, dt.date]:
    """Major fixed and floating U.S. holidays used by the holiday-week #1 table."""
    return {
        "New Year's Day": dt.date(year, 1, 1),
        "Martin Luther King Jr. Day": _nth_weekday_of_month(year, 1, 0, 3),
        "Valentine's Day": dt.date(year, 2, 14),
        "Presidents' Day": _nth_weekday_of_month(year, 2, 0, 3),
        "Easter": _easter_date(year),
        "Mother's Day": _nth_weekday_of_month(year, 5, 6, 2),
        "Memorial Day": _last_weekday_of_month(year, 5, 0),
        "Juneteenth": dt.date(year, 6, 19),
        "Father's Day": _nth_weekday_of_month(year, 6, 6, 3),
        "Independence Day": dt.date(year, 7, 4),
        "Labor Day": _nth_weekday_of_month(year, 9, 0, 1),
        "Halloween": dt.date(year, 10, 31),
        "Veterans Day": dt.date(year, 11, 11),
        "Thanksgiving": _nth_weekday_of_month(year, 11, 3, 4),
        "Christmas Eve": dt.date(year, 12, 24),
        "Christmas Day": dt.date(year, 12, 25),
        "New Year's Eve": dt.date(year, 12, 31),
    }


def _holidays_in_chart_week(chart_date: object) -> list[tuple[str, dt.date]]:
    """Return tracked holidays that fall in the Monday-Sunday week containing chart_date."""
    try:
        chart_day = pd.to_datetime(chart_date).date()
    except Exception:
        return []
    week_start = chart_day - dt.timedelta(days=chart_day.weekday())
    week_end = week_start + dt.timedelta(days=6)
    matches: list[tuple[str, dt.date]] = []
    for year in range(week_start.year - 1, week_end.year + 2):
        for holiday, holiday_date in _holiday_dates_for_year(year).items():
            if week_start <= holiday_date <= week_end:
                matches.append((holiday, holiday_date))
    matches.sort(key=lambda item: (item[1], item[0]))
    return matches


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_chart_feat(feat_view: str, limit: int = 100) -> pd.DataFrame:
    chart = load_analytics_base()
    if chart.empty:
        return pd.DataFrame()
    chart = chart.copy()
    chart["chart_date"] = pd.to_datetime(chart["chart_date"], errors="coerce")
    chart = chart.dropna(subset=["chart_date", "song_key", "position"]).sort_values(["song_key", "chart_date", "position", "entry_id"])
    date_index = _available_date_index(chart)
    songs = build_song_summary(chart)
    if not songs.empty:
        songs = songs.copy()
        for col in ["first_chart_date", "last_chart_date", "peak_date"]:
            if col in songs.columns:
                songs[col] = pd.to_datetime(songs[col], errors="coerce")

    song_lookup = _song_identity_table(chart)

    if feat_view == "Debuted at #1 and held for multiple weeks":
        out = songs.loc[(songs["debut_position"].eq(1)) & (songs["longest_consecutive_num1_run"].ge(2))].copy()
        out = out.sort_values(["longest_consecutive_num1_run", "num1_weeks", "first_chart_date"], ascending=[False, False, False]).head(limit)
        out = out.rename(columns={"title": "Song", "artist": "Artist", "first_chart_date": "Debut Date", "longest_consecutive_num1_run": "Longest #1 Run", "num1_weeks": "#1 Weeks", "total_chart_weeks": "Chart Weeks"})
        return out[["Debut Date", "Song", "Artist", "Longest #1 Run", "#1 Weeks", "Chart Weeks"]]

    if feat_view == "Songs that never fell below their debut position":
        rows=[]
        for song_key, g in chart.groupby("song_key", sort=False):
            g = g.sort_values(["chart_date", "position", "entry_id"])
            debut_pos = int(g["position"].iloc[0])
            worst_pos = int(g["position"].max())
            if len(g) >= 2 and worst_pos <= debut_pos:
                rows.append({"Debut Date": g["chart_date"].iloc[0], "Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "Debut Position": debut_pos, "Peak": int(g["position"].min()), "Worst Position": worst_pos, "Chart Weeks": int(len(g))})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Chart Weeks", "Debut Date", "Song"], ascending=[False, False, True]).head(limit)

    if feat_view == "Longest initial chart runs":
        rows=[]
        for song_key, g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"]).reset_index(drop=True)
            if g.empty:
                continue
            initial_rows=[]
            prev_date=None
            for row in g.itertuples(index=False):
                cur_date=pd.to_datetime(row.chart_date)
                follows_previous = prev_date is not None and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
                if initial_rows and (bool(getattr(row, "is_reentry", False)) or not follows_previous):
                    break
                initial_rows.append(row._asdict())
                prev_date=cur_date
            if not initial_rows:
                continue
            initial=pd.DataFrame(initial_rows)
            initial_peak=int(pd.to_numeric(initial["position"], errors="coerce").min())
            rows.append({
                "Song": initial["title"].iloc[0],
                "Artist": initial["artist"].iloc[0],
                "Initial Run Weeks": int(len(initial)),
                "Initial Run Start": pd.to_datetime(initial["chart_date"].iloc[0]),
                "Initial Run End": pd.to_datetime(initial["chart_date"].iloc[-1]),
                "Initial Peak": initial_peak,
                "Debut Position": int(pd.to_numeric(initial["position"], errors="coerce").iloc[0]),
                "Total Chart Weeks": int(len(g)),
                "Re-entry Count": int(g["is_reentry"].fillna(False).sum()),
                "Returned After Initial Run": "Yes" if len(g) > len(initial) else "No",
            })
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Initial Run Weeks","Initial Run End","Initial Peak","Song"], ascending=[False, False, True, True]).head(limit)

    if feat_view == "Songs that peaked in their debut week":
        out = songs.loc[songs["peaked_on_debut"].fillna(False)].copy()
        out = out.sort_values(["peak_position", "total_chart_weeks", "first_chart_date"], ascending=[True, False, False]).head(limit)
        out = out.rename(columns={"first_chart_date":"Debut Date", "title":"Song", "artist":"Artist", "debut_position":"Debut / Peak", "total_chart_weeks":"Chart Weeks", "top10_weeks":"Top 10 Weeks"})
        return out[["Debut Date", "Song", "Artist", "Debut / Peak", "Chart Weeks", "Top 10 Weeks"]]

    if feat_view == "Biggest comeback to a new peak":
        rows=[]
        for song_key, g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"])
            best_so_far=None
            worst_since_best=None
            for row in g.itertuples(index=False):
                pos=int(row.position)
                if best_so_far is None:
                    best_so_far=pos
                    worst_since_best=pos
                    continue
                worst_since_best=max(worst_since_best, pos)
                if pos < best_so_far:
                    comeback=worst_since_best - pos
                    if comeback > 0:
                        rows.append({"Chart Date": row.chart_date, "Song": row.title, "Artist": row.artist, "New Peak": pos, "Prior Best": best_so_far, "Lowest Since Prior Best": worst_since_best, "Comeback to New Peak": comeback})
                    best_so_far=pos
                    worst_since_best=pos
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Comeback to New Peak", "Chart Date", "Song"], ascending=[False, False, True]).head(limit)

    if feat_view in {"Most weeks before hitting #1", "Most weeks before hitting Top 10", "Most weeks between debut and peak"}:
        rows=[]
        target = 1 if feat_view == "Most weeks before hitting #1" else 10
        for song_key, g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"]).reset_index(drop=True)
            if feat_view == "Most weeks between debut and peak":
                peak_pos=int(g["position"].min())
                hit_idx=int(g.index[g["position"].eq(peak_pos)][0])
                rows.append({"Debut Date": g.loc[0,"chart_date"], "Peak Date": g.loc[hit_idx,"chart_date"], "Song": g.loc[0,"title"], "Artist": g.loc[0,"artist"], "Weeks Before Peak": hit_idx, "Peak": peak_pos, "Chart Weeks": len(g)})
            else:
                hit = g.loc[g["position"].le(target)].head(1)
                if not hit.empty:
                    hit_idx=int(hit.index[0])
                    rows.append({"Debut Date": g.loc[0,"chart_date"], "Hit Date": hit.iloc[0]["chart_date"], "Song": g.loc[0,"title"], "Artist": g.loc[0,"artist"], f"Weeks Before {'#1' if target==1 else 'Top 10'}": hit_idx, "Debut Position": int(g.loc[0,"position"]), "Chart Weeks": len(g)})
        out=pd.DataFrame(rows)
        if out.empty: return out
        sort_col = "Weeks Before Peak" if feat_view == "Most weeks between debut and peak" else ("Weeks Before #1" if target==1 else "Weeks Before Top 10")
        return out.sort_values([sort_col, "Debut Date", "Song"], ascending=[False, False, True]).head(limit)

    if feat_view == "Songs that re-entered and later hit a new peak":
        rows=[]
        for song_key, g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"])
            best_so_far=None
            seen_reentry=False
            for row in g.itertuples(index=False):
                pos=int(row.position)
                if bool(row.is_reentry):
                    seen_reentry=True
                if best_so_far is None:
                    best_so_far=pos
                    continue
                if seen_reentry and pos < best_so_far:
                    rows.append({"Chart Date": row.chart_date, "Song": row.title, "Artist": row.artist, "New Peak": pos, "Prior Best": best_so_far, "Weeks": row.weeks_on_chart})
                    seen_reentry=False
                best_so_far=min(best_so_far, pos)
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["New Peak", "Chart Date", "Song"], ascending=[True, False, True]).head(limit)

    if feat_view in {"Most weeks in Top 10 without reaching #1", "Most weeks in Top 5 without reaching #1", "Most weeks at #2 without reaching #1", "Most consecutive weeks at #2 without reaching #1", "Most weeks in Top 10 without reaching Top 5", "Longest-running songs that never reached Top 20"}:
        out=songs.copy()
        if feat_view == "Most weeks in Top 10 without reaching #1":
            out=out.loc[(out["peak_position"]>1)&(out["top10_weeks"]>0)].sort_values(["top10_weeks","peak_position","last_chart_date"], ascending=[False, True, False])
            cols={"top10_weeks":"Top 10 Weeks"}
        elif feat_view == "Most weeks in Top 5 without reaching #1":
            out=out.loc[(out["peak_position"]>1)&(out["top5_weeks"]>0)].sort_values(["top5_weeks","peak_position","last_chart_date"], ascending=[False, True, False])
            cols={"top5_weeks":"Top 5 Weeks"}
        elif feat_view in {"Most weeks at #2 without reaching #1", "Most consecutive weeks at #2 without reaching #1"}:
            out=out.loc[out["peak_position"]>1].copy()
            if feat_view == "Most consecutive weeks at #2 without reaching #1":
                rows=[]
                non_num1_keys=set(out["song_key"])
                for song_key, g in chart.loc[chart["song_key"].isin(non_num1_keys)].groupby("song_key", sort=False):
                    best,start,end=_longest_true_streak_for_song(g, g["position"].eq(2), date_index)
                    if best>0:
                        rows.append({"song_key": song_key, "Consecutive Weeks at #2": best, "#2 Streak Start": start, "#2 Streak End": end})
                pos2=pd.DataFrame(rows)
                if pos2.empty:
                    return pd.DataFrame()
                out=out.merge(pos2,on="song_key",how="inner")
                out=out.sort_values(["Consecutive Weeks at #2","total_chart_weeks","last_chart_date"], ascending=[False, False, False])
            else:
                pos2=chart.loc[chart["position"].eq(2)].groupby("song_key").size().reset_index(name="Weeks at #2")
                out=out.merge(pos2,on="song_key",how="left").fillna({"Weeks at #2":0})
                out=out.loc[out["Weeks at #2"]>0].sort_values(["Weeks at #2","total_chart_weeks","last_chart_date"], ascending=[False, False, False])
            cols={}
        elif feat_view == "Most weeks in Top 10 without reaching Top 5":
            out=out.loc[(out["peak_position"]>5)&(out["top10_weeks"]>0)].sort_values(["top10_weeks","peak_position","last_chart_date"], ascending=[False, True, False])
            cols={"top10_weeks":"Top 10 Weeks"}
        else:
            out=out.loc[out["peak_position"]>20].sort_values(["total_chart_weeks","peak_position","last_chart_date"], ascending=[False, True, False])
            cols={}
        out=out.head(limit).rename(columns={"title":"Song","artist":"Artist","peak_position":"Peak","total_chart_weeks":"Chart Weeks","first_chart_date":"First Week","last_chart_date":"Last Week", **cols})
        display_cols=["Song","Artist","Peak","Chart Weeks","First Week","Last Week"]
        if "Top 10 Weeks" in out.columns: display_cols.insert(3,"Top 10 Weeks")
        if "Top 5 Weeks" in out.columns: display_cols.insert(3,"Top 5 Weeks")
        if "Weeks at #2" in out.columns: display_cols.insert(3,"Weeks at #2")
        if "Consecutive Weeks at #2" in out.columns:
            display_cols.insert(3,"Consecutive Weeks at #2")
            display_cols.extend(["#2 Streak Start", "#2 Streak End"])
        return out[[c for c in display_cols if c in out.columns]]

    if feat_view in {"Songs with most separate Top 10 runs", "Most separate #1 runs", "Songs that returned to #1 after losing it"}:
        rows=[]
        for song_key,g in chart.groupby("song_key", sort=False):
            top10_runs=_run_count_for_mask(g, g["position"].le(10), date_index)
            num1_runs=_run_count_for_mask(g, g["position"].eq(1), date_index)
            if feat_view == "Songs with most separate Top 10 runs" and top10_runs>0:
                rows.append({"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "Top 10 Runs": top10_runs, "Top 10 Weeks": int(g["position"].le(10).sum()), "Peak": int(g["position"].min()), "Chart Weeks": int(len(g))})
            elif feat_view == "Most separate #1 runs" and num1_runs>0:
                rows.append({"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "#1 Runs": num1_runs, "#1 Weeks": int(g["position"].eq(1).sum()), "Chart Weeks": int(len(g))})
            elif feat_view == "Songs that returned to #1 after losing it" and num1_runs>1:
                rows.append({"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "#1 Runs": num1_runs, "#1 Weeks": int(g["position"].eq(1).sum()), "Chart Weeks": int(len(g))})
        out=pd.DataFrame(rows)
        if out.empty: return out
        sort_col = "Top 10 Runs" if feat_view == "Songs with most separate Top 10 runs" else "#1 Runs"
        return out.sort_values([sort_col, "Chart Weeks", "Song"], ascending=[False, False, True]).head(limit)

    if feat_view == "#1 songs with the lowest total chart weeks":
        out=songs.loc[songs["num1_weeks"].gt(0)].copy().sort_values(["total_chart_weeks","num1_weeks","peak_date"], ascending=[True, False, False]).head(limit)
        out=out.rename(columns={"title":"Song","artist":"Artist","total_chart_weeks":"Chart Weeks","num1_weeks":"#1 Weeks","peak_date":"First #1 Week","first_chart_date":"First Week","last_chart_date":"Last Week"})
        return out[["Song","Artist","Chart Weeks","#1 Weeks","First #1 Week","First Week","Last Week"]]

    if feat_view == "Longest gap between appearances":
        rows=[]
        for song_key,g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"])
            dates=list(g["chart_date"])
            for prev, cur in zip(dates, dates[1:]):
                if prev in date_index and cur in date_index:
                    gap=date_index[cur]-date_index[prev]-1
                    if gap>0:
                        rows.append({"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "Gap Weeks": gap, "Previous Appearance": prev, "Return Appearance": cur})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Gap Weeks","Return Appearance","Song"], ascending=[False, False, True]).head(limit)

    if feat_view in {"Most consecutive gaining weeks", "Most consecutive gaining weeks before ultimate peak", "Most consecutive holding weeks", "Most consecutive non-#1 holding weeks"}:
        rows=[]
        want_gain = feat_view in {"Most consecutive gaining weeks", "Most consecutive gaining weeks before ultimate peak"}
        for song_key,g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"])
            if feat_view == "Most consecutive gaining weeks before ultimate peak":
                peak_pos = int(g["position"].min())
                peak_date = pd.to_datetime(g.loc[g["position"].eq(peak_pos), "chart_date"].iloc[0])
                mask = g["move"].gt(0) & (pd.to_datetime(g["chart_date"]) <= peak_date)
            elif feat_view == "Most consecutive non-#1 holding weeks":
                mask = g["move"].eq(0) & ~g["position"].eq(1)
            else:
                mask = g["move"].gt(0) if want_gain else g["move"].eq(0)
            best,start,end=_longest_true_streak_for_song(g, mask, date_index)
            if best>0:
                row={"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "Streak Weeks": best, "Start": start, "End": end, "Chart Weeks": int(len(g)), "Peak": int(g["position"].min())}
                if feat_view == "Most consecutive gaining weeks before ultimate peak":
                    row["Ultimate Peak Date"] = peak_date
                rows.append(row)
        out=pd.DataFrame(rows)
        if out.empty: return out
        cols=["Song","Artist","Streak Weeks","Start","End","Peak","Chart Weeks"]
        if "Ultimate Peak Date" in out.columns: cols.insert(5, "Ultimate Peak Date")
        return out.sort_values(["Streak Weeks","End","Song"], ascending=[False, False, True]).head(limit)[[c for c in cols if c in out.columns]]

    if feat_view == "Most consecutive positions held in the Top 10":
        rows=[]
        for chart_date,g in chart.groupby("chart_date", sort=False):
            held = set(int(p) for p in g.loc[g["position"].le(10) & g["move"].eq(0), "position"].dropna())
            top_n=0
            for pos in range(1, 11):
                if pos in held:
                    top_n=pos
                else:
                    break
            if top_n >= 2:
                songs=[]
                for pos in range(1, top_n+1):
                    row=g.loc[g["position"].eq(pos)].head(1)
                    if not row.empty:
                        songs.append(f"#{pos} {row.iloc[0]['title']}")
                rows.append({"Chart Date": chart_date, "Top Positions Held": f"Top {top_n}", "Consecutive Held Positions": top_n, "Songs": " | ".join(songs)})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Consecutive Held Positions","Chart Date"], ascending=[False, False]).head(limit)

    if feat_view in {"Most weeks at same position", "Most consecutive weeks at same position", "Most total holds", "Most Top 10 holds"}:
        if feat_view in {"Most weeks at same position", "Most consecutive weeks at same position"}:
            if feat_view == "Most consecutive weeks at same position":
                rows=[]
                for (song_key, position), g in chart.groupby(["song_key","position"], dropna=False, sort=False):
                    best,start,end=_longest_true_streak_for_song(g, pd.Series(True, index=g.index), date_index)
                    if best>0:
                        rows.append({"Song": g["title"].iloc[0], "Artist": g["artist"].iloc[0], "Position": int(position), "Consecutive Weeks": best, "First": start, "Last": end})
                out=pd.DataFrame(rows)
                if out.empty: return out
                return out.sort_values(["Consecutive Weeks","Position","Last"], ascending=[False, True, False]).head(limit)
            out=(chart.groupby(["song_key","position"], dropna=False).agg(Weeks=("entry_id","nunique"), Song=("title",_song_mode_value), Artist=("artist",_song_mode_value), First=("chart_date","min"), Last=("chart_date","max")).reset_index().rename(columns={"position":"Position"}))
            return out.sort_values(["Weeks","Position","Last"], ascending=[False, True, False]).head(limit)[["Song","Artist","Position","Weeks","First","Last"]]
        mask=chart["move"].eq(0)
        if feat_view == "Most Top 10 holds":
            mask &= chart["position"].le(10)
        hold=chart.loc[mask].groupby("song_key", dropna=False).agg(Holds=("entry_id","nunique"), Song=("title",_song_mode_value), Artist=("artist",_song_mode_value), Peak=("position","min"), First=("chart_date","min"), Last=("chart_date","max")).reset_index()
        if hold.empty: return pd.DataFrame()
        return hold.sort_values(["Holds","Peak","Last"], ascending=[False, True, False]).head(limit)[["Song","Artist","Holds","Peak","First","Last"]]

    if feat_view == "Most consecutive weeks at #2 before/after a #1 run":
        rows=[]
        for song_key,g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"]).reset_index(drop=True)
            if not g["position"].eq(1).any():
                continue
            i=0
            while i < len(g):
                if int(g.loc[i,"position"]) != 2:
                    i += 1
                    continue
                start_i=i
                while i + 1 < len(g) and int(g.loc[i+1,"position"]) == 2 and date_index.get(pd.to_datetime(g.loc[i+1,"chart_date"])) == date_index.get(pd.to_datetime(g.loc[i,"chart_date"]), -999) + 1:
                    i += 1
                end_i=i
                before_i=start_i-1
                after_i=end_i+1
                before_num1 = before_i >= 0 and int(g.loc[before_i,"position"]) == 1 and date_index.get(pd.to_datetime(g.loc[start_i,"chart_date"])) == date_index.get(pd.to_datetime(g.loc[before_i,"chart_date"]), -999) + 1
                after_num1 = after_i < len(g) and int(g.loc[after_i,"position"]) == 1 and date_index.get(pd.to_datetime(g.loc[after_i,"chart_date"])) == date_index.get(pd.to_datetime(g.loc[end_i,"chart_date"]), -999) + 1
                if before_num1 or after_num1:
                    context = "After #1 run" if before_num1 and not after_num1 else "Before #1 run" if after_num1 and not before_num1 else "Between #1 runs"
                    rows.append({"Song": g.loc[start_i,"title"], "Artist": g.loc[start_i,"artist"], "Consecutive Weeks at #2": end_i-start_i+1, "Context": context, "#2 Streak Start": g.loc[start_i,"chart_date"], "#2 Streak End": g.loc[end_i,"chart_date"], "Chart Weeks": int(len(g))})
                i += 1
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Consecutive Weeks at #2","#2 Streak End","Song"], ascending=[False, False, True]).head(limit)

    if feat_view == "Songs blocked at #2 by the same #1 song":
        rows=[]
        num1_songs=set(chart.loc[chart["position"].eq(1),"song_key"])
        wide=chart.loc[chart["position"].isin([1,2]), ["chart_date","position","song_key","title","artist"]].copy()
        for date,g in wide.groupby("chart_date"):
            n1=g.loc[g["position"].eq(1)].head(1)
            n2=g.loc[g["position"].eq(2)].head(1)
            if not n1.empty and not n2.empty:
                rows.append({"song_key": n2.iloc[0]["song_key"], "Blocked Song": n2.iloc[0]["title"], "Blocked Artist": n2.iloc[0]["artist"], "blocker_key": n1.iloc[0]["song_key"], "Blocker Song": n1.iloc[0]["title"], "Blocker Artist": n1.iloc[0]["artist"], "chart_date": date})
        df=pd.DataFrame(rows)
        if df.empty: return df
        df=df.loc[~df["song_key"].isin(num1_songs)].copy()
        out=df.groupby(["song_key","blocker_key"], dropna=False).agg(**{"Weeks Blocked":("chart_date","nunique"), "Blocked Song":("Blocked Song",_song_mode_value), "Blocked Artist":("Blocked Artist",_song_mode_value), "Blocker Song":("Blocker Song",_song_mode_value), "Blocker Artist":("Blocker Artist",_song_mode_value), "First Blocked Week":("chart_date","min"), "Last Blocked Week":("chart_date","max")}).reset_index()
        return out.sort_values(["Weeks Blocked","Last Blocked Week","Blocked Song"], ascending=[False, False, True]).head(limit)[["Blocked Song","Blocked Artist","Blocker Song","Blocker Artist","Weeks Blocked","First Blocked Week","Last Blocked Week"]]


    if feat_view == "#1 songs during holiday weeks":
        num1 = chart.loc[chart["position"].eq(1)].copy().sort_values(["chart_date", "entry_id"])
        if num1.empty:
            return pd.DataFrame()
        rows=[]
        for row in num1.itertuples(index=False):
            holidays = _holidays_in_chart_week(getattr(row, "chart_date"))
            if not holidays:
                continue
            chart_day = pd.to_datetime(getattr(row, "chart_date")).date()
            week_start = chart_day - dt.timedelta(days=chart_day.weekday())
            week_end = week_start + dt.timedelta(days=6)
            rows.append({
                "Chart Date": getattr(row, "chart_date"),
                "Holiday(s)": " | ".join(name for name, _ in holidays),
                "Holiday Date(s)": " | ".join(day.isoformat() for _, day in holidays),
                "Holiday Week Start": week_start.isoformat(),
                "Holiday Week End": week_end.isoformat(),
                "Song": getattr(row, "title"),
                "Artist": getattr(row, "artist"),
                "Last Week": getattr(row, "last_week_position"),
                "Weeks": getattr(row, "weeks_on_chart"),
                "Marker": getattr(row, "derived_marker"),
            })
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Chart Date", "Holiday(s)", "Song"], ascending=[False, True, True]).head(limit)

    if feat_view in {"Artists with the most consecutive week reigns at #1", "Artists with the most 2+ week reigns at #1"}:
        num1 = chart.loc[chart["position"].eq(1)].copy()
        credits = build_artist_credit_rows(num1)
        if credits.empty:
            return pd.DataFrame()

        credits["chart_date"] = pd.to_datetime(credits["chart_date"], errors="coerce")
        credits = credits.dropna(subset=["chart_date", "artist_key"]).copy()
        if credits.empty:
            return pd.DataFrame()

        def _role_mode_summary(values: pd.Series) -> str:
            present = set(values.dropna().astype(str))
            roles = [role for role in ["Lead", "Featured", "Full"] if role in present]
            return " + ".join(roles)

        weekly_artist = (
            credits.groupby(["artist_key", "chart_date"], dropna=True)
            .agg(
                artist=("artist", _song_mode_value),
                songs=("title", _quick_join_unique),
                credit_roles=("artist_role_mode", _role_mode_summary),
            )
            .reset_index()
            .sort_values(["artist_key", "chart_date"])
        )
        if weekly_artist.empty:
            return pd.DataFrame()

        total_weeks_by_artist = weekly_artist.groupby("artist_key", dropna=True).size().to_dict()
        total_songs_by_artist = credits.groupby("artist_key", dropna=True)["song_key"].nunique().to_dict()

        def _split_unique_pipes(values: list[object]) -> str:
            parts: list[str] = []
            for value in values:
                for part in str(value or "").split(" | "):
                    part = part.strip()
                    if part and part not in parts:
                        parts.append(part)
            return " | ".join(parts)

        def _split_unique_roles(values: list[object]) -> str:
            parts: list[str] = []
            for value in values:
                for part in re.split(r"\s*\+\s*|\s*\|\s*", str(value or "")):
                    part = part.strip()
                    if part and part not in parts:
                        parts.append(part)
            roles = [role for role in ["Lead", "Featured", "Full"] if role in parts]
            extras = sorted([role for role in parts if role not in roles])
            return " + ".join(roles + extras)

        def _format_reign_dates(start_value: object, end_value: object) -> str:
            start_text = _format_chart_date_for_display(start_value)
            end_text = _format_chart_date_for_display(end_value)
            return start_text if start_text == end_text else f"{start_text} - {end_text}"

        def _flush_artist_run(artist_key: object, run_rows: list[object], rows: list[dict[str, object]]) -> None:
            if not run_rows:
                return
            fallback_artist = getattr(run_rows[0], "artist", "")
            role_values = [getattr(r, "credit_roles", "") for r in run_rows]
            rows.append({
                "artist_key": artist_key,
                "Artist": preferred_artist_display(artist_key, fallback_artist),
                "Consecutive #1 Weeks": int(len(run_rows)),
                "First #1 Week": pd.to_datetime(getattr(run_rows[0], "chart_date")),
                "Last #1 Week": pd.to_datetime(getattr(run_rows[-1], "chart_date")),
                "#1 Songs in Reign": _split_unique_pipes([getattr(r, "songs", "") for r in run_rows]),
                "Credit Roles in Reign": _split_unique_roles(role_values),
                "Total #1 Weeks": int(total_weeks_by_artist.get(artist_key, 0)),
                "Total #1 Songs": int(total_songs_by_artist.get(artist_key, 0)),
            })

        rows: list[dict[str, object]] = []
        for artist_key, g in weekly_artist.groupby("artist_key", sort=False):
            run_rows: list[object] = []
            prev_date = None
            for row in g.itertuples(index=False):
                cur_date = pd.to_datetime(getattr(row, "chart_date"))
                consecutive = (
                    prev_date is not None
                    and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
                )
                if run_rows and not consecutive:
                    _flush_artist_run(artist_key, run_rows, rows)
                    run_rows = []
                run_rows.append(row)
                prev_date = cur_date
            _flush_artist_run(artist_key, run_rows, rows)

        runs = pd.DataFrame(rows)
        if runs.empty:
            return runs

        if feat_view == "Artists with the most 2+ week reigns at #1":
            long_runs = runs.loc[pd.to_numeric(runs["Consecutive #1 Weeks"], errors="coerce").ge(2)].copy()
            if long_runs.empty:
                return pd.DataFrame(columns=[
                    "Artist", "2+ Week #1 Reigns", "Longest #1 Reign", "Total Weeks in 2+ Week Reigns",
                    "First 2+ Week Reign", "Latest 2+ Week Reign", "#1 Songs in 2+ Week Reigns",
                    "Credit Roles in 2+ Week Reigns", "Total #1 Weeks", "Total #1 Songs"
                ])

            latest_runs = (
                long_runs.sort_values(["artist_key", "Last #1 Week", "Consecutive #1 Weeks"], ascending=[True, False, False])
                .drop_duplicates(subset=["artist_key"], keep="first")
                [["artist_key", "First #1 Week", "Last #1 Week", "#1 Songs in Reign", "Credit Roles in Reign"]]
                .rename(columns={
                    "First #1 Week": "Latest Reign Start",
                    "Last #1 Week": "Latest Reign End",
                    "#1 Songs in Reign": "Latest Reign Songs",
                    "Credit Roles in Reign": "Latest Reign Credit Roles",
                })
            )

            summary = (
                long_runs.groupby("artist_key", dropna=True)
                .agg(
                    Artist=("Artist", _song_mode_value),
                    **{
                        "2+ Week #1 Reigns": ("Consecutive #1 Weeks", "size"),
                        "Longest #1 Reign": ("Consecutive #1 Weeks", "max"),
                        "Total Weeks in 2+ Week Reigns": ("Consecutive #1 Weeks", "sum"),
                        "First 2+ Week Reign Start": ("First #1 Week", "min"),
                        "First 2+ Week Reign End": ("Last #1 Week", "min"),
                        "#1 Songs in 2+ Week Reigns": ("#1 Songs in Reign", lambda s: _split_unique_pipes(list(s))),
                        "Credit Roles in 2+ Week Reigns": ("Credit Roles in Reign", lambda s: _split_unique_roles(list(s))),
                        "Total #1 Weeks": ("Total #1 Weeks", "max"),
                        "Total #1 Songs": ("Total #1 Songs", "max"),
                    }
                )
                .reset_index()
                .merge(latest_runs, on="artist_key", how="left")
            )
            summary["Artist"] = summary.apply(lambda r: preferred_artist_display(r["artist_key"], r["Artist"]), axis=1)
            summary["First 2+ Week Reign"] = summary.apply(
                lambda r: _format_reign_dates(r.get("First 2+ Week Reign Start"), r.get("First 2+ Week Reign End")),
                axis=1,
            )
            summary["Latest 2+ Week Reign"] = summary.apply(
                lambda r: _format_reign_dates(r.get("Latest Reign Start"), r.get("Latest Reign End")),
                axis=1,
            )
            summary = (
                summary.sort_values(
                    ["2+ Week #1 Reigns", "Longest #1 Reign", "Total Weeks in 2+ Week Reigns", "Latest Reign End", "Artist"],
                    ascending=[False, False, False, False, True],
                )
                .head(limit)
            )
            return summary[[
                "Artist", "2+ Week #1 Reigns", "Longest #1 Reign", "Total Weeks in 2+ Week Reigns",
                "First 2+ Week Reign", "Latest 2+ Week Reign", "#1 Songs in 2+ Week Reigns",
                "Credit Roles in 2+ Week Reigns", "Total #1 Weeks", "Total #1 Songs"
            ]]

        out = (
            runs.sort_values(
                ["Consecutive #1 Weeks", "Total #1 Weeks", "Last #1 Week", "Artist"],
                ascending=[False, False, False, True],
            )
            .drop_duplicates(subset=["artist_key"], keep="first")
            .head(limit)
        )
        return out[[
            "Artist", "Consecutive #1 Weeks", "First #1 Week", "Last #1 Week",
            "#1 Songs in Reign", "Credit Roles in Reign", "Total #1 Weeks", "Total #1 Songs"
        ]]

    if feat_view == "Artists who replaced themselves at #1":
        num1 = chart.loc[chart["position"].eq(1)].copy().sort_values(["chart_date", "entry_id"])
        if num1.empty:
            return pd.DataFrame()
        # In rare tie/data cases, keep the first #1 row per chart week so the replacement
        # event compares each available week against the previous available week.
        num1 = num1.drop_duplicates(subset=["chart_date"], keep="first").reset_index(drop=True)
        rows = []
        prev_row = None
        for row in num1.itertuples(index=False):
            cur_row = row
            if prev_row is None:
                prev_row = cur_row
                continue
            cur_song_key = getattr(cur_row, "song_key")
            prev_song_key = getattr(prev_row, "song_key")
            if cur_song_key == prev_song_key:
                prev_row = cur_row
                continue
            cur_df = pd.DataFrame([cur_row._asdict()])
            prev_df = pd.DataFrame([prev_row._asdict()])
            cur_credits = build_artist_credit_rows(cur_df)
            prev_credits = build_artist_credit_rows(prev_df)
            if cur_credits.empty or prev_credits.empty:
                prev_row = cur_row
                continue
            common = set(cur_credits["artist_key"].dropna()) & set(prev_credits["artist_key"].dropna())
            for artist_key in sorted(common):
                cur_artist_rows = cur_credits.loc[cur_credits["artist_key"].eq(artist_key)].copy()
                prev_artist_rows = prev_credits.loc[prev_credits["artist_key"].eq(artist_key)].copy()
                fallback_artist = cur_artist_rows["artist"].dropna().astype(str).iloc[0] if not cur_artist_rows.empty else ""
                rows.append({
                    "Chart Date": getattr(cur_row, "chart_date"),
                    "Artist": preferred_artist_display(artist_key, fallback_artist),
                    "New #1 Song": getattr(cur_row, "title"),
                    "New #1 Role": _credit_role_summary(cur_artist_rows),
                    "Previous #1 Song": getattr(prev_row, "title"),
                    "Previous #1 Role": _credit_role_summary(prev_artist_rows),
                    "Previous #1 Week": getattr(prev_row, "chart_date"),
                })
            prev_row = cur_row
        out = pd.DataFrame(rows)
        if out.empty:
            return out
        return out.sort_values(["Chart Date", "Artist"], ascending=[False, True]).head(limit)

    if feat_view == "Artists with most songs in the Top 10 in one week":
        top10 = chart.loc[chart["position"].le(10)].copy()
        credits = build_artist_credit_rows(top10)
        if credits.empty: return pd.DataFrame()
        rows=[]
        for (chart_date, artist_key), g in credits.groupby(["chart_date","artist_key"], sort=False):
            song_count = int(g["song_key"].nunique())
            if song_count >= 2:
                songs = (g.sort_values(["position","title"])[["position","title"]]
                           .drop_duplicates()
                           .apply(lambda r: f"#{int(r['position'])} {r['title']}", axis=1).tolist())
                rows.append({"Chart Date": chart_date, "Artist": preferred_artist_display(artist_key, g["artist"].iloc[0]), "Top 10 Songs": song_count, "Songs": " | ".join(songs)})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Top 10 Songs","Chart Date","Artist"], ascending=[False, False, True]).head(limit)

    if feat_view == "Artists with #1 and Top Debut in the same week":
        rows=[]
        for chart_date,g in chart.groupby("chart_date", sort=False):
            n1 = g.loc[g["position"].eq(1) & ~g["is_debut"].fillna(False)].copy()
            debuts = g.loc[g["is_debut"].fillna(False)].copy()
            if n1.empty or debuts.empty:
                continue
            top_debut_pos = debuts["position"].min()
            top_debuts = debuts.loc[debuts["position"].eq(top_debut_pos)].copy()
            n1_credits = build_artist_credit_rows(n1)
            debut_credits = build_artist_credit_rows(top_debuts)
            if n1_credits.empty or debut_credits.empty:
                continue
            common = set(n1_credits["artist_key"]) & set(debut_credits["artist_key"])
            for artist_key in sorted(common):
                n1_song = n1_credits.loc[n1_credits["artist_key"].eq(artist_key)].sort_values("position").iloc[0]
                debut_song = debut_credits.loc[debut_credits["artist_key"].eq(artist_key)].sort_values("position").iloc[0]
                rows.append({"Chart Date": chart_date, "Artist": preferred_artist_display(artist_key, n1_song["artist"]), "#1 Song": n1_song["title"], "Top Debut": f"#{int(debut_song['position'])} {debut_song['title']}", "Top Debut Position": int(debut_song["position"])})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Chart Date","Top Debut Position","Artist"], ascending=[False, True, True]).head(limit)

    if feat_view == "Artists with lead and featured songs both in the Top 10":
        top10 = chart.loc[chart["position"].le(10)].copy()
        credits = build_artist_credit_rows(top10)
        if credits.empty: return pd.DataFrame()
        rows=[]
        for (chart_date, artist_key), g in credits.groupby(["chart_date","artist_key"], sort=False):
            lead = g.loc[g["artist_role_mode"].eq("Lead")].copy()
            feat = g.loc[g["artist_role_mode"].eq("Featured")].copy()
            if lead.empty or feat.empty:
                continue
            lead_songs = (lead.sort_values(["position","title"])[["position","title"]].drop_duplicates().apply(lambda r: f"#{int(r['position'])} {r['title']}", axis=1).tolist())
            feat_songs = (feat.sort_values(["position","title"])[["position","title"]].drop_duplicates().apply(lambda r: f"#{int(r['position'])} {r['title']}", axis=1).tolist())
            rows.append({"Chart Date": chart_date, "Artist": preferred_artist_display(artist_key, g["artist"].iloc[0]), "Lead Top 10 Songs": int(lead["song_key"].nunique()), "Featured Top 10 Songs": int(feat["song_key"].nunique()), "Lead Songs": " | ".join(lead_songs), "Featured Songs": " | ".join(feat_songs)})
        out=pd.DataFrame(rows)
        if out.empty: return out
        return out.sort_values(["Chart Date","Lead Top 10 Songs","Featured Top 10 Songs","Artist"], ascending=[False, False, False, True]).head(limit)

    if feat_view in {"Most debuts in one week", "Most Top 10 debuts in one week", "Weeks with most songs reaching new peaks", "Weeks with most songs gaining", "Weeks with most songs falling", "Weeks with most unchanged songs", "Weeks with largest total movement"}:
        weekly=chart.groupby("chart_date", dropna=False).agg(
            **{
                "Debuts": ("is_debut", lambda s: int(s.fillna(False).sum())),
                "Top 10 Debuts": ("entry_id", lambda s: 0),
                "Songs Gaining": ("is_up", lambda s: int(s.fillna(False).sum())),
                "Songs Falling": ("is_down", lambda s: int(s.fillna(False).sum())),
                "Unchanged Songs": ("is_hold", lambda s: int(s.fillna(False).sum())),
                "Largest Total Movement": ("abs_move", lambda s: float(pd.to_numeric(s, errors="coerce").fillna(0).sum())),
                "Chart Rows": ("entry_id", "nunique"),
            }
        ).reset_index().rename(columns={"chart_date":"Chart Date"})
        top10_debuts = chart.loc[chart["is_debut"].fillna(False) & chart["position"].le(10)].groupby("chart_date").size().rename("Top 10 Debuts")
        weekly = weekly.drop(columns=["Top 10 Debuts"]).merge(top10_debuts, left_on="Chart Date", right_index=True, how="left")
        weekly["Top 10 Debuts"] = weekly["Top 10 Debuts"].fillna(0).astype(int)
        # New peak counts: first time a song reaches its best rank to date, excluding the debut week.
        new_peak_rows=[]
        for song_key,g in chart.groupby("song_key", sort=False):
            g=g.sort_values(["chart_date","position","entry_id"])
            best=None
            first=True
            for row in g.itertuples(index=False):
                pos=int(row.position)
                if best is None:
                    best=pos
                    first=False
                    continue
                if pos < best:
                    new_peak_rows.append(row.chart_date)
                    best=pos
        if new_peak_rows:
            new_peaks=pd.Series(new_peak_rows).value_counts().rename("Songs Reaching New Peaks")
            weekly=weekly.merge(new_peaks, left_on="Chart Date", right_index=True, how="left")
        else:
            weekly["Songs Reaching New Peaks"] = 0
        weekly["Songs Reaching New Peaks"] = weekly["Songs Reaching New Peaks"].fillna(0).astype(int)
        sort_map={
            "Most debuts in one week":"Debuts",
            "Most Top 10 debuts in one week":"Top 10 Debuts",
            "Weeks with most songs reaching new peaks":"Songs Reaching New Peaks",
            "Weeks with most songs gaining":"Songs Gaining",
            "Weeks with most songs falling":"Songs Falling",
            "Weeks with most unchanged songs":"Unchanged Songs",
            "Weeks with largest total movement":"Largest Total Movement",
        }
        col=sort_map[feat_view]
        display_cols = [
            "Chart Date",
            col,
            "Debuts",
            "Top 10 Debuts",
            "Songs Reaching New Peaks",
            "Songs Gaining",
            "Songs Falling",
            "Unchanged Songs",
            "Largest Total Movement",
            "Chart Rows",
        ]
        # Avoid duplicate display columns when the selected ranking column is also
        # one of the standard weekly-summary columns. PyArrow/Streamlit will crash
        # on duplicate column names, so preserve order while de-duping.
        display_cols = list(dict.fromkeys(display_cols))
        return weekly.sort_values([col,"Chart Date"], ascending=[False, False]).head(limit)[display_cols]

    return pd.DataFrame()


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def _quick_metadata_feat_song_table() -> pd.DataFrame:
    """One row per canonical song with chart performance and stored metadata."""
    chart = load_analytics_base()
    if chart.empty or "canonical_song_id" not in chart.columns:
        return pd.DataFrame()

    conn = get_connection()
    tables = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if "song_metadata" not in tables:
        return pd.DataFrame()

    metadata_columns = {
        row[1] for row in conn.execute('PRAGMA table_info("song_metadata")').fetchall()
    }
    wanted = [
        "release_year", "release_date", "release_year_source", "year_review_status",
        "year_evidence_type", "genre", "genre_source", "genre_evidence_status",
    ]
    selected = [column for column in wanted if column in metadata_columns]
    if "release_year" not in selected and "genre" not in selected:
        return pd.DataFrame()
    metadata = pd.read_sql_query(
        "SELECT canonical_song_id, " + ", ".join(selected) + " FROM song_metadata",
        conn,
    )
    if metadata.empty:
        return pd.DataFrame()

    base = chart.copy()
    base["canonical_song_id"] = pd.to_numeric(base["canonical_song_id"], errors="coerce")
    base = base.dropna(subset=["canonical_song_id"]).copy()
    if base.empty:
        return pd.DataFrame()
    base["canonical_song_id"] = base["canonical_song_id"].astype("int64")
    base["chart_date"] = pd.to_datetime(base["chart_date"], errors="coerce")
    base["position"] = pd.to_numeric(base["position"], errors="coerce")
    base = base.dropna(subset=["chart_date", "position"])
    if base.empty:
        return pd.DataFrame()

    metadata["canonical_song_id"] = pd.to_numeric(metadata["canonical_song_id"], errors="coerce")
    metadata = metadata.dropna(subset=["canonical_song_id"]).copy()
    metadata["canonical_song_id"] = metadata["canonical_song_id"].astype("int64")
    combined = base.merge(metadata, on="canonical_song_id", how="inner", validate="many_to_one")
    if combined.empty:
        return pd.DataFrame()

    rows: list[dict[str, object]] = []
    for canonical_id, group in combined.groupby("canonical_song_id", sort=False):
        group = group.sort_values(["chart_date", "position", "entry_id"])
        first = group.iloc[0]
        peak = pd.to_numeric(group["position"], errors="coerce").min()
        row: dict[str, object] = {
            "Canonical ID": int(canonical_id),
            "Song": _song_mode_value(group["title"]),
            "Artist": _song_mode_value(group["artist"]),
            "First Chart Date": group["chart_date"].min(),
            "Last Chart Date": group["chart_date"].max(),
            "Debut Position": int(first["position"]),
            "Peak": int(peak),
            "Chart Weeks": int(group["entry_id"].nunique()),
            "Top 10 Weeks": int(group.loc[group["position"].le(10), "entry_id"].nunique()),
            "#1 Weeks": int(group.loc[group["position"].eq(1), "entry_id"].nunique()),
        }
        for column in selected:
            row[column] = first.get(column)
        rows.append(row)

    songs = pd.DataFrame(rows)
    if songs.empty:
        return songs

    display_map = {
        "release_year": "Release Year",
        "release_date": "Release Date",
        "release_year_source": "Year Source",
        "year_review_status": "Year Review",
        "year_evidence_type": "Year Evidence Type",
        "genre": "Genre",
        "genre_source": "Genre Source",
        "genre_evidence_status": "Genre Level",
    }
    songs = songs.rename(columns=display_map)
    # Keep optional metadata fields explicit so older/partial schemas produce
    # an empty or clearly marked view instead of a missing-column exception.
    for optional_column in [
        "Release Year", "Release Date", "Year Source", "Year Review", "Year Evidence Type",
        "Genre", "Genre Source", "Genre Level",
    ]:
        if optional_column not in songs.columns:
            songs[optional_column] = "—"
    if "Release Year" in songs.columns:
        songs["Release Year"] = pd.to_numeric(songs["Release Year"], errors="coerce")
    if "Genre Level" in songs.columns:
        songs["Genre Level"] = songs["Genre Level"].map(
            lambda value: {
                "track": "Track",
                "release_fallback": "Release fallback",
                "artist_fallback": "Artist fallback",
                "missing": "Missing",
            }.get(str(value).strip(), str(value).replace("_", " ").title())
            if value is not None and not pd.isna(value) and str(value).strip() else "—"
        )
    for column in ["Release Date", "Year Source", "Year Review", "Year Evidence Type", "Genre", "Genre Source"]:
        if column in songs.columns:
            source_col = {
                "Release Date": "release_date",
            }.get(column, "")
            songs[column] = songs[column].map(lambda value, field=source_col: _metadata_display_value(value, field))
    songs["First Chart Date"] = pd.to_datetime(songs["First Chart Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    songs["Last Chart Date"] = pd.to_datetime(songs["Last Chart Date"], errors="coerce").dt.strftime("%Y-%m-%d")
    return songs


def build_quick_metadata_feat(feat_view: str, limit: int = 100) -> pd.DataFrame:
    """Build release-year and evidence-level genre feats without mixing evidence types."""
    songs = _quick_metadata_feat_song_table()
    if songs.empty:
        return pd.DataFrame()

    if feat_view in {"Oldest releases to chart", "Newest releases to chart"}:
        if "Release Year" not in songs.columns:
            return pd.DataFrame()
        out = songs.loc[pd.to_numeric(songs["Release Year"], errors="coerce").notna()].copy()
        if out.empty:
            return out
        out["Release Year"] = pd.to_numeric(out["Release Year"], errors="coerce").astype(int)
        ascending = feat_view == "Oldest releases to chart"
        out = out.sort_values(
            ["Release Year", "Chart Weeks", "Peak", "Song"],
            ascending=[ascending, False, True, True],
            kind="mergesort",
        ).head(limit)
        columns = [
            "Release Year", "Release Date", "Year Review", "Year Source", "Song", "Artist",
            "First Chart Date", "Debut Position", "Peak", "Chart Weeks", "Top 10 Weeks", "#1 Weeks",
        ]
        return out[[column for column in columns if column in out.columns]].reset_index(drop=True)

    if feat_view == "Chart performance by release decade":
        if "Release Year" not in songs.columns:
            return pd.DataFrame()
        out = songs.loc[pd.to_numeric(songs["Release Year"], errors="coerce").notna()].copy()
        if out.empty:
            return out
        out["Release Year"] = pd.to_numeric(out["Release Year"], errors="coerce").astype(int)
        out["Release Decade"] = (out["Release Year"] // 10 * 10).astype(str) + "s"
        grouped = (
            out.groupby("Release Decade", dropna=False)
            .agg(
                **{
                    "Distinct Songs": ("Canonical ID", "nunique"),
                    "Chart Weeks": ("Chart Weeks", "sum"),
                    "Top 10 Weeks": ("Top 10 Weeks", "sum"),
                    "#1 Weeks": ("#1 Weeks", "sum"),
                    "Best Peak": ("Peak", "min"),
                    "First Release Year": ("Release Year", "min"),
                    "Last Release Year": ("Release Year", "max"),
                    "Year Review Statuses": ("Year Review", _quick_join_unique),
                    "Year Sources": ("Year Source", _quick_join_unique),
                }
            )
            .reset_index()
        )
        return grouped.sort_values(["Chart Weeks", "Distinct Songs", "Release Decade"], ascending=[False, False, True]).head(limit).reset_index(drop=True)

    genre_levels = {
        "Track-level genre performance": "Track",
        "Release-level genre fallback performance": "Release fallback",
        "Artist-level genre fallback performance": "Artist fallback",
    }
    if feat_view in genre_levels:
        required = {"Genre", "Genre Level"}
        if not required.issubset(songs.columns):
            return pd.DataFrame()
        evidence_level = genre_levels[feat_view]
        out = songs.loc[
            songs["Genre Level"].eq(evidence_level)
            & songs["Genre"].notna()
            & songs["Genre"].astype(str).str.strip().ne("")
            & songs["Genre"].ne("—")
        ].copy()
        if out.empty:
            return out
        grouped = (
            out.groupby("Genre", dropna=False)
            .agg(
                **{
                    "Distinct Songs": ("Canonical ID", "nunique"),
                    "Chart Weeks": ("Chart Weeks", "sum"),
                    "Top 10 Weeks": ("Top 10 Weeks", "sum"),
                    "#1 Weeks": ("#1 Weeks", "sum"),
                    "Best Peak": ("Peak", "min"),
                    "Average Peak": ("Peak", "mean"),
                    "Genre Sources": ("Genre Source", _quick_join_unique),
                }
            )
            .reset_index()
        )
        grouped["Average Peak"] = pd.to_numeric(grouped["Average Peak"], errors="coerce").round(2)
        grouped.insert(0, "Evidence Level", evidence_level)
        return grouped.sort_values(["Chart Weeks", "Distinct Songs", "Genre"], ascending=[False, False, True]).head(limit).reset_index(drop=True)

    return pd.DataFrame()


QUICK_CHART_FEAT_CATEGORIES: dict[str, list[str]] = {
    "Peak & Debut": [
        "Debuted at #1 and held for multiple weeks",
        "Songs that never fell below their debut position",
        "Longest initial chart runs",
        "Most weeks before hitting #1",
        "Most weeks before hitting Top 10",
        "Most weeks between debut and peak",
        "Songs debuting at X position that eventually reached #1",
        "#1 songs with the lowest total chart weeks",
    ],
    "Comebacks & Re-entries": [
        "Showing Life",
        "Biggest comeback to a new peak",
        "Songs that re-entered and later hit a new peak",
        "Longest gap between appearances",
    ],
    "#1 / Top 5 / Top 10": [
        "Songs gaining from a selected position to #1",
        "Songs falling from #1 to a selected position",
        "Most consecutive weeks at #1 by year",
        "#1 songs during holiday weeks",
        "Most weeks in Top 10 without reaching #1",
        "Most weeks in Top 5 without reaching #1",
        "Songs with most separate Top 10 runs",
        "Most separate #1 runs",
        "Most weeks at #2 without reaching #1",
        "Most consecutive weeks at #2 before/after a #1 run",
        "Most weeks in Top 10 without reaching Top 5",
        "Longest-running songs that never reached Top 20",
        "Songs blocked at #2 by the same #1 song",
    ],
    "Artist Feats": [
        "Artist-exclusive Top 2–5",
        "Artists who replaced themselves at #1",
        "Artists with the most consecutive week reigns at #1",
        "Artists with most songs in the Top 10 in one week",
        "Artists with #1 and Top Debut in the same week",
        "Artists with lead and featured songs both in the Top 10",
    ],
    "Holding & Consistency": [
        "Most consecutive gaining weeks",
        "Most weeks at same position",
        "Most total holds",
        "Most Top 10 holds",
        "Most consecutive positions held in the Top 10",
    ],
    "Weekly Chart Events": [
        "Most debuts in one week",
        "Most Top 10 debuts in one week",
        "Weeks with most songs reaching new peaks",
        "Weeks with most songs gaining",
        "Weeks with most songs falling",
        "Weeks with most unchanged songs",
        "Weeks with largest total movement",
    ],
    "Metadata": [
        "Oldest releases to chart",
        "Newest releases to chart",
        "Chart performance by release decade",
        "Track-level genre performance",
        "Release-level genre fallback performance",
        "Artist-level genre fallback performance",
    ],
}




@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def _quick_chart_feat_metadata_index() -> tuple[dict[str, int], dict[str, int], dict[int, dict[str, object]]]:
    """Build safe chart-display-to-canonical metadata lookups for Chart Feats.

    Song + artist pairs are mapped only when they identify exactly one canonical
    song. Title-only fallback is allowed only when the title is globally unique.
    Ambiguous identities are deliberately left unmatched rather than guessed.
    """
    chart = load_analytics_base()
    if chart.empty or not {"canonical_song_id", "title", "artist"}.issubset(chart.columns):
        return {}, {}, {}

    pair_ids: dict[str, set[int]] = {}
    title_ids: dict[str, set[int]] = {}
    for row in chart[["canonical_song_id", "title", "artist"]].itertuples(index=False, name=None):
        raw_id, title, artist = row
        if pd.isna(raw_id) or title is None:
            continue
        try:
            canonical_id = int(raw_id)
        except (TypeError, ValueError, OverflowError):
            continue
        title_key = normalize_search_text(title)
        artist_key = normalize_search_text(artist)
        if not title_key:
            continue
        title_ids.setdefault(title_key, set()).add(canonical_id)
        if artist_key:
            pair_ids.setdefault(f"{title_key}||{artist_key}", set()).add(canonical_id)

    pair_lookup = {key: next(iter(ids)) for key, ids in pair_ids.items() if len(ids) == 1}
    title_lookup = {key: next(iter(ids)) for key, ids in title_ids.items() if len(ids) == 1}

    conn = get_connection()
    tables = {
        row[0]
        for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    if "song_metadata" not in tables:
        return pair_lookup, title_lookup, {}

    metadata_columns = {
        row[1] for row in conn.execute('PRAGMA table_info("song_metadata")').fetchall()
    }
    preferred_columns = [
        "release_year",
        "release_year_source",
        "year_review_status",
        "genre",
        "genre_source",
        "genre_evidence_status",
    ]
    selected_columns = [column for column in preferred_columns if column in metadata_columns]
    if not selected_columns:
        return pair_lookup, title_lookup, {}

    select_sql = ", ".join(["canonical_song_id", *selected_columns])
    rows = conn.execute(f"SELECT {select_sql} FROM song_metadata").fetchall()
    metadata_by_id: dict[int, dict[str, object]] = {}
    for row in rows:
        values = dict(row)
        try:
            canonical_id = int(values.pop("canonical_song_id"))
        except (TypeError, ValueError, OverflowError):
            continue
        metadata_by_id[canonical_id] = values
    return pair_lookup, title_lookup, metadata_by_id


def _quick_feat_metadata_values(song: object, artist: object) -> dict[str, str]:
    pair_lookup, title_lookup, metadata_by_id = _quick_chart_feat_metadata_index()
    title_key = normalize_search_text(song)
    artist_key = normalize_search_text(artist)
    if not title_key:
        canonical_id = None
    else:
        canonical_id = pair_lookup.get(f"{title_key}||{artist_key}") if artist_key else None
        if canonical_id is None:
            canonical_id = title_lookup.get(title_key)
    metadata = metadata_by_id.get(canonical_id, {}) if canonical_id is not None else {}

    def display(field: str) -> str:
        value = _metadata_display_value(metadata.get(field), field)
        if field == "genre_evidence_status" and value != "—":
            return {
                "track": "Track",
                "release_fallback": "Release fallback",
                "artist_fallback": "Artist fallback",
                "missing": "Missing",
            }.get(value, value.replace("_", " ").title())
        return value

    return {
        "Release Year": display("release_year"),
        "Year Review": display("year_review_status"),
        "Year Source": display("release_year_source"),
        "Genre": display("genre"),
        "Genre Level": display("genre_evidence_status"),
        "Genre Source": display("genre_source"),
    }


def _attach_quick_chart_feat_metadata(df: pd.DataFrame) -> pd.DataFrame:
    """Append metadata to unambiguous single-song rows in a Chart Feats result."""
    if df.empty:
        return df

    # The first pair is the standard single-song row. The second pair is used by
    # the "Songs blocked at #2" feat, which compares two separate songs.
    pair_specs = [
        ("Song", "Artist", ""),
        ("song", "artist", ""),
        ("Blocked Song", "Blocked Artist", "Blocked "),
        ("Blocker Song", "Blocker Artist", "Blocker "),
    ]
    usable_pairs = [
        (song_col, artist_col, prefix)
        for song_col, artist_col, prefix in pair_specs
        if song_col in df.columns and artist_col in df.columns
    ]
    if not usable_pairs:
        return df

    out = df.copy()
    for song_col, artist_col, prefix in usable_pairs:
        fields = ["Release Year", "Year Review", "Year Source", "Genre", "Genre Level", "Genre Source"]
        values = [
            _quick_feat_metadata_values(song, artist)
            for song, artist in zip(out[song_col].tolist(), out[artist_col].tolist())
        ]
        for field in fields:
            column_name = f"{prefix}{field}" if prefix else field
            out[column_name] = [item[field] for item in values]
    return out


def _display_quick_chart_feat_table(df: pd.DataFrame, columns: list[str] | None = None) -> None:
    """Display a Chart Feats table with its available song metadata fields."""
    enriched = _attach_quick_chart_feat_metadata(df)
    metadata_columns = [
        column for column in enriched.columns
        if column in {
            "Release Year", "Year Review", "Year Source", "Genre", "Genre Level", "Genre Source",
            "Blocked Release Year", "Blocked Year Review", "Blocked Year Source", "Blocked Genre", "Blocked Genre Level", "Blocked Genre Source",
            "Blocker Release Year", "Blocker Year Review", "Blocker Year Source", "Blocker Genre", "Blocker Genre Level", "Blocker Genre Source",
        }
    ]
    if metadata_columns:
        st.caption(
            "Song metadata is appended where a chart-feat row identifies one unambiguous canonical song. "
            "Year review and genre evidence level remain separate; artist-level genre fallbacks are labeled. "
            "Rows without an unambiguous metadata match show —."
        )
        if columns is not None:
            columns = list(dict.fromkeys([*columns, *metadata_columns]))
    _display_df(enriched, columns)


def _quick_chart_feat_year_options() -> list[str]:
    years: set[int] = set()
    for value in load_chart_dates():
        try:
            years.add(int(str(value)[:4]))
        except Exception:
            continue
    return ["All years"] + [str(y) for y in sorted(years, reverse=True)]


def _filter_quick_chart_feat_year(df: pd.DataFrame, selected_year: str, date_col: str = "Chart Date") -> pd.DataFrame:
    if df.empty or date_col not in df.columns:
        return df
    out = df.copy()
    parsed_dates = pd.to_datetime(out[date_col], errors="coerce")
    if selected_year != "All years":
        out = out.loc[parsed_dates.dt.year.eq(int(selected_year))].copy()
        parsed_dates = pd.to_datetime(out[date_col], errors="coerce")
        out = out.assign(_quick_feat_sort_date=parsed_dates).sort_values(
            ["_quick_feat_sort_date"],
            ascending=[True],
            kind="mergesort",
        ).drop(columns=["_quick_feat_sort_date"])
    else:
        out = out.assign(_quick_feat_sort_date=parsed_dates).sort_values(
            ["_quick_feat_sort_date"],
            ascending=[False],
            kind="mergesort",
        ).drop(columns=["_quick_feat_sort_date"])
    if date_col in out.columns:
        out[date_col] = pd.to_datetime(out[date_col], errors="coerce").dt.strftime("%Y-%m-%d")
    return out.reset_index(drop=True)

def render_quick_chart_feats() -> None:
    feat_category = st.selectbox(
        "Feat category",
        list(QUICK_CHART_FEAT_CATEGORIES.keys()),
        key="quick_feats_category",
    )
    feat_view = st.selectbox(
        "View",
        QUICK_CHART_FEAT_CATEGORIES[feat_category],
        key=f"quick_feats_view_{feat_category}",
    )

    uses_full_history = feat_view == "Most consecutive weeks at #1 by year"
    uses_year_dropdown = feat_view in {
        "#1 songs during holiday weeks",
        "Artists who replaced themselves at #1",
        "Artists with #1 and Top Debut in the same week",
        "Artists with lead and featured songs both in the Top 10",
    }

    same_position_mode = None
    if feat_view == "Most weeks at same position":
        same_position_mode = st.radio(
            "Same-position view",
            ["Overall weeks", "Most consecutive weeks"],
            horizontal=True,
            key="quick_feats_same_position_mode",
        )

    uses_position_slider = feat_view == "Most weeks at same position"
    uses_no_rows_slider = feat_view in {
        "Songs gaining from a selected position to #1",
        "Songs falling from #1 to a selected position",
    }
    if uses_full_history or uses_year_dropdown or uses_position_slider or uses_no_rows_slider:
        limit = 1000000
    else:
        limit = st.slider("Rows", 10, 500, 100, 10, key=f"quick_feats_limit_{feat_category}")

    selected_position = None
    if uses_position_slider:
        selected_position = st.slider(
            "Position",
            1,
            40,
            1,
            1,
            key="quick_feats_same_position_position",
        )

    selected_year = "All years"
    if uses_year_dropdown:
        selected_year = st.selectbox(
            "Year",
            _quick_chart_feat_year_options(),
            key=f"quick_feats_year_{feat_view}",
        )
        st.caption("All years sorts latest-to-earliest; selected years sort earliest-to-latest.")

    if feat_category == "Metadata":
        st.markdown(f"**{feat_view}**")
        if feat_view == "Track-level genre performance":
            st.caption("Uses only song-level track genre evidence. Release-level and artist-level fallback genres are excluded from this view.")
        elif feat_view == "Release-level genre fallback performance":
            st.caption("Uses release-level genre fallback only; these values are not treated as track-level classifications.")
        elif feat_view == "Artist-level genre fallback performance":
            st.caption("Uses artist-level genre fallback only; these values describe the artist, not necessarily the individual track.")
        elif feat_view in {"Oldest releases to chart", "Newest releases to chart"}:
            st.caption("Release year, review status, and source are shown together so provisional and manually verified years remain distinguishable.")
        else:
            st.caption("Groups chart performance by the song's original release decade. Songs without a stored release year are excluded.")
        metadata_feat_table = build_quick_metadata_feat(feat_view, limit)
        if metadata_feat_table.empty:
            st.info("No matching metadata-backed chart feats are available for this view.")
        else:
            _display_df(metadata_feat_table)
        return

    if feat_view == "Songs gaining from a selected position to #1":
        start_position = st.slider("Starting position", 2, 40, 2, 1, key="quick_to_num1_start")
        st.markdown(f"**Songs gaining from #{start_position} to #1**")
        _display_quick_chart_feat_table(build_quick_from_position_to_num1(start_position, limit))
    elif feat_view == "Songs falling from #1 to a selected position":
        target_position = st.slider("Ending position", 2, 40, 2, 1, key="quick_from_num1_end")
        st.markdown(f"**Songs falling from #1 to #{target_position}**")
        _display_quick_chart_feat_table(build_quick_from_num1_to_position(target_position, limit))
    elif feat_view == "Most consecutive weeks at #1 by year":
        st.markdown("**Most consecutive weeks at #1 by year**")
        _display_quick_chart_feat_table(build_quick_num1_runs_by_year())
    elif feat_view == "Songs debuting at X position that eventually reached #1":
        debut_position = st.slider("Debut position", 1, 40, 1, 1, key="quick_debut_to_num1_start")
        st.markdown(f"**Songs debuting at #{debut_position} that eventually reached #1**")
        _display_quick_chart_feat_table(build_quick_debut_position_to_num1(debut_position, limit))
    elif feat_view == "Artist-exclusive Top 2–5":
        st.markdown("**Artist-exclusive Top 2–5**")
        st.caption("Top 2 means an artist appears on both #1 and #2; Top 3 means #1–#3 only; Top 4 means #1–#4 only; Top 5 means #1–#5. Lead and featured/GUEST appearances count.")
        _display_quick_chart_feat_table(build_quick_artist_exclusive_top25(limit))
    elif feat_view == "Showing Life":
        showing_life_view = st.radio(
            "Showing Life view",
            ["Strict Showing Life", "Near-Misses", "All Showing Life Gains"],
            horizontal=True,
            key="quick_showing_life_view",
        )
        showing_life = build_showing_life_events()
        if showing_life.empty:
            st.info("No Showing Life Gain events were found.")
        else:
            strict = showing_life.loc[showing_life["fail_count"].eq(0)].copy()
            near_one = showing_life.loc[showing_life["fail_count"].eq(1)].copy()
            if showing_life_view == "Strict Showing Life":
                table = strict.sort_values(["showing_life_date", "song", "artist"], ascending=[False, True, True]).head(limit)
                st.caption("Strict Showing Life requires a #11–40 debut, an initial #6–24 peak before the bottom-third collapse, and the ultimate peak within three chart weeks of the gain. The gain itself must be an initial-run #31–40 → #1–10 jump at least five chart weeks after debut.")
            elif showing_life_view == "Near-Misses":
                table = near_one.sort_values(["showing_life_date", "song", "artist"], ascending=[False, True, True]).head(limit)
                st.caption("One-rule near-misses: Showing Life Gain events that miss exactly one strict rule.")
            else:
                table = showing_life.sort_values(["showing_life_date", "song", "artist"], ascending=[False, True, True]).head(limit)
                st.caption("All Showing Life Gain events, including strict matches and near-misses.")
            _display_quick_chart_feat_table(table, [
                "song", "artist", "showing_life_date", "from_position", "showing_life_position",
                "gain", "weeks_after_debut", "debut_date", "debut_position", "initial_peak",
                "collapse_date", "ultimate_peak", "ultimate_peak_date", "fail_count", "failures",
            ])
    else:
        internal_view = feat_view
        if feat_view == "Most weeks at #2 without reaching #1":
            mode = st.radio("#2 view", ["Overall weeks", "Most consecutive weeks"], horizontal=True, key="quick_feats_num2_mode")
            internal_view = "Most consecutive weeks at #2 without reaching #1" if mode == "Most consecutive weeks" else feat_view
        elif feat_view == "Most consecutive gaining weeks":
            mode = st.radio("Gaining streak view", ["Overall", "Ahead of ultimate peak"], horizontal=True, key="quick_feats_gain_mode")
            internal_view = "Most consecutive gaining weeks before ultimate peak" if mode == "Ahead of ultimate peak" else feat_view
        elif feat_view == "Most consecutive holding weeks":
            mode = st.radio("Holding streak view", ["Overall", "Non-#1 holding streaks"], horizontal=True, key="quick_feats_hold_mode")
            internal_view = "Most consecutive non-#1 holding weeks" if mode == "Non-#1 holding streaks" else feat_view
        elif feat_view == "Artists with the most consecutive week reigns at #1":
            mode = st.radio(
                "Artist #1 reign view",
                ["Consecutive #1 weeks", "2+ week reigns at #1"],
                horizontal=True,
                key="quick_feats_artist_num1_reign_mode",
            )
            internal_view = "Artists with the most 2+ week reigns at #1" if mode == "2+ week reigns at #1" else feat_view
        elif feat_view == "Most weeks at same position":
            internal_view = "Most consecutive weeks at same position" if same_position_mode == "Most consecutive weeks" else feat_view
        st.markdown(f"**{feat_view}**")
        feat_df = build_quick_chart_feat(internal_view, limit)
        if uses_position_slider and selected_position is not None and "Position" in feat_df.columns:
            feat_df = feat_df.loc[pd.to_numeric(feat_df["Position"], errors="coerce").eq(selected_position)].copy()
        if uses_year_dropdown:
            feat_df = _filter_quick_chart_feat_year(feat_df, selected_year)
        if feat_view == "#1 songs during holiday weeks":
            st.caption("Holiday week = the Monday-Sunday calendar week containing one or more tracked major U.S. holidays.")
        _display_quick_chart_feat_table(feat_df)



@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_top_summer_songs(selected_year: str, scope: str, limit: int) -> pd.DataFrame:
    df = _summer_song_base()
    if df.empty:
        return pd.DataFrame()
    if selected_year != "All years":
        df = df.loc[df["summer_year"].eq(int(selected_year))].copy()
        scope = "Best single summer"
    if df.empty:
        return pd.DataFrame()

    if scope == "Lifetime summer total":
        agg = _aggregate_summer_songs(df, ["song_key"])
        return _format_summer_song_table(agg, include_year=False).head(limit)

    yearly = _aggregate_summer_songs(df, ["song_key", "summer_year"])
    if selected_year == "All years":
        yearly = yearly.sort_values(
            ["song_key", "summer_points", "num1_weeks", "top10_weeks", "summer_weeks", "peak", "last_summer_week"],
            ascending=[True, False, False, False, False, True, False],
        ).drop_duplicates("song_key", keep="first")
        include_year = True
    else:
        include_year = False
    return _format_summer_song_table(yearly, include_year=include_year).head(limit)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_summer_num1_songs(selected_year: str, limit: int) -> pd.DataFrame:
    df = _summer_song_base()
    if df.empty:
        return pd.DataFrame()
    df = df.loc[df["position"].eq(1)].copy()
    if selected_year != "All years":
        df = df.loc[df["summer_year"].eq(int(selected_year))].copy()
    if df.empty:
        return pd.DataFrame()

    out = df.sort_values(["chart_date", "position", "title"], ascending=[False, True, True]).copy()
    for col in ["chart_date"]:
        if col in out.columns:
            out[col] = pd.to_datetime(out[col], errors="coerce").dt.strftime("%Y-%m-%d")

    cols = []
    if selected_year == "All years" and "summer_year" in out.columns:
        cols.append("summer_year")
    cols += [
        "chart_date", "position", "last_week_position", "weeks_on_chart",
        "title", "artist", "lead_artist", "featured_artist", "derived_marker",
    ]
    out = out[[c for c in cols if c in out.columns]].copy()
    rename = {
        "summer_year": "Summer Year",
        "chart_date": "Chart Date",
        "position": "Position",
        "last_week_position": "Last Week",
        "weeks_on_chart": "Weeks",
        "title": "Song",
        "artist": "Artist",
        "lead_artist": "Lead Artist",
        "featured_artist": "Featured Artist",
        "derived_marker": "Marker",
    }
    out = out.rename(columns=rename)
    # Streamlit/PyArrow dislikes columns that mix integers with display strings
    # (for example, int ranks plus an em dash for missing values). Keep these
    # display-only columns consistently string-typed.
    if "Last Week" in out.columns:
        out["Last Week"] = out["Last Week"].map(lambda v: "—" if pd.isna(v) else str(int(v)))
    if "Weeks" in out.columns:
        out["Weeks"] = out["Weeks"].map(lambda v: "—" if pd.isna(v) else str(int(v)))
    return out.head(limit)


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_summer_year_champions() -> pd.DataFrame:
    df = _summer_song_base()
    if df.empty:
        return pd.DataFrame()
    yearly = _aggregate_summer_songs(df, ["song_key", "summer_year"])
    if yearly.empty:
        return pd.DataFrame()
    champions = (
        yearly.sort_values(
            ["summer_year", "summer_points", "num1_weeks", "top10_weeks", "summer_weeks", "peak", "last_summer_week", "song"],
            ascending=[False, False, False, False, False, True, False, True],
        )
        .drop_duplicates("summer_year", keep="first")
        .sort_values("summer_year", ascending=False)
        .reset_index(drop=True)
    )
    out = _format_summer_song_table(champions, include_year=True)
    if "Rank" in out.columns:
        out = out.drop(columns=["Rank"])
    return out


def render_quick_seasonal_tables() -> None:
    seasonal_view = st.radio(
        "Seasonal view",
        ["Top Summer Songs", "Summer #1 songs", "Summer by Year Champions"],
        horizontal=True,
        key="quick_seasonal_view",
    )
    years = load_quick_summer_years()
    if not years:
        st.info("No June 1-August 31 chart rows are available yet.")
        return

    if seasonal_view == "Summer by Year Champions":
        st.markdown("**Summer by Year Champions**")
        st.caption("Summer is June 1 through August 31. Scoring uses rank points plus #1, Top 5, and Top 10 bonuses.")
        _display_df(build_quick_summer_year_champions())
        return

    controls = st.columns([1.0, 1.35, 1.0])
    year_options = ["All years"] + [str(y) for y in years]
    selected_year = controls[0].selectbox("Year", year_options, key="quick_summer_year")
    if selected_year == "All years":
        scope = controls[1].radio(
            "Song span mode",
            ["Best single summer", "Lifetime summer total"],
            horizontal=False,
            key="quick_summer_scope",
        )
    else:
        scope = "Best single summer"
        controls[1].caption("Selected-year view uses that single summer only.")
    if selected_year == "All years":
        limit = int(controls[2].slider("Rows", 10, 500, 100, 10, key="quick_summer_limit"))
    else:
        limit = int(controls[2].slider("Rows", 10, 100, 100, 10, key="quick_summer_limit_year"))

    if seasonal_view == "Top Summer Songs":
        st.markdown("**Top Summer Songs**")
        st.caption("Summer is June 1 through August 31. Score = (41 - position) + 20 for #1 + 8 for Top 5 + 4 for Top 10.")
        _display_df(build_quick_top_summer_songs(selected_year, scope, limit))
    else:
        st.markdown("**Summer #1 songs**")
        st.caption("Songs that reached #1 during summer chart weeks.")
        _display_df(build_quick_summer_num1_songs(selected_year, limit))


# -----------------------------------------------------------------------------
# Quick tables: Records Sheet (current record holders only)
# -----------------------------------------------------------------------------


def _records_date(value: object) -> str:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return "—"
    try:
        return pd.to_datetime(value).strftime("%Y-%m-%d")
    except Exception:
        text = "" if value is None else str(value).strip()
        return text[:10] if text else "—"


def _records_int(value: object) -> int | None:
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    try:
        return int(round(float(value)))
    except Exception:
        return None


def _records_weeks(value: object) -> str:
    iv = _records_int(value)
    if iv is None:
        return "—"
    return f"{iv:,} week" if iv == 1 else f"{iv:,} weeks"


def _records_count(value: object) -> str:
    iv = _records_int(value)
    return "—" if iv is None else f"{iv:,}"


def _records_move(value: object) -> str:
    iv = _records_int(value)
    return "—" if iv is None else f"{iv:+,} positions"


def _records_positions(value: object) -> str:
    iv = _records_int(value)
    if iv is None:
        return "—"
    return f"{iv:,} position" if iv == 1 else f"{iv:,} positions"


def _records_position(value: object) -> str:
    iv = _records_int(value)
    return "—" if iv is None else f"#{iv}"


def _records_span(start_value: object, end_value: object | None = None) -> str:
    start = _records_date(start_value)
    end = _records_date(end_value) if end_value is not None else "—"
    if end_value is None or end == "—" or start == end:
        return start
    if start == "—":
        return end
    return f"{start} – {end}"


def _records_join_unique(values: Iterable[object], max_items: int = 4) -> str:
    out: list[str] = []
    seen: set[str] = set()
    for value in values:
        text = "" if value is None or (isinstance(value, float) and pd.isna(value)) else str(value).strip()
        if not text or text == "—" or text in seen:
            continue
        out.append(text)
        seen.add(text)
    if not out:
        return "—"
    if len(out) > max_items:
        return "; ".join(out[:max_items]) + f"; +{len(out) - max_items} more"
    return "; ".join(out)


def _records_song_holder(row: pd.Series | dict[str, object]) -> str:
    song = str(row.get("Song", row.get("title", row.get("song", ""))) or "").strip()
    artist = str(row.get("Artist", row.get("artist", "")) or "").strip()
    if song and artist:
        return f"{song} — {artist}"
    return song or artist or "—"


def _records_artist_holder(row: pd.Series | dict[str, object]) -> str:
    return str(row.get("Artist", row.get("artist", "")) or "—").strip() or "—"


def _records_chart_week_holder(row: pd.Series | dict[str, object]) -> str:
    return _records_date(row.get("Chart Date", row.get("chart_date", "")))


def _records_tied_rows(df: pd.DataFrame, value_col: str, highest: bool = True, require_positive: bool = True) -> tuple[pd.DataFrame, object]:
    if df.empty or value_col not in df.columns:
        return pd.DataFrame(), None
    working = df.copy()
    working["__record_value"] = pd.to_numeric(working[value_col], errors="coerce")
    working = working.dropna(subset=["__record_value"])
    if require_positive:
        working = working.loc[working["__record_value"] > 0].copy()
    if working.empty:
        return pd.DataFrame(), None
    target = working["__record_value"].max() if highest else working["__record_value"].min()
    winners = working.loc[working["__record_value"].eq(target)].copy()
    return winners, target


def _records_append(
    rows: list[dict[str, object]],
    category: str,
    record: str,
    df: pd.DataFrame,
    value_col: str,
    holder_func,
    value_func=_records_count,
    date_func=None,
    notes_func=None,
    highest: bool = True,
    require_positive: bool = True,
) -> None:
    winners, target = _records_tied_rows(df, value_col, highest=highest, require_positive=require_positive)
    if winners.empty:
        return
    holder_text = _records_join_unique((holder_func(row) for _, row in winners.iterrows()))
    date_text = _records_join_unique((date_func(row) for _, row in winners.iterrows())) if date_func else "—"
    notes_text = _records_join_unique((notes_func(row) for _, row in winners.iterrows()), max_items=3) if notes_func else ""
    if len(winners) > 1:
        tie_note = f"Tied holders: {len(winners):,}"
        notes_text = f"{notes_text}; {tie_note}" if notes_text and notes_text != "—" else tie_note
    rows.append({
        "Category": category,
        "Record": record,
        "Holder": holder_text,
        "Value": value_func(target),
        "Date / Span": date_text,
        "Notes": notes_text or "—",
        "Tied Holders": int(len(winners)),
    })


def _records_empty_df() -> pd.DataFrame:
    return pd.DataFrame(columns=["Category", "Record", "Holder", "Value", "Date / Span", "Notes", "Tied Holders"])


def _records_selected_categories(selected_category: str) -> set[str]:
    categories = {"Songs", "Artists", "Movement", "Chart weeks", "Chart years"}
    selected_category = (selected_category or "Songs").strip()
    if selected_category == "All records":
        return categories
    if selected_category in categories:
        return {selected_category}
    return {"Songs"}


def _records_first_top10_rows(chart: pd.DataFrame) -> pd.DataFrame:
    if chart.empty:
        return pd.DataFrame()
    ordered = chart.sort_values(["song_key", "chart_date", "position", "entry_id"]).copy()
    ordered["song_week_index"] = ordered.groupby("song_key", dropna=False).cumcount()
    first_rows = (
        ordered.drop_duplicates("song_key", keep="first")
        [["song_key", "title", "artist", "chart_date", "position"]]
        .rename(columns={
            "title": "Song",
            "artist": "Artist",
            "chart_date": "Debut Date",
            "position": "Debut Position",
        })
    )
    first_top10 = (
        ordered.loc[pd.to_numeric(ordered["position"], errors="coerce").le(10)]
        .drop_duplicates("song_key", keep="first")
        [["song_key", "chart_date", "position", "song_week_index"]]
        .rename(columns={
            "chart_date": "First Top 10 Week",
            "position": "First Top 10 Position",
            "song_week_index": "Weeks Before Top 10",
        })
    )
    peaks = ordered.groupby("song_key", dropna=False)["position"].min().reset_index(name="Peak")
    out = first_rows.merge(first_top10, on="song_key", how="inner").merge(peaks, on="song_key", how="left")
    out = out.loc[pd.to_numeric(out["Weeks Before Top 10"], errors="coerce").gt(0)].copy()
    return out


def _records_song_run_rows(chart: pd.DataFrame, date_index: dict[pd.Timestamp, int]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Return compact song-run summaries used by the Records Sheet.

    This replaces several expensive leaderboard builders with a single pass per song.
    """
    separate_rows: list[dict[str, object]] = []
    same_position_rows: list[dict[str, object]] = []
    initial_run_rows: list[dict[str, object]] = []
    gap_rows: list[dict[str, object]] = []

    if chart.empty:
        return pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), pd.DataFrame()

    def _count_runs(flags: list[bool], idxs: list[int]) -> int:
        runs = 0
        in_run = False
        prev_idx = None
        for flag, cur_idx in zip(flags, idxs):
            consecutive = prev_idx is not None and cur_idx == prev_idx + 1
            if flag:
                if not in_run or not consecutive:
                    runs += 1
                in_run = True
            else:
                in_run = False
            prev_idx = cur_idx
        return int(runs)

    for _, g in chart.groupby("song_key", sort=False):
        g = g.sort_values(["chart_date", "position", "entry_id"]).copy()
        if g.empty:
            continue
        # Avoid leading-underscore column names here: pandas.itertuples() renames
        # those attributes, so row.__idx is not available on some versions.
        g["chart_index"] = pd.to_datetime(g["chart_date"], errors="coerce").map(date_index)
        g = g.dropna(subset=["chart_index"])
        if g.empty:
            continue
        g["chart_index"] = g["chart_index"].astype(int)

        title = g["title"].iloc[0]
        artist = g["artist"].iloc[0]
        idxs = g["chart_index"].tolist()
        positions = pd.to_numeric(g["position"], errors="coerce").astype(int).tolist()

        top10_runs = _count_runs([p <= 10 for p in positions], idxs)
        num1_runs = _count_runs([p == 1 for p in positions], idxs)
        separate_rows.append({
            "Song": title,
            "Artist": artist,
            "Top 10 Runs": top10_runs,
            "#1 Runs": num1_runs,
            "Top 10 Weeks": int((pd.to_numeric(g["position"], errors="coerce") <= 10).sum()),
            "#1 Weeks": int((pd.to_numeric(g["position"], errors="coerce") == 1).sum()),
            "Chart Weeks": int(len(g)),
            "Peak": int(pd.to_numeric(g["position"], errors="coerce").min()),
            "First Week": g["chart_date"].iloc[0],
            "Last Week": g["chart_date"].iloc[-1],
        })

        # Initial run before the song's first gap/re-entry.
        initial_len = 1
        for prev_idx, cur_idx in zip(idxs, idxs[1:]):
            if cur_idx == prev_idx + 1:
                initial_len += 1
            else:
                break
        initial_g = g.iloc[:initial_len]
        initial_run_rows.append({
            "Song": title,
            "Artist": artist,
            "Initial Run Weeks": int(initial_len),
            "Initial Run Start": initial_g["chart_date"].iloc[0],
            "Initial Run End": initial_g["chart_date"].iloc[-1],
            "Initial Peak": int(pd.to_numeric(initial_g["position"], errors="coerce").min()),
            "Returned After Initial Run": "Yes" if len(g) > initial_len else "No",
        })

        # Longest gap between consecutive appearances.
        best_gap = 0
        best_prev_date = None
        best_return_date = None
        for prev_idx, cur_idx, prev_date, cur_date in zip(idxs, idxs[1:], g["chart_date"].tolist(), g["chart_date"].tolist()[1:]):
            gap = int(cur_idx - prev_idx - 1)
            if gap > best_gap:
                best_gap = gap
                best_prev_date = prev_date
                best_return_date = cur_date
        if best_gap > 0:
            gap_rows.append({
                "Song": title,
                "Artist": artist,
                "Gap Weeks": int(best_gap),
                "Previous Appearance": best_prev_date,
                "Return Appearance": best_return_date,
            })

        # Total and consecutive weeks at the same position, computed in one scan.
        total_by_position = pd.Series(positions).value_counts().to_dict()
        best_by_position: dict[int, tuple[int, object, object]] = {}
        cur_pos = None
        cur_len = 0
        cur_start = None
        prev_idx = None
        prev_date = None

        def _finalize_position_run(pos: int | None, length: int, start: object, end: object) -> None:
            if pos is None or length <= 0:
                return
            old = best_by_position.get(pos)
            if old is None or length > old[0]:
                best_by_position[pos] = (int(length), start, end)

        for row in g.itertuples(index=False):
            pos = _records_int(getattr(row, "position"))
            cur_idx = int(getattr(row, "chart_index"))
            cur_date = getattr(row, "chart_date")
            if pos == cur_pos and prev_idx is not None and cur_idx == prev_idx + 1:
                cur_len += 1
            else:
                _finalize_position_run(cur_pos, cur_len, cur_start, prev_date)
                cur_pos = pos
                cur_len = 1
                cur_start = cur_date
            prev_idx = cur_idx
            prev_date = cur_date
        _finalize_position_run(cur_pos, cur_len, cur_start, prev_date)

        for pos, total_weeks in total_by_position.items():
            best_len, streak_start, streak_end = best_by_position.get(int(pos), (0, None, None))
            same_position_rows.append({
                "Song": title,
                "Artist": artist,
                "Position": int(pos),
                "Weeks at Position": int(total_weeks),
                "Consecutive Weeks at Position": int(best_len),
                "Streak Start": streak_start,
                "Streak End": streak_end,
                "Chart Weeks": int(len(g)),
                "Peak": int(pd.to_numeric(g["position"], errors="coerce").min()),
            })

    return pd.DataFrame(separate_rows), pd.DataFrame(same_position_rows), pd.DataFrame(initial_run_rows), pd.DataFrame(gap_rows)


def _records_artist_streak_rows(artist_presence: pd.DataFrame, count_col: str, record_col: str, date_index: dict[pd.Timestamp, int]) -> pd.DataFrame:
    rows: list[dict[str, object]] = []
    if artist_presence.empty or count_col not in artist_presence.columns:
        return pd.DataFrame(rows)

    for artist_key, g in artist_presence.groupby("artist_key", dropna=True, sort=False):
        g = g.sort_values(["chart_date", "artist"]).copy()
        best = cur = 0
        cur_start = best_start = best_end = None
        prev_date = None
        max_entries_in_streak = 0
        best_max_entries = 0
        for row in g.itertuples(index=False):
            cur_date = pd.to_datetime(getattr(row, "chart_date"))
            qualifies = int(getattr(row, count_col, 0) or 0) > 0
            consecutive = prev_date is not None and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
            if qualifies:
                if cur > 0 and consecutive:
                    cur += 1
                else:
                    cur = 1
                    cur_start = cur_date
                    max_entries_in_streak = 0
                max_entries_in_streak = max(max_entries_in_streak, int(getattr(row, count_col, 0) or 0))
                if cur > best:
                    best = cur
                    best_start = cur_start
                    best_end = cur_date
                    best_max_entries = max_entries_in_streak
            else:
                cur = 0
                cur_start = None
                max_entries_in_streak = 0
            prev_date = cur_date
        if best > 0:
            artist_vals = g["artist"].dropna().astype(str)
            fallback_artist = artist_vals.mode().iloc[0] if not artist_vals.empty else str(artist_key)
            rows.append({
                "Artist": preferred_artist_display(artist_key, fallback_artist),
                record_col: int(best),
                "Start": best_start,
                "End": best_end,
                "Max Entries in Streak": int(best_max_entries),
            })
    return pd.DataFrame(rows)


def _records_artist_num1_reigns_rows(chart: pd.DataFrame, date_index: dict[pd.Timestamp, int]) -> pd.DataFrame:
    """Compute artists with the most 2+ week #1 song reigns without invoking Chart Feats."""
    if chart.empty:
        return pd.DataFrame()
    num1 = chart.loc[pd.to_numeric(chart["position"], errors="coerce").eq(1)].copy()
    if num1.empty:
        return pd.DataFrame()
    credits = build_artist_credit_rows(num1)
    if credits.empty:
        return pd.DataFrame()
    credits = credits.drop_duplicates(subset=["artist_key", "song_key", "chart_date"]).copy()
    credits["chart_date"] = pd.to_datetime(credits["chart_date"], errors="coerce")
    credits = credits.dropna(subset=["chart_date", "artist_key", "song_key"])
    if credits.empty:
        return pd.DataFrame()

    artist_names = (
        credits.groupby("artist_key", dropna=True)["artist"]
        .agg(lambda s: s.dropna().astype(str).mode().iloc[0] if not s.dropna().empty else "")
        .to_dict()
    )
    stats: dict[str, dict[str, object]] = {}

    for (artist_key, song_key), g in credits.groupby(["artist_key", "song_key"], dropna=True):
        g = g.sort_values("chart_date").copy()
        dates = g["chart_date"].tolist()
        if not dates:
            continue
        cur_len = 0
        cur_start = None
        prev_date = None

        def _finalize(length: int, start: object, end: object) -> None:
            if length < 2:
                return
            rec = stats.setdefault(str(artist_key), {
                "Artist": preferred_artist_display(artist_key, artist_names.get(artist_key, str(artist_key))),
                "2+ Week #1 Reigns": 0,
                "Longest #1 Reign": 0,
                "Total Weeks in 2+ Week Reigns": 0,
                "Latest 2+ Week Reign": "—",
                "__latest_end": pd.Timestamp.min,
            })
            rec["2+ Week #1 Reigns"] = int(rec["2+ Week #1 Reigns"]) + 1
            rec["Longest #1 Reign"] = max(int(rec["Longest #1 Reign"]), int(length))
            rec["Total Weeks in 2+ Week Reigns"] = int(rec["Total Weeks in 2+ Week Reigns"]) + int(length)
            end_ts = pd.to_datetime(end)
            if end_ts > rec["__latest_end"]:
                rec["__latest_end"] = end_ts
                rec["Latest 2+ Week Reign"] = _records_span(start, end)

        for cur_date in dates:
            consecutive = prev_date is not None and date_index.get(cur_date) == date_index.get(prev_date, -999) + 1
            if cur_len > 0 and consecutive:
                cur_len += 1
            else:
                _finalize(cur_len, cur_start, prev_date)
                cur_len = 1
                cur_start = cur_date
            prev_date = cur_date
        _finalize(cur_len, cur_start, prev_date)

    if not stats:
        return pd.DataFrame()
    out = pd.DataFrame(stats.values()).drop(columns=["__latest_end"], errors="ignore")
    return out


def _records_weekly_summary_fast(chart: pd.DataFrame) -> pd.DataFrame:
    if chart.empty:
        return pd.DataFrame()
    df = chart.copy()
    for col in ["is_debut", "is_reentry", "dropped_out_next_week", "is_up", "is_down", "is_hold", "entered_top10_this_week"]:
        if col not in df.columns:
            df[col] = False
        df[col] = df[col].fillna(False).astype(bool)
    grouped = df.groupby("chart_date", dropna=False)
    out = grouped.agg(
        year=("year", "first"),
        month=("month", "first"),
        debuts=("is_debut", "sum"),
        reentries=("is_reentry", "sum"),
        dropouts=("dropped_out_next_week", "sum"),
        upward_movers=("is_up", "sum"),
        downward_movers=("is_down", "sum"),
        holds=("is_hold", "sum"),
        top10_churn=("entered_top10_this_week", "sum"),
    ).reset_index()
    for col in ["debuts", "reentries", "dropouts", "upward_movers", "downward_movers", "holds", "top10_churn"]:
        out[col] = pd.to_numeric(out[col], errors="coerce").fillna(0).astype(int)
    out["turnover_total"] = out["debuts"] + out["reentries"] + out["dropouts"]
    return out.sort_values("chart_date")


@st.cache_data(show_spinner=False, ttl=CACHE_TTL_SECONDS, max_entries=CACHE_MAX_ENTRIES)
def build_quick_records_sheet(selected_category: str = "Songs") -> pd.DataFrame:
    selected_categories = _records_selected_categories(selected_category)
    rows: list[dict[str, object]] = []

    chart = load_analytics_base().copy()
    if chart.empty:
        return _records_empty_df()

    chart["chart_date"] = pd.to_datetime(chart["chart_date"], errors="coerce")
    chart = chart.dropna(subset=["chart_date"])
    if chart.empty:
        return _records_empty_df()

    date_index = _available_date_index(chart)
    songs = pd.DataFrame()

    if "Songs" in selected_categories:
        songs = build_song_summary(chart).copy()
        if not songs.empty:
            for col in ["first_chart_date", "last_chart_date", "peak_date"]:
                if col in songs.columns:
                    songs[col] = pd.to_datetime(songs[col], errors="coerce")

            song_date_span = lambda r: _records_span(r.get("first_chart_date"), r.get("last_chart_date"))
            song_peak_note = lambda r: f"Peak {_records_position(r.get('peak_position'))}; first week {_records_date(r.get('first_chart_date'))}"
            _records_append(rows, "Songs", "Most weeks charted", songs, "total_chart_weeks", _records_song_holder, _records_weeks, song_date_span, song_peak_note)
            _records_append(rows, "Songs", "Most weeks at #1", songs, "num1_weeks", _records_song_holder, _records_weeks, lambda r: _records_date(r.get("peak_date")), lambda r: f"Chart weeks: {_records_count(r.get('total_chart_weeks'))}")
            _records_append(rows, "Songs", "Longest consecutive #1 run", songs, "longest_consecutive_num1_run", _records_song_holder, _records_weeks, lambda r: _records_date(r.get("peak_date")), lambda r: f"Total #1 weeks: {_records_count(r.get('num1_weeks'))}")
            _records_append(rows, "Songs", "Most Top 5 weeks", songs, "top5_weeks", _records_song_holder, _records_weeks, song_date_span, lambda r: f"Peak {_records_position(r.get('peak_position'))}")
            _records_append(rows, "Songs", "Most Top 10 weeks", songs, "top10_weeks", _records_song_holder, _records_weeks, song_date_span, lambda r: f"Peak {_records_position(r.get('peak_position'))}")
            _records_append(rows, "Songs", "Longest consecutive Top 10 run", songs, "longest_consecutive_top10_run", _records_song_holder, _records_weeks, song_date_span, lambda r: f"Total Top 10 weeks: {_records_count(r.get('top10_weeks'))}")
            _records_append(rows, "Songs", "Most re-entries", songs, "reentry_count", _records_song_holder, _records_count, song_date_span, lambda r: f"Chart weeks: {_records_count(r.get('total_chart_weeks'))}")

            num1_wait = songs.loc[pd.to_numeric(songs.get("peak_position"), errors="coerce").eq(1)].copy()
            _records_append(rows, "Songs", "Most weeks before hitting #1", num1_wait, "weeks_to_peak", _records_song_holder, _records_weeks, lambda r: _records_date(r.get("peak_date")), lambda r: f"Debuted {_records_position(r.get('debut_position'))} on {_records_date(r.get('first_chart_date'))}")

            no_num1 = songs.loc[pd.to_numeric(songs.get("peak_position"), errors="coerce").gt(1)].copy()
            _records_append(rows, "Songs", "Longest-running song without reaching #1", no_num1, "total_chart_weeks", _records_song_holder, _records_weeks, song_date_span, lambda r: f"Peak {_records_position(r.get('peak_position'))}")
            no_top10 = songs.loc[pd.to_numeric(songs.get("peak_position"), errors="coerce").gt(10)].copy()
            _records_append(rows, "Songs", "Longest-running song without reaching Top 10", no_top10, "total_chart_weeks", _records_song_holder, _records_weeks, song_date_span, lambda r: f"Peak {_records_position(r.get('peak_position'))}")

        first_top10 = _records_first_top10_rows(chart)
        _records_append(rows, "Songs", "Most weeks before hitting Top 10", first_top10, "Weeks Before Top 10", _records_song_holder, _records_weeks, lambda r: _records_span(r.get("Debut Date"), r.get("First Top 10 Week")), lambda r: f"Debuted {_records_position(r.get('Debut Position'))}; peak {_records_position(r.get('Peak'))}")

        separate_runs, same_position_rows, initial_runs, gap_rows = _records_song_run_rows(chart, date_index)
        _records_append(rows, "Songs", "Longest initial chart run", initial_runs, "Initial Run Weeks", _records_song_holder, _records_weeks, lambda r: _records_span(r.get("Initial Run Start"), r.get("Initial Run End")), lambda r: f"Initial peak {_records_position(r.get('Initial Peak'))}; returned later: {r.get('Returned After Initial Run', '—')}")
        _records_append(rows, "Songs", "Longest gap between appearances", gap_rows, "Gap Weeks", _records_song_holder, _records_weeks, lambda r: _records_span(r.get("Previous Appearance"), r.get("Return Appearance")), lambda r: "Between consecutive chart appearances")
        _records_append(rows, "Songs", "Most separate Top 10 runs", separate_runs, "Top 10 Runs", _records_song_holder, _records_count, lambda r: _records_span(r.get("First Week"), r.get("Last Week")), lambda r: f"Top 10 weeks: {_records_count(r.get('Top 10 Weeks'))}; peak {_records_position(r.get('Peak'))}")
        _records_append(rows, "Songs", "Most separate #1 runs", separate_runs, "#1 Runs", _records_song_holder, _records_count, lambda r: _records_span(r.get("First Week"), r.get("Last Week")), lambda r: f"#1 weeks: {_records_count(r.get('#1 Weeks'))}")
        _records_append(rows, "Songs", "Most weeks at the same position", same_position_rows, "Weeks at Position", _records_song_holder, _records_weeks, lambda r: _records_position(r.get("Position")), lambda r: f"Position {_records_position(r.get('Position'))}; chart weeks: {_records_count(r.get('Chart Weeks'))}")
        _records_append(rows, "Songs", "Most consecutive weeks at the same position", same_position_rows, "Consecutive Weeks at Position", _records_song_holder, _records_weeks, lambda r: _records_span(r.get("Streak Start"), r.get("Streak End")), lambda r: f"Position {_records_position(r.get('Position'))}")

    if "Movement" in selected_categories:
        valid_moves = chart.loc[chart["move"].notna()].copy()
        if not valid_moves.empty:
            _records_append(rows, "Movement", "Biggest single-week climb", valid_moves, "move", _records_song_holder, _records_move, lambda r: _records_date(r.get("chart_date")), lambda r: f"{_records_position(r.get('last_week_position'))} → {_records_position(r.get('position'))}")
            _records_append(rows, "Movement", "Biggest single-week fall", valid_moves, "move", _records_song_holder, _records_move, lambda r: _records_date(r.get("chart_date")), lambda r: f"{_records_position(r.get('last_week_position'))} → {_records_position(r.get('position'))}", highest=False, require_positive=False)
            gains_to_num1 = valid_moves.loc[valid_moves["position"].eq(1) & valid_moves["last_week_position"].gt(1)].copy()
            if not gains_to_num1.empty:
                gains_to_num1["Gain to #1"] = pd.to_numeric(gains_to_num1["last_week_position"], errors="coerce") - 1
            _records_append(rows, "Movement", "Biggest gain to #1", gains_to_num1, "Gain to #1", _records_song_holder, _records_move, lambda r: _records_date(r.get("chart_date")), lambda r: f"{_records_position(r.get('last_week_position'))} → #1")
            falls_from_num1 = valid_moves.loc[valid_moves["last_week_position"].eq(1) & valid_moves["position"].gt(1)].copy()
            if not falls_from_num1.empty:
                falls_from_num1["Fall from #1"] = pd.to_numeric(falls_from_num1["position"], errors="coerce") - 1
            _records_append(rows, "Movement", "Biggest fall from #1", falls_from_num1, "Fall from #1", _records_song_holder, _records_positions, lambda r: _records_date(r.get("chart_date")), lambda r: f"#1 → {_records_position(r.get('position'))}")

        if "dropped_out_next_week" in chart.columns:
            dropouts = chart.loc[chart["dropped_out_next_week"].fillna(False)].copy()
        else:
            dropouts = pd.DataFrame()
        if not dropouts.empty:
            chart_size = chart.groupby("chart_date", dropna=False)["position"].max().rename("chart_size")
            dropouts["chart_size"] = dropouts["chart_date"].map(chart_size)
            dropouts["Drop"] = pd.to_numeric(dropouts["chart_size"], errors="coerce") + 1 - pd.to_numeric(dropouts["position"], errors="coerce")
            _records_append(rows, "Movement", "Biggest drop off the chart", dropouts, "Drop", _records_song_holder, _records_positions, lambda r: _records_span(r.get("chart_date"), r.get("next_chart_date")), lambda r: f"Final on-chart position: {_records_position(r.get('position'))}")

    if "Artists" in selected_categories:
        if songs.empty:
            songs = build_song_summary(chart).copy()
        artist_credits = build_artist_credit_rows(chart)
        artist_presence = build_artist_weekly_presence(artist_credits)
        artists = build_artist_summary(artist_credits, songs, artist_presence) if not artist_credits.empty else pd.DataFrame()

        if not artists.empty:
            artist_span = lambda r: _records_span(r.get("first_chart_date"), r.get("last_chart_date"))
            _records_append(rows, "Artists", "Most #1 songs", artists, "num1_hits", _records_artist_holder, _records_count, lambda r: str(r.get("num1_date_range", "—") or "—"), lambda r: f"Total #1 weeks: {_records_count(r.get('total_num1_weeks'))}")
            _records_append(rows, "Artists", "Most Top 5 hits", artists, "top5_hits", _records_artist_holder, _records_count, artist_span, lambda r: f"#1 songs: {_records_count(r.get('num1_hits'))}")
            _records_append(rows, "Artists", "Most Top 10 hits", artists, "top10_hits", _records_artist_holder, _records_count, artist_span, lambda r: f"#1 songs: {_records_count(r.get('num1_hits'))}")
            _records_append(rows, "Artists", "Most chart entries", artists, "distinct_songs", _records_artist_holder, _records_count, artist_span, lambda r: f"Chart weeks: {_records_count(r.get('total_chart_weeks'))}")
            _records_append(rows, "Artists", "Most cumulative chart weeks", artists, "total_chart_weeks", _records_artist_holder, _records_weeks, artist_span, lambda r: f"Distinct songs: {_records_count(r.get('distinct_songs'))}")
            _records_append(rows, "Artists", "Most cumulative weeks at #1", artists, "total_num1_weeks", _records_artist_holder, _records_weeks, lambda r: str(r.get("num1_date_range", "—") or "—"), lambda r: f"#1 songs: {_records_count(r.get('num1_hits'))}")
            _records_append(rows, "Artists", "Most cumulative Top 10 weeks", artists, "total_top10_weeks", _records_artist_holder, _records_weeks, artist_span, lambda r: f"Top 10 hits: {_records_count(r.get('top10_hits'))}")
            _records_append(rows, "Artists", "Most simultaneous chart entries", artists, "max_simultaneous_entries", _records_artist_holder, _records_count, lambda r: _records_date(r.get("week_of_max_simultaneous_entries")), lambda r: "Songs on one chart week")

        if not artist_presence.empty:
            _records_append(rows, "Artists", "Most simultaneous Top 10 entries", artist_presence, "entries_top10", _records_artist_holder, _records_count, lambda r: _records_date(r.get("chart_date")), lambda r: "Songs in the Top 10 on one chart week")
            _records_append(rows, "Artists", "Most simultaneous Top 5 entries", artist_presence, "entries_top5", _records_artist_holder, _records_count, lambda r: _records_date(r.get("chart_date")), lambda r: "Songs in the Top 5 on one chart week")
            artist_chart_streaks = _records_artist_streak_rows(artist_presence, "entries_on_chart", "Streak Weeks", date_index)
            _records_append(rows, "Artists", "Longest consecutive weeks with a charted song", artist_chart_streaks, "Streak Weeks", _records_artist_holder, _records_weeks, lambda r: _records_span(r.get("Start"), r.get("End")), lambda r: f"Max entries during streak: {_records_count(r.get('Max Entries in Streak'))}")
            artist_top10_streaks = _records_artist_streak_rows(artist_presence, "entries_top10", "Streak Weeks", date_index)
            _records_append(rows, "Artists", "Longest consecutive weeks with a Top 10 song", artist_top10_streaks, "Streak Weeks", _records_artist_holder, _records_weeks, lambda r: _records_span(r.get("Start"), r.get("End")), lambda r: f"Max Top 10 entries during streak: {_records_count(r.get('Max Entries in Streak'))}")
            artist_num1_streaks = _records_artist_streak_rows(artist_presence, "entries_num1", "Streak Weeks", date_index)
            _records_append(rows, "Artists", "Longest consecutive weeks with a #1 song", artist_num1_streaks, "Streak Weeks", _records_artist_holder, _records_weeks, lambda r: _records_span(r.get("Start"), r.get("End")), lambda r: f"Max #1 entries during streak: {_records_count(r.get('Max Entries in Streak'))}")

        artist_reigns = _records_artist_num1_reigns_rows(chart, date_index)
        _records_append(rows, "Artists", "Most 2+ week #1 reigns", artist_reigns, "2+ Week #1 Reigns", _records_artist_holder, _records_count, lambda r: str(r.get("Latest 2+ Week Reign", "—") or "—"), lambda r: f"Longest reign: {_records_weeks(r.get('Longest #1 Reign'))}; total weeks in 2+ week reigns: {_records_count(r.get('Total Weeks in 2+ Week Reigns'))}")

    if "Chart weeks" in selected_categories:
        weekly = _records_weekly_summary_fast(chart)
        if not weekly.empty:
            weekly_display = weekly.copy()
            weekly_display["Chart Date"] = weekly_display["chart_date"]
            _records_append(rows, "Chart weeks", "Most debuts in one week", weekly_display, "debuts", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Re-entries: {_records_count(r.get('reentries'))}; dropouts: {_records_count(r.get('dropouts'))}")
            _records_append(rows, "Chart weeks", "Most re-entries in one week", weekly_display, "reentries", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Debuts: {_records_count(r.get('debuts'))}; dropouts: {_records_count(r.get('dropouts'))}")
            _records_append(rows, "Chart weeks", "Most dropouts in one week", weekly_display, "dropouts", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Debuts: {_records_count(r.get('debuts'))}; re-entries: {_records_count(r.get('reentries'))}")
            _records_append(rows, "Chart weeks", "Largest Top 10 turnover", weekly_display, "top10_churn", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Total turnover: {_records_count(r.get('turnover_total'))}")
            _records_append(rows, "Chart weeks", "Most songs gaining", weekly_display, "upward_movers", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Songs falling: {_records_count(r.get('downward_movers'))}; holds: {_records_count(r.get('holds'))}")
            _records_append(rows, "Chart weeks", "Most songs falling", weekly_display, "downward_movers", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Songs gaining: {_records_count(r.get('upward_movers'))}; holds: {_records_count(r.get('holds'))}")
            _records_append(rows, "Chart weeks", "Most unchanged songs", weekly_display, "holds", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: f"Songs gaining: {_records_count(r.get('upward_movers'))}; songs falling: {_records_count(r.get('downward_movers'))}")

        top10_debuts = chart.loc[chart["is_debut"].fillna(False) & chart["position"].le(10)].groupby("chart_date", dropna=False).size().reset_index(name="Top 10 Debuts")
        top10_debuts = top10_debuts.rename(columns={"chart_date": "Chart Date"})
        _records_append(rows, "Chart weeks", "Most Top 10 debuts in one week", top10_debuts, "Top 10 Debuts", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: "Debuts inside the Top 10")

        total_movement = chart.loc[chart["abs_move"].notna()].groupby("chart_date", dropna=False)["abs_move"].sum().reset_index(name="Total Movement")
        total_movement = total_movement.rename(columns={"chart_date": "Chart Date"})
        _records_append(rows, "Chart weeks", "Largest total movement", total_movement, "Total Movement", _records_chart_week_holder, _records_count, lambda r: _records_date(r.get("Chart Date")), lambda r: "Sum of absolute position changes")

    if "Chart years" in selected_categories:
        num1_by_year = (
            chart.loc[chart["position"].eq(1)]
            .groupby("year", dropna=False)["song_key"]
            .nunique()
            .reset_index(name="#1 Songs")
            .rename(columns={"year": "Year"})
        )
        _records_append(rows, "Chart years", "Most songs reaching #1 in a year", num1_by_year, "#1 Songs", lambda r: str(_records_int(r.get("Year")) or "—"), _records_count, lambda r: str(_records_int(r.get("Year")) or "—"), lambda r: "Distinct #1 songs in the calendar year")

    if not rows:
        return _records_empty_df()

    out = pd.DataFrame(rows)
    category_order = {"Songs": 0, "Artists": 1, "Movement": 2, "Chart weeks": 3, "Chart years": 4}
    out["__category_order"] = out["Category"].map(category_order).fillna(99).astype(int)
    out["__record_order"] = range(len(out))
    out = out.sort_values(["__category_order", "__record_order"]).drop(columns=["__category_order", "__record_order"]).reset_index(drop=True)
    return out[["Category", "Record", "Holder", "Value", "Date / Span", "Notes", "Tied Holders"]]


def render_quick_records_sheet() -> None:
    st.markdown("**Records Sheet**")
    st.caption("Current record holders only. Choose a category first for faster loading; All records is available but does the most work.")
    categories = ["Songs", "Artists", "Movement", "Chart weeks", "Chart years", "All records"]
    selected_category = st.radio(
        "Record category",
        categories,
        horizontal=True,
        key="quick_records_sheet_category",
    )
    records = build_quick_records_sheet(selected_category)
    if records.empty:
        st.info("No records are available yet.")
        return

    st.write(f"{len(records):,} current record(s)")
    _display_df(records)

def render_special_tables_tab() -> None:
    st.subheader("Quick tables")
    subsection = st.selectbox(
        "Section",
        [
            "Hits & milestones",
            "Records sheet",
            "Movement",
            "Artists",
            "Seasonal",
            "Debuts / Re-entries",
            "Chart feats",
        ],
        key="quick_tables_section",
    )

    if subsection == "Records sheet":
        render_quick_records_sheet()

    elif subsection == "Hits & milestones":
        table_kind = st.selectbox(
            "View",
            ["#1 hits", "Top 10 hits"],
            key="quick_hits_view",
        )
        if table_kind == "#1 hits":
            conn = get_connection()
            year_rows = conn.execute(
                "SELECT DISTINCT SUBSTR(chart_date, 1, 4) AS year FROM chart_week ORDER BY year DESC"
            ).fetchall()
            year_options = ["All years"] + [row[0] for row in year_rows if row[0]]
            selected_year = st.selectbox("Year", year_options, key="special_num1_year")
            table = load_special_entries(table_kind, 1000000)
            if selected_year != "All years" and not table.empty and "chart_date" in table.columns:
                table = table.loc[table["chart_date"].astype(str).str.startswith(selected_year)].copy()
                table = table.sort_values(["chart_date", "position", "song"], ascending=[True, True, True])
            st.markdown("**#1 Hits**")
            _display_df(table)
        else:
            conn = get_connection()
            year_rows = conn.execute(
                "SELECT DISTINCT SUBSTR(chart_date, 1, 4) AS year FROM chart_week ORDER BY year DESC"
            ).fetchall()
            year_options = ["All years"] + [row[0] for row in year_rows if row[0]]
            selected_year = st.selectbox("Year", year_options, key="quick_top10_year")
            selected_years: tuple[int, ...] = ()
            if selected_year != "All years":
                selected_years = (int(selected_year),)
            limit = st.slider("Rows", 10, 5000, 500, 10, key="quick_hits_limit")
            st.markdown("**Top 10 Hits**")
            table = build_quick_top10_hits(selected_years, limit)
            _display_df(table)
            if selected_year == "All years":
                st.caption("All-time list shows each song once, using its first-ever Top 10 week.")
            else:
                st.caption("Selected year list includes each song's first Top 10 appearance within that selected year, even if the song first reached the Top 10 in an earlier year.")

    elif subsection == "Movement":
        table_kind = st.selectbox(
            "View",
            ["Biggest climbers", "Biggest gains to #1", "Biggest falls from #1", "Biggest drops off the chart"],
            key="quick_movement_view",
        )
        limit = st.slider("Rows", 10, 500, 100, 10, key="quick_movement_limit")
        if table_kind == "Biggest gains to #1":
            st.markdown("**Biggest gains to #1**")
            _display_df(build_quick_num1_gains(limit))
        elif table_kind == "Biggest falls from #1":
            st.markdown("**Biggest falls from #1**")
            _display_df(build_quick_num1_falls(limit))
        elif table_kind == "Biggest drops off the chart":
            st.markdown("**Biggest drops off the chart**")
            st.caption("Drop is scored as the chart size plus one, minus the song's final on-chart position before it disappeared the next week.")
            _display_df(load_special_entries(table_kind, limit))
        else:
            st.markdown("**Biggest Climbers**")
            _display_df(load_special_entries(table_kind, limit))

    elif subsection == "Artists":
        table_kind = st.selectbox(
            "View",
            [
                "Artists with most Top 10 weeks",
                "Artists reaching #1 in the same chart week in consecutive years",
                "Artists with #1 hits in consecutive years",
                "Longest #1 droughts",
            ],
            key="quick_artists_view",
        )

        if table_kind == "Artists with most Top 10 weeks":
            credit_mode = st.radio(
                "Credit mode",
                ["All", "Lead", "Featured"],
                index=1,
                horizontal=True,
                key="quick_artists_top10_credit_mode",
            )
            limit = st.slider("Rows", 10, 500, 100, 10, key="quick_artists_limit")
            title_suffix = {
                "All": "all credits",
                "Lead": "lead artists only",
                "Featured": "featured appearances only",
            }.get(credit_mode, "lead artists only")
            st.markdown(f"**Artists with most Top 10 weeks ({title_suffix})**")
            _display_df(load_special_entries(table_kind, limit, credit_mode))
        elif table_kind == "Artists reaching #1 in the same chart week in consecutive years":
            st.markdown("**Artists reaching #1 in the same chart week in consecutive years**")
            st.caption("Uses the sequential chart-week number within each calendar year, so Chart Week #1 is the first chart published that year, Chart Week #2 is the second, and so on. Lead and featured artists both count.")
            _display_df(build_quick_artist_num1_same_chart_week_streaks())
        elif table_kind == "Artists with #1 hits in consecutive years":
            st.markdown("**Artists with #1 hits in consecutive years**")
            song_mode = st.radio(
                "Song filter",
                ["Same song only", "Different songs only"],
                horizontal=True,
                key="quick_artist_num1_year_song_filter",
            )
            if song_mode == "Same song only":
                st.caption("Shows artist streaks where at least one credited #1 song reached #1 in multiple years of the streak. Lead and featured artists both count.")
            else:
                st.caption("Shows only artist streaks where every credited #1 song appears in exactly one year of the streak. If a song repeats across years, that streak is omitted. Lead and featured artists both count.")
            _display_df(build_quick_artist_num1_year_streaks(song_mode))
        else:
            st.markdown("**Longest #1 droughts**")
            st.caption("Droughts are measured in available chart weeks between #1 appearances. Consecutive weeks at #1 by the same song/artist are treated as one reign, so the drought starts after the final week of that reign.")
            drought_cols = st.columns(4)
            credit_mode = drought_cols[0].radio(
                "Credit mode",
                ["Lead + featured artists", "Lead artists only"],
                horizontal=False,
                key="quick_artist_num1_drought_credit_mode",
            )
            song_mode = drought_cols[1].radio(
                "Song filter",
                ["Different songs only", "Any #1 return"],
                horizontal=False,
                key="quick_artist_num1_drought_song_mode",
            )
            drought_week_options = [52] + list(range(55, 501, 5))
            min_drought_weeks = drought_cols[2].select_slider(
                "Minimum drought length",
                options=drought_week_options,
                value=52,
                key="quick_artist_num1_drought_min_weeks",
            )
            limit = drought_cols[3].slider("Rows", 10, 500, 100, 10, key="quick_artist_num1_drought_limit")
            _display_df(build_quick_artist_num1_droughts(credit_mode, song_mode, min_drought_weeks, limit))

    elif subsection == "Seasonal":
        render_quick_seasonal_tables()

    elif subsection == "Debuts / Re-entries":
        table_kind = st.selectbox(
            "View",
            ["Top debuts", "Top 5 debuts", "Debut weeks", "Re-entries"],
            key="quick_debuts_view",
        )
        conn = get_connection()
        year_rows = conn.execute(
            "SELECT DISTINCT SUBSTR(chart_date, 1, 4) AS year FROM chart_week ORDER BY year DESC"
        ).fetchall()
        year_options = ["All years"] + [row[0] for row in year_rows if row[0]]
        selected_year = st.selectbox("Year", year_options, key="quick_debuts_year")

        st.markdown(f"**{table_kind}**")
        table = load_special_entries(table_kind, 1000000).drop(columns=["last_week_position"], errors="ignore")
        if selected_year != "All years" and not table.empty and "chart_date" in table.columns:
            table = table.loc[table["chart_date"].astype(str).str.startswith(selected_year)].copy()
            table = table.sort_values(["chart_date", "position", "song"], ascending=[True, True, True])
        _display_df(table)

    else:
        render_quick_chart_feats()


def main() -> None:
    st.title("Torrey's Corner Top 40 Search Engine")
    st.caption("SQLite + FTS5 chart browser for the Torrey's Corner Top 40 database")

    overview = load_overview()
    derived = marker_counts()
    render_kpis([
        ("Chart weeks", overview["weeks"]),
        ("Entries", overview["entries"]),
        ("Canonical songs", overview["unique_songs"]),
        ("Lead artists", overview["unique_lead_artists"]),
        ("Full-credit artists", overview["unique_full_artists"]),
    ])
    st.caption(f"Coverage: {overview['min_date']} through {overview['max_date']}")
    render_kpis([
        ("Debuts", derived["debuts"]),
        ("Top debuts", derived["top_debuts"]),
        ("Re-entries", derived["reentries"]),
    ])

    main_section = st.selectbox(
        "Section",
        [
            "Full-text search",
            "Week browser",
            "Year-End charts",
            "Canonical song history",
            "Song metadata",
            "Artist history",
            "Chart Recap Generator",
            "Rivalries / Head-to-Head",
            "Quick tables",
            "Analytics",
            "Weekly Top Artists",
            "Chart Dominance",
            "Momentum Index",
            "TMC Prototype",
            "Forecast Lab",
            "Forecast Lab Scorecard",
            "Admin",
        ],
        key="main_section_selector",
    )

    if main_section == "Full-text search":
        st.subheader("Full-text search")
        query = st.text_input(
            "Search songs, artists, slugs, or mixed text",
            placeholder='Examples: "slow jamz", janet jackson, prof "big dog"',
        )
        filter_cols = st.columns(2)
        marker_filter = filter_cols[0].selectbox("Marker filter", ["All", "DEBUT", "TOP DEBUT", "RE-ENTRY"])
        limit = filter_cols[1].slider("Result limit", 10, 200, 50, 10, key="fts_limit")
        if query.strip():
            try:
                results = run_search(query.strip(), limit, marker_filter)
                st.write(f"{len(results):,} result(s)")
                _display_df(results)
            except Exception as exc:
                st.error(f"Search query could not be run: {exc}")
        else:
            st.info("Enter a search query to browse the database.")

    elif main_section == "Week browser":
        render_week_browser_tab()
    elif main_section == "Year-End charts":
        render_year_end_charts_tab()
    elif main_section == "Canonical song history":
        render_song_history_tab()
    elif main_section == "Song metadata":
        render_song_metadata_tab()
    elif main_section == "Artist history":
        render_artist_history_tab()
    elif main_section == "Chart Recap Generator":
        render_chart_recap_tab()
    elif main_section == "Rivalries / Head-to-Head":
        render_rivalries_tab()
    elif main_section == "Quick tables":
        render_special_tables_tab()
    elif main_section == "Analytics":
        render_analytics_tab()
    elif main_section == "Weekly Top Artists":
        render_weekly_top_artists_tab()
    elif main_section == "Chart Dominance":
        render_chart_dominance_tab()
    elif main_section == "Momentum Index":
        render_momentum_index_tab()
    elif main_section == "TMC Prototype":
        render_tmc_tab()
    elif main_section == "Forecast Lab":
        render_forecast_lab_tab()
    elif main_section == "Forecast Lab Scorecard":
        render_forecast_scorecard_tab()
    else:
        render_admin_tab()


if __name__ == "__main__":
    main()
