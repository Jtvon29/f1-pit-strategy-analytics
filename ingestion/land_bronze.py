"""Land raw F1 race data as Parquet files for the bronze layer.

Pulls one season of race sessions with fastf1 (laps, results, event schedule)
and pit stops from the Jolpica (Ergast-successor) API, then writes one Parquet
file per table per round under data/bronze/<table>/season=<YYYY>/.

Optionally uploads the files to a Unity Catalog volume so that
databricks/01_bronze_tables.sql can COPY INTO the bronze Delta tables.

Bronze rule: no business logic here. The only changes to source data are
  * timedelta columns are stored as integer milliseconds with an `_ms` suffix,
    because Spark cannot read Arrow duration types from Parquet;
  * lineage columns are added: season, round, _source, _ingested_at.

Usage:
    python ingestion/land_bronze.py --season 2024
    python ingestion/land_bronze.py --season 2024 --rounds 1 2 3
    python ingestion/land_bronze.py --season 2024 --upload \
        --volume /Volumes/f1/bronze/landing
"""

from __future__ import annotations

import argparse
import logging
from datetime import datetime, timezone
from pathlib import Path

import fastf1
import pandas as pd
from fastf1.ergast import Ergast

ROOT = Path(__file__).resolve().parents[1]
CACHE_DIR = ROOT / ".fastf1_cache"
OUT_DIR = ROOT / "data" / "bronze"

log = logging.getLogger("land_bronze")


def _normalize(df: pd.DataFrame, season: int, rnd: int, source: str,
               ingested_at: datetime) -> pd.DataFrame:
    """Make a source frame Spark-readable and add lineage columns."""
    df = df.copy()
    for col in df.columns:
        if pd.api.types.is_timedelta64_dtype(df[col]):
            df[f"{col}_ms"] = (df[col].dt.total_seconds() * 1000).round().astype("Int64")
            df = df.drop(columns=col)
    # Mixed-type object columns break Parquet writes; store them as strings.
    for col in df.select_dtypes(include="object").columns:
        df[col] = df[col].astype("string")
    df["season"] = season
    df["round"] = rnd
    df["_source"] = source
    df["_ingested_at"] = ingested_at
    return df


def _write(df: pd.DataFrame, table: str, season: int, rnd: int) -> Path:
    path = OUT_DIR / table / f"season={season}" / f"round={rnd:02d}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, index=False)
    log.info("wrote %s rows -> %s", len(df), path.relative_to(ROOT))
    return path


def land_season(season: int, rounds: list[int] | None) -> list[Path]:
    CACHE_DIR.mkdir(exist_ok=True)
    fastf1.Cache.enable_cache(str(CACHE_DIR))
    ingested_at = datetime.now(timezone.utc)
    ergast = Ergast()
    written: list[Path] = []

    schedule = fastf1.get_event_schedule(season, include_testing=False)
    if rounds:
        schedule = schedule[schedule["RoundNumber"].isin(rounds)]

    # Only races that have already happened have data.
    now = pd.Timestamp.now(tz="UTC").tz_localize(None)
    schedule = schedule[pd.to_datetime(schedule["Session5DateUtc"]) < now]

    for idx, event in schedule.iterrows():
        rnd = int(event["RoundNumber"])
        log.info("season %s round %s: %s", season, rnd, event["EventName"])

        # .loc[[idx]] keeps the column dtypes (iterrows rows are all object).
        event_df = pd.DataFrame(schedule.loc[[idx]]).reset_index(drop=True)
        written.append(_write(
            _normalize(event_df, season, rnd, "fastf1.event_schedule", ingested_at),
            "events", season, rnd))

        session = fastf1.get_session(season, rnd, "R")
        session.load(laps=True, telemetry=False, weather=False, messages=False)

        written.append(_write(
            _normalize(session.laps, season, rnd, "fastf1.session.laps", ingested_at),
            "laps", season, rnd))
        written.append(_write(
            _normalize(session.results, season, rnd, "fastf1.session.results", ingested_at),
            "results", season, rnd))

        pit = ergast.get_pit_stops(season=season, round=rnd)
        if pit.content:
            written.append(_write(
                _normalize(pit.content[0], season, rnd, "jolpica.pitstops", ingested_at),
                "pit_stops", season, rnd))
        else:
            log.warning("no pit stop data for season %s round %s", season, rnd)

    return written


def upload(paths: list[Path], volume: str) -> None:
    """Upload landed files to a Unity Catalog volume, keeping folder layout.

    Auth comes from DATABRICKS_HOST / DATABRICKS_TOKEN or ~/.databrickscfg.
    """
    from databricks.sdk import WorkspaceClient

    w = WorkspaceClient()
    for path in paths:
        target = f"{volume.rstrip('/')}/{path.relative_to(OUT_DIR).as_posix()}"
        with open(path, "rb") as fh:
            w.files.upload(target, fh, overwrite=True)
        log.info("uploaded -> %s", target)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--season", type=int, required=True)
    parser.add_argument("--rounds", type=int, nargs="*",
                        help="Round numbers to load; default is every completed round")
    parser.add_argument("--upload", action="store_true",
                        help="Upload the landed files to a Unity Catalog volume")
    parser.add_argument("--volume", default="/Volumes/f1/bronze/landing")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    paths = land_season(args.season, args.rounds)
    if args.upload:
        upload(paths, args.volume)


if __name__ == "__main__":
    main()
