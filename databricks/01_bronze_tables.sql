-- Bronze layer: raw landed data as Delta tables in Unity Catalog.
-- Run in the Databricks SQL editor after:
--   python ingestion/land_bronze.py --season <YYYY> --upload
--
-- COPY INTO is idempotent: files already loaded are skipped, so re-running
-- after landing new rounds only appends the new files.
--
-- If your workspace does not allow CREATE CATALOG, replace `f1` with the
-- default `workspace` catalog throughout this file and in --volume.

CREATE CATALOG IF NOT EXISTS f1;
CREATE SCHEMA IF NOT EXISTS f1.bronze;
CREATE SCHEMA IF NOT EXISTS f1.silver;
CREATE SCHEMA IF NOT EXISTS f1.gold;
CREATE VOLUME IF NOT EXISTS f1.bronze.landing;

-- Upload the files before running the rest of this script.

CREATE TABLE IF NOT EXISTS f1.bronze.events;
COPY INTO f1.bronze.events
  FROM '/Volumes/f1/bronze/landing/events/'
  FILEFORMAT = PARQUET
  FORMAT_OPTIONS ('mergeSchema' = 'true')
  COPY_OPTIONS ('mergeSchema' = 'true');

CREATE TABLE IF NOT EXISTS f1.bronze.laps;
COPY INTO f1.bronze.laps
  FROM '/Volumes/f1/bronze/landing/laps/'
  FILEFORMAT = PARQUET
  FORMAT_OPTIONS ('mergeSchema' = 'true')
  COPY_OPTIONS ('mergeSchema' = 'true');

CREATE TABLE IF NOT EXISTS f1.bronze.results;
COPY INTO f1.bronze.results
  FROM '/Volumes/f1/bronze/landing/results/'
  FILEFORMAT = PARQUET
  FORMAT_OPTIONS ('mergeSchema' = 'true')
  COPY_OPTIONS ('mergeSchema' = 'true');

CREATE TABLE IF NOT EXISTS f1.bronze.pit_stops;
COPY INTO f1.bronze.pit_stops
  FROM '/Volumes/f1/bronze/landing/pit_stops/'
  FILEFORMAT = PARQUET
  FORMAT_OPTIONS ('mergeSchema' = 'true')
  COPY_OPTIONS ('mergeSchema' = 'true');

-- Sanity check: one row per table with row counts and rounds loaded.
SELECT 'events' AS tbl, count(*) AS row_count, count(DISTINCT season, round) AS rounds FROM f1.bronze.events
UNION ALL SELECT 'laps', count(*), count(DISTINCT season, round) FROM f1.bronze.laps
UNION ALL SELECT 'results', count(*), count(DISTINCT season, round) FROM f1.bronze.results
UNION ALL SELECT 'pit_stops', count(*), count(DISTINCT season, round) FROM f1.bronze.pit_stops;
