#!/usr/bin/env python3
"""
Phase 2, step 1: aggregate GBIF occurrences into H3 cells per species.

Reads the GBIF monthly snapshot (Parquet on AWS Open Data, no credentials needed)
and writes, under --out (default data/work/gbif):

  species.parquet        sid, kingdom, species, n_records, n_cells
  occ_species.parquet    sid, h3 (res 5 cell), decade, n
  datasets.csv           datasetkey, n   (for registering a GBIF derived dataset DOI)
  meta.json              snapshot, filters, totals

Quick test on a laptop (one class):
  python3 pipeline/02_gbif_aggregate.py --snapshot 2026-12-01 --filter "class = 'Mammalia'"

Full run (EC2 in us-east-1, next to the bucket):
  python3 pipeline/02_gbif_aggregate.py --snapshot 2026-12-01 --memory 100GB --temp /mnt/nvme/tmp --db /mnt/nvme/work.duckdb

GBIF now classifies against Catalogue of Life, and specieskey is a string id, so this step
keeps the species *name* and the crosswalk to Open Tree (03_ranges.py) matches on names.
"""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
BAD_ISSUES = [
    "ZERO_COORDINATE", "COORDINATE_OUT_OF_RANGE", "COORDINATE_INVALID",
    "COUNTRY_COORDINATE_MISMATCH", "PRESUMED_SWAPPED_COORDINATE",
    "PRESUMED_NEGATED_LATITUDE", "PRESUMED_NEGATED_LONGITUDE",
]
NEEDED = {"species", "kingdom", "decimallatitude", "decimallongitude", "year", "datasetkey",
          "occurrencestatus", "basisofrecord", "coordinateuncertaintyinmeters", "issue", "license"}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def register_python_h3(con):
    """Fallback when the h3 community extension isn't built for this DuckDB/platform."""
    import pyarrow as pa
    from h3.api import basic_int as h3i

    def cells(lat, lon, res):
        r = res[0].as_py()
        return pa.array([h3i.latlng_to_cell(a, b, r) for a, b in zip(lat.to_pylist(), lon.to_pylist())], pa.uint64())

    con.create_function("h3_latlng_to_cell", cells, ["DOUBLE", "DOUBLE", "INTEGER"], "UBIGINT", type="arrow")


def connect(db_path, memory, temp, threads):
    con = duckdb.connect(str(db_path))
    con.execute("INSTALL httpfs; LOAD httpfs;")
    try:
        con.execute("INSTALL h3 FROM community; LOAD h3;")
        log("Using the DuckDB h3 extension")
    except Exception as e:  # not published for every DuckDB version and platform
        log(f"h3 extension unavailable ({str(e).splitlines()[0][:90]}...), using the Python h3 library instead")
        register_python_h3(con)
    con.execute("SET s3_region = 'us-east-1';")
    con.execute("SET preserve_insertion_order = false;")
    con.execute("SET enable_progress_bar = true;")
    if memory:
        con.execute(f"SET memory_limit = '{memory}';")
    if temp:
        Path(temp).mkdir(parents=True, exist_ok=True)
        con.execute(f"SET temp_directory = '{temp}';")
    if threads:
        con.execute(f"SET threads = {int(threads)};")
    return con


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--snapshot", required=True, help="GBIF snapshot date, e.g. 2026-12-01 "
                    "(list them: aws s3 ls --no-sign-request s3://gbif-open-data-us-east-1/occurrence/)")
    ap.add_argument("--source", help="Override the Parquet glob (default: the us-east-1 snapshot)")
    ap.add_argument("--filter", default="", help="Extra SQL WHERE clause, e.g. \"kingdom = 'Plantae'\"")
    ap.add_argument("--res", type=int, default=5, help="H3 resolution (default 5, about 250 km2)")
    ap.add_argument("--max-uncertainty", type=float, default=50000, help="Drop records less precise than this (meters)")
    ap.add_argument("--exclude-nc", action="store_true", help="Drop CC BY-NC records")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "work" / "gbif")
    ap.add_argument("--memory", help="DuckDB memory limit, e.g. 100GB")
    ap.add_argument("--temp", help="Spill directory (use fast local disk)")
    ap.add_argument("--db", type=Path, help="Working DuckDB file (default: <out>/work.duckdb; put it on fast local disk)")
    ap.add_argument("--threads", type=int)
    args = ap.parse_args()

    src = args.source or f"s3://gbif-open-data-us-east-1/occurrence/{args.snapshot}/occurrence.parquet/*"
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    db_path = args.db or out / "work.duckdb"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if db_path.exists():
        db_path.unlink()
    con = connect(db_path, args.memory, args.temp, args.threads)

    log(f"Checking schema of {src}")
    cols = {r[0].lower() for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{src}')").fetchall()}
    missing = NEEDED - cols
    if missing:
        raise SystemExit(f"Snapshot is missing columns {sorted(missing)}. GBIF may have renamed fields; "
                         f"available: {sorted(cols)}")

    issues = ", ".join(f"'{i}'" for i in BAD_ISSUES)
    extra = f"AND ({args.filter})" if args.filter else ""
    nc = "AND coalesce(license, '') NOT ILIKE '%by-nc%' AND coalesce(license, '') NOT ILIKE '%BY_NC%'" if args.exclude_nc else ""
    con.execute(f"""
        CREATE VIEW occ AS
        SELECT kingdom, species, decimallatitude AS lat, decimallongitude AS lon, year, datasetkey
        FROM read_parquet('{src}')
        WHERE species IS NOT NULL AND species <> ''
          AND decimallatitude BETWEEN -90 AND 90
          AND decimallongitude BETWEEN -180 AND 180
          AND NOT (decimallatitude = 0 AND decimallongitude = 0)
          AND coalesce(occurrencestatus, '') NOT IN ('ABSENT', 'NOT_DETECTED')
          AND coalesce(basisofrecord, '') NOT IN ('FOSSIL_SPECIMEN', 'LIVING_SPECIMEN')
          AND (coordinateuncertaintyinmeters IS NULL OR coordinateuncertaintyinmeters <= {args.max_uncertainty})
          AND NOT list_has_any(coalesce(issue, []::VARCHAR[]), [{issues}])
          {nc}
          {extra}
    """)

    # Collapse records to a ~1 km grid first (eBird and friends repeat the same spots millions of times),
    # then assign H3 cells to the distinct points only. Res 5 hexes are ~250 km2, so the rounding is invisible.
    # This is the only pass over S3. Keeping datasetkey here lets the citation counts come from local data.
    log("Pass 1: reading the snapshot once and collapsing records to distinct points (the long step)")
    con.execute("""
        CREATE TABLE pts AS
        SELECT kingdom, species, round(lat, 2) AS lat, round(lon, 2) AS lon,
               (year // 10 * 10)::SMALLINT AS decade, datasetkey, count(*)::BIGINT AS n
        FROM occ GROUP BY ALL
    """)
    log("Pass 2: assigning H3 cells to distinct coordinates")
    con.execute(f"""
        CREATE TABLE cells AS
        SELECT lat, lon, h3_latlng_to_cell(lat, lon, {args.res})::BIGINT AS h3
        FROM (SELECT DISTINCT lat, lon FROM pts)
    """)
    con.execute("""
        CREATE TABLE agg AS
        SELECT p.kingdom, p.species, c.h3, p.decade, sum(p.n)::INTEGER AS n
        FROM pts p JOIN cells c USING (lat, lon)
        GROUP BY ALL
    """)
    log("Counting records per dataset (for the GBIF citation)")
    con.execute(f"COPY (SELECT datasetkey, sum(n)::BIGINT AS n FROM pts GROUP BY 1 ORDER BY n DESC) "
                f"TO '{out / 'datasets.csv'}' (HEADER)")
    con.execute("DROP TABLE pts; DROP TABLE cells;")
    if con.execute("SELECT count(*) FROM agg").fetchone()[0] == 0:
        con.close()
        db_path.unlink(missing_ok=True)
        raise SystemExit("No records survived the filters, so nothing was written. "
                         "Run pipeline/gbif_probe.py --snapshot " + args.snapshot +
                         (f" --where \"{args.filter}\"" if args.filter else "") + " to see which filter drops them.")
    log("Building species table")
    con.execute("""
        CREATE TABLE sp AS
        SELECT row_number() OVER (ORDER BY kingdom, species)::INTEGER AS sid, kingdom, species,
               sum(n)::BIGINT AS n_records, count(DISTINCT h3)::INTEGER AS n_cells
        FROM agg GROUP BY kingdom, species
    """)
    con.execute(f"COPY sp TO '{out / 'species.parquet'}' (FORMAT parquet, COMPRESSION zstd)")
    log("Writing occ_species.parquet")
    con.execute(f"""
        COPY (SELECT sp.sid, agg.h3, agg.decade, agg.n FROM agg JOIN sp USING (kingdom, species) ORDER BY sid, h3)
        TO '{out / 'occ_species.parquet'}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)
    """)


    rows, recs, nsp = con.execute("SELECT (SELECT count(*) FROM agg), (SELECT sum(n) FROM agg), (SELECT count(*) FROM sp)").fetchone()
    meta = {
        "snapshot": args.snapshot,
        "source": src,
        "filter": args.filter or None,
        "h3_res": args.res,
        "max_uncertainty_m": args.max_uncertainty,
        "exclude_nc": args.exclude_nc,
        "records": int(recs or 0),
        "species": int(nsp),
        "rows": int(rows),
        "built": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=2))
    con.close()
    db_path.unlink(missing_ok=True)
    log(f"Done: {meta['records']:,} records, {meta['species']:,} species names, {meta['rows']:,} rows -> {out}")


if __name__ == "__main__":
    main()
