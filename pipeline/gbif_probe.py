#!/usr/bin/env python3
"""
Look inside a GBIF snapshot before a long run: file count, schema, sample values,
and how many rows of one file survive each filter that 02_gbif_aggregate.py applies.

  python3 pipeline/gbif_probe.py --snapshot 2026-12-01
  python3 pipeline/gbif_probe.py --snapshot 2026-12-01 --files 3 --where "class = 'Mammalia'"
"""
import argparse
import time

import duckdb


def show(con, title, sql):
    print(f"\n== {title}")
    try:
        cur = con.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        print("   " + " | ".join(cols))
        for r in rows:
            print("   " + " | ".join("NULL" if v is None else str(v)[:70] for v in r))
    except Exception as e:
        print(f"   ERROR: {str(e).splitlines()[0][:200]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--snapshot", required=True)
    ap.add_argument("--source", help="Override the Parquet glob")
    ap.add_argument("--files", type=int, default=1, help="How many files to sample (default 1)")
    ap.add_argument("--where", default="", help="Extra filter to test, e.g. \"class = 'Mammalia'\"")
    args = ap.parse_args()

    src = args.source or f"s3://gbif-open-data-us-east-1/occurrence/{args.snapshot}/occurrence.parquet/*"
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; SET s3_region = 'us-east-1';")
    t0 = time.time()

    files = [r[0] for r in con.execute(f"SELECT file FROM glob('{src}') ORDER BY file").fetchall()]
    print(f"Glob {src}\n   {len(files)} files")
    for f in (files if len(files) <= 6 else files[:3] + ["..."] + files[-3:]):
        print(f"   {f}")
    if not files:
        return
    sample = files[: args.files]
    lst = "[" + ", ".join(f"'{f}'" for f in sample) + "]"
    rp = f"read_parquet({lst})"
    print(f"\nSampling {len(sample)} file(s)")

    show(con, "Schema (first file)", f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{sample[0]}'))")
    show(con, "Rows in sample", f"SELECT count(*) AS rows FROM {rp}")
    show(con, "Example rows", f"SELECT kingdom, class, species, decimallatitude, decimallongitude, year, "
                              f"occurrencestatus, basisofrecord, issue FROM {rp} LIMIT 5")
    show(con, "Top classes", f"SELECT class, count(*) AS n FROM {rp} GROUP BY 1 ORDER BY n DESC LIMIT 12")
    show(con, "occurrencestatus", f"SELECT occurrencestatus, count(*) AS n FROM {rp} GROUP BY 1 ORDER BY n DESC")
    show(con, "basisofrecord", f"SELECT basisofrecord, count(*) AS n FROM {rp} GROUP BY 1 ORDER BY n DESC")

    extra = f" AND ({args.where})" if args.where else ""
    steps = [
        ("all rows", "TRUE"),
        ("extra filter", f"TRUE{extra}"),
        ("+ species present", f"species IS NOT NULL AND species <> ''{extra}"),
        ("+ coordinates", "decimallatitude BETWEEN -90 AND 90 AND decimallongitude BETWEEN -180 AND 180 "
                          "AND NOT (decimallatitude = 0 AND decimallongitude = 0)"),
        ("+ not absent", "coalesce(occurrencestatus, '') NOT IN ('ABSENT', 'NOT_DETECTED')"),
        ("+ not fossil/living", "coalesce(basisofrecord, '') NOT IN ('FOSSIL_SPECIMEN', 'LIVING_SPECIMEN')"),
        ("+ uncertainty <= 50 km", "(coordinateuncertaintyinmeters IS NULL OR coordinateuncertaintyinmeters <= 50000)"),
        ("+ no bad issues", "NOT list_has_any(coalesce(issue, []::VARCHAR[]), ['ZERO_COORDINATE', 'COORDINATE_OUT_OF_RANGE', "
                            "'COORDINATE_INVALID', 'COUNTRY_COORDINATE_MISMATCH', 'PRESUMED_SWAPPED_COORDINATE', "
                            "'PRESUMED_NEGATED_LATITUDE', 'PRESUMED_NEGATED_LONGITUDE'])"),
    ]
    print("\n== Filter funnel (cumulative)")
    conds = []
    for label, cond in steps:
        if label in ("all rows", "extra filter"):
            where = cond
        else:
            conds.append(cond)
            where = " AND ".join(conds)
        try:
            n = con.execute(f"SELECT count(*) FROM {rp} WHERE {where}").fetchone()[0]
            print(f"   {label:<24} {n:>12,}")
        except Exception as e:
            print(f"   {label:<24} ERROR: {str(e).splitlines()[0][:160]}")
    print(f"\nDone in {time.time() - t0:.0f}s")


if __name__ == "__main__":
    main()
