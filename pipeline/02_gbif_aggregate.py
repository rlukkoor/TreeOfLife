#!/usr/bin/env python3
"""
Phase 2, step 1: aggregate GBIF occurrences into H3 cells per species. Resumable.

The snapshot (about 10,000 Parquet files on AWS Open Data, no credentials needed) is read in
batches. Each batch assigns H3 cells and saves its result split into --buckets small files
(grouped by species), so you can stop at any time (Ctrl+C) and run the exact same command later
to carry on. The final step merges one bucket at a time (also resumable) and writes, under
--out (default data/work/gbif):

  species/part_NN.parquet       sid, kingdom, species, n_records, n_cells
  occ_species/part_NN.parquet   sid, h3 (res 5 cell), decade, n
  datasets.csv                  datasetkey, n   (for registering a GBIF derived dataset DOI)
  meta.json                     snapshot, filters, totals

No file comes anywhere near 4 GB, so a FAT32 drive is fine for --work.

Full run on a Mac, working files on an external drive:
  caffeinate -i python3 pipeline/02_gbif_aggregate.py --snapshot 2026-12-01 \\
      --work /Volumes/DRIVE/gbif --memory 8GB

Quick test (one class):
  python3 pipeline/02_gbif_aggregate.py --snapshot 2026-12-01 --filter "class = 'Mammalia'" --work /tmp/gbif_mammals

Other useful flags:
  --max-hours 8      stop cleanly after the batch that passes 8 hours
  --batch-mb 500     smaller batches if one runs out of memory (needs --restart)
  --status           show progress and exit
  --restart          throw away saved batches and start over

GBIF now classifies against Catalogue of Life, and specieskey is a string id, so this step
keeps the species *name* and the crosswalk to Open Tree (03_ranges.py) matches on names.
"""
import argparse
import glob as globmod
import json
import os
import xml.etree.ElementTree as ET
from urllib.parse import quote
import shutil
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
SETTINGS_KEYS = ("snapshot", "source", "filter", "max_uncertainty", "exclude_nc", "batch_mb", "buckets", "res")
SID_STRIDE = 10_000_000  # species ids are bucket * SID_STRIDE + n, unique without a global pass


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def fmt_dur(sec):
    sec = int(sec)
    h, m = divmod(sec // 60, 60)
    return f"{h}h {m:02d}m" if h else f"{m}m {sec % 60:02d}s"


def register_python_h3(con):
    """Fallback when the h3 community extension isn't built for this DuckDB/platform."""
    import pyarrow as pa
    from h3.api import basic_int as h3i

    def cells(lat, lon, res):
        r = res[0].as_py()
        return pa.array([h3i.latlng_to_cell(a, b, r) for a, b in zip(lat.to_pylist(), lon.to_pylist())], pa.uint64())

    con.create_function("h3_latlng_to_cell", cells, ["DOUBLE", "DOUBLE", "INTEGER"], "UBIGINT", type="arrow")


def connect(db_path, memory, temp, threads, need_h3=False, max_temp=None):
    con = duckdb.connect(str(db_path) if db_path else ":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("SET s3_region = 'us-east-1';")
    con.execute("SET preserve_insertion_order = false;")
    con.execute("SET enable_progress_bar = true;")
    if memory:
        con.execute(f"SET memory_limit = '{memory}';")
    if temp:
        Path(temp).mkdir(parents=True, exist_ok=True)
        con.execute(f"SET temp_directory = '{temp}';")
    if max_temp:
        con.execute(f"SET max_temp_directory_size = '{max_temp}';")
    if threads:
        con.execute(f"SET threads = {int(threads)};")
    if need_h3:
        try:
            con.execute("INSTALL h3 FROM community; LOAD h3;")
            log("Using the DuckDB h3 extension")
        except Exception as e:  # not published for every DuckDB version and platform
            log(f"h3 extension unavailable ({str(e).splitlines()[0][:80]}...), using the Python h3 library instead")
            register_python_h3(con)
    return con


S3NS = {"s": "http://s3.amazonaws.com/doc/2006-03-01/"}


def parse_s3_listing(xml_text, bucket):
    root = ET.fromstring(xml_text)
    files = [(f"s3://{bucket}/{c.findtext('s:Key', namespaces=S3NS)}", int(c.findtext("s:Size", namespaces=S3NS)))
             for c in root.findall("s:Contents", S3NS)]
    token = root.findtext("s:NextContinuationToken", namespaces=S3NS) \
        if root.findtext("s:IsTruncated", namespaces=S3NS) == "true" else None
    return [f for f in files if not f[0].endswith("/") and f[1] > 0], token


def list_files_with_sizes(con, src):
    """(path, bytes) for every file, so batches can be sized by data volume, not file count."""
    if not src.startswith("s3://"):
        return sorted((f, os.path.getsize(f)) for f in globmod.glob(src))
    bucket, _, prefix = src[5:].partition("/")
    prefix = prefix.rstrip("*")
    base = f"https://{bucket}.s3.amazonaws.com/?list-type=2&prefix={quote(prefix)}"
    out, token = [], None
    while True:  # DuckDB fetches the listing, which avoids Python SSL certificate issues on macOS
        url = base + (f"&continuation-token={quote(token, safe='')}" if token else "")
        try:
            text = con.execute(f"SELECT content FROM read_text('{url}')").fetchone()[0]
        except duckdb.Error:
            import urllib.request
            text = urllib.request.urlopen(url, timeout=120).read().decode()
        files, token = parse_s3_listing(text, bucket)
        out += files
        if not token:
            return sorted(out)


def make_batches(files, batch_bytes):
    batches, cur, size = [], [], 0
    for f, b in files:
        if cur and size + b > batch_bytes:
            batches.append(cur)
            cur, size = [], 0
        cur.append(f)
        size += b
    if cur:
        batches.append(cur)
    return batches


def batch_sql(files, args):
    lst = "[" + ", ".join(f"'{f}'" for f in files) + "]"
    issues = ", ".join(f"'{i}'" for i in BAD_ISSUES)
    extra = f"AND ({args.filter})" if args.filter else ""
    nc = ("AND coalesce(license, '') NOT ILIKE '%by-nc%' AND coalesce(license, '') NOT ILIKE '%BY_NC%'"
          if args.exclude_nc else "")
    # Records are collapsed to a ~1 km grid right away (eBird and friends repeat the same spots
    # millions of times). Res 5 hexes are ~250 km2, so the rounding is invisible.
    return f"""
        WITH p AS MATERIALIZED (
        SELECT kingdom, species,
               round(decimallatitude, 2) AS lat, round(decimallongitude, 2) AS lon,
               (year // 10 * 10)::SMALLINT AS decade, datasetkey, count(*)::BIGINT AS n
        FROM read_parquet({lst})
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
        GROUP BY ALL
        ),
        c AS (
          SELECT lat, lon, h3_latlng_to_cell(lat, lon, {args.res})::BIGINT AS h3
          FROM (SELECT DISTINCT lat, lon FROM p)
        )
        SELECT p.kingdom, p.species, c.h3, p.decade, p.datasetkey, sum(p.n)::BIGINT AS n,
               (md5_number(coalesce(p.kingdom, '') || '|' || p.species) % {args.buckets})::INTEGER AS bucket
        FROM p JOIN c USING (lat, lon)
        GROUP BY ALL
    """


# ---------------------------------------------------------------- state
def check_volume(work):
    """Refuse to run if --work is on an external drive that isn't plugged in."""
    parts = Path(str(work)).parts  # Path collapses '//' so '/Volumes//X' -> ('/', 'Volumes', 'X', ...)
    if len(parts) > 2 and parts[1] == "Volumes" and not Path("/", "Volumes", parts[2]).is_dir():
        raise SystemExit(f"The drive '{parts[2]}' isn't mounted (/Volumes/{parts[2]} doesn't exist). "
                         f"Plug it in and run the same command again. Nothing was changed.")


def load_or_init_state(args, src):
    work = args.work
    check_volume(work)
    state_path = work / "state.json"
    settings = {
        "snapshot": args.snapshot, "source": src, "filter": args.filter or None,
        "max_uncertainty": args.max_uncertainty, "exclude_nc": args.exclude_nc, "batch_mb": args.batch_mb,
        "buckets": args.buckets, "res": args.res,
    }
    if args.restart and work.exists():
        log(f"--restart: removing saved batches in {work}")
        shutil.rmtree(work / "batches", ignore_errors=True)
        state_path.unlink(missing_ok=True)
    if state_path.exists():
        state = json.loads(state_path.read_text())
        old = {k: state["settings"].get(k) for k in SETTINGS_KEYS}
        if old != settings:
            diff = {k: (old[k], settings[k]) for k in SETTINGS_KEYS if old[k] != settings[k]}
            raise SystemExit(f"{work} holds batches made with different settings {diff}.\n"
                             f"Use the original settings to resume, a different --work folder, or add --restart.")
        return state
    if args.status:
        raise SystemExit(f"No run found in {work}.")
    log(f"Listing files in {src}")
    con = connect(None, None, None, None)
    sized = list_files_with_sizes(con, src)
    files = [f for f, _ in sized]
    if not files:
        raise SystemExit(f"No files match {src}")
    cols = {r[0].lower() for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{files[0]}')").fetchall()}
    missing = NEEDED - cols
    if missing:
        raise SystemExit(f"Snapshot is missing columns {sorted(missing)}. GBIF may have renamed fields; "
                         f"run pipeline/gbif_probe.py --snapshot {args.snapshot} to inspect.")
    con.close()
    batches = make_batches(sized, int(args.batch_mb * 1_000_000))
    total_gb = sum(b for _, b in sized) / 1e9
    state = {"settings": settings, "created": datetime.now(timezone.utc).isoformat(timespec="seconds"),
             "n_files": len(files), "total_gb": round(total_gb, 2), "batches": batches}
    work.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state))
    log(f"New run: {len(files):,} files ({total_gb:.0f} GB) in {len(batches)} batches of about {args.batch_mb:.0f} MB, "
        f"saved to {work}")
    return state


def batch_path(work, i):
    return work / "batches" / f"batch_{i:05d}"   # a folder of bucket=N/ subfolders


def done_batches(work, total):
    return [i for i in range(total) if batch_path(work, i).exists()]


# ---------------------------------------------------------------- phases
def run_batches(args, state):
    work, batches = args.work, state["batches"]
    (work / "batches").mkdir(parents=True, exist_ok=True)
    for f in (work / "batches").glob("*.tmp"):
        shutil.rmtree(f, ignore_errors=True)
    todo = [i for i in range(len(batches)) if not batch_path(work, i).exists()]
    if not todo:
        return True
    log(f"{len(batches) - len(todo)} of {len(batches)} batches already done, {len(todo)} to go. "
        f"Press Ctrl+C any time to pause; rerun the same command to resume.")
    con = connect(None, args.memory, args.temp, args.threads, need_h3=True, max_temp=args.max_temp)
    started, times, ran = time.time(), [], 0
    try:
        for i in todo:
            if args.max_batches is not None and ran >= args.max_batches:
                log(f"Stopping after {ran} batches (--max-batches).")
                return False
            if args.max_hours is not None and time.time() - started > args.max_hours * 3600:
                log(f"Stopping: --max-hours {args.max_hours} reached.")
                return False
            out = batch_path(work, i)
            tmp = out.with_name(out.name + ".tmp")
            shutil.rmtree(tmp, ignore_errors=True)
            t0 = time.time()
            done_so_far = len(batches) - len(todo) + ran
            log(f"  batch {i + 1}/{len(batches)} ({len(batches[i])} files, {100 * done_so_far / len(batches):.0f}% of the run done so far)")
            for attempt in range(1, 4):
                try:
                    con.execute(f"COPY ({batch_sql(batches[i], args)}) TO '{tmp}' "
                                f"(FORMAT parquet, COMPRESSION zstd, PARTITION_BY (bucket))")
                    break
                except (duckdb.IOException, duckdb.HTTPException) as e:
                    shutil.rmtree(tmp, ignore_errors=True)
                    if attempt == 3:
                        raise SystemExit(f"Batch {i} failed 3 times ({str(e).splitlines()[0][:120]}). "
                                         f"Check your connection and rerun the same command to resume.")
                    wait = 30 * attempt
                    log(f"  batch {i}: network error, retrying in {wait}s ({str(e).splitlines()[0][:80]})")
                    time.sleep(wait)
            tmp.rename(out)
            ran += 1
            times.append(time.time() - t0)
            done = len(batches) - len(todo) + ran
            avg = sum(times[-10:]) / len(times[-10:])
            log(f"  batch {i + 1}/{len(batches)} done in {fmt_dur(times[-1])}  "
                f"[{done}/{len(batches)} complete, about {fmt_dur(avg * (len(batches) - done))} left]")
    except (KeyboardInterrupt, duckdb.InterruptException):
        for f in (work / "batches").glob("*.tmp"):
            shutil.rmtree(f, ignore_errors=True)
        done = len(done_batches(work, len(batches)))
        print()
        log(f"Paused. {done} of {len(batches)} batches saved in {work}. Run the same command to resume.")
        raise SystemExit(0)
    finally:
        con.close()
    return True


def finalize(args, state):
    """Merge one bucket at a time. Each bucket is resumable and every file stays small."""
    work, out, B = args.work, args.out, args.buckets
    for sub in ("species", "occ_species"):
        (out / sub).mkdir(parents=True, exist_ok=True)
    for old in ("species.parquet", "occ_species.parquet"):  # single-file layout from older runs
        (out / old).unlink(missing_ok=True)
    con = connect(None, args.memory, args.temp, args.threads, max_temp=args.max_temp)
    con.execute("SET enable_progress_bar = false;")
    totals = {"rows": 0, "records": 0, "species": 0}
    try:
        for b in range(B):
            sp_out, occ_out = out / "species" / f"part_{b:02d}.parquet", out / "occ_species" / f"part_{b:02d}.parquet"
            files = sorted(str(p) for p in work.glob(f"batches/batch_*[0-9]/bucket={b}/*.parquet"))
            if not (sp_out.exists() and occ_out.exists()):
                for f in (sp_out, occ_out):
                    f.unlink(missing_ok=True)
                if files:
                    lst = "[" + ", ".join(f"'{f}'" for f in files) + "]"
                    con.execute(f"""
                        CREATE OR REPLACE TEMP TABLE a AS
                        SELECT kingdom, species, h3, decade, sum(n)::INTEGER AS n
                        FROM read_parquet({lst}) GROUP BY ALL
                    """)
                else:
                    con.execute("CREATE OR REPLACE TEMP TABLE a AS SELECT NULL::VARCHAR AS kingdom, NULL::VARCHAR AS species, "
                                "NULL::BIGINT AS h3, NULL::SMALLINT AS decade, NULL::INTEGER AS n WHERE false")
                con.execute(f"""
                    CREATE OR REPLACE TEMP TABLE sp AS
                    SELECT ({b * SID_STRIDE} + row_number() OVER (ORDER BY kingdom, species))::INTEGER AS sid,
                           kingdom, species, sum(n)::BIGINT AS n_records, count(DISTINCT h3)::INTEGER AS n_cells
                    FROM a GROUP BY kingdom, species
                """)
                for target, sql in (
                    (occ_out, "SELECT sp.sid, a.h3, a.decade, a.n FROM a JOIN sp USING (kingdom, species) ORDER BY sid, h3"),
                    (sp_out, "SELECT * FROM sp ORDER BY sid"),
                ):
                    tmp = target.with_name(target.name + ".tmp")
                    con.execute(f"COPY ({sql}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)")
                    tmp.rename(target)
                log(f"  bucket {b + 1}/{B} merged ({len(files)} files)")
            r, n, k = con.execute(f"SELECT count(*), coalesce(sum(n), 0) FROM read_parquet('{occ_out}')").fetchone() + \
                con.execute(f"SELECT count(*) FROM read_parquet('{sp_out}')").fetchone()
            totals["rows"] += r
            totals["records"] += int(n)
            totals["species"] += k
        if totals["records"] == 0:
            raise SystemExit("No records survived the filters, so nothing useful was written. "
                             f"Run pipeline/gbif_probe.py --snapshot {args.snapshot}"
                             + (f" --where \"{args.filter}\"" if args.filter else "") + " to see which filter drops them.")
        log("Counting records per dataset (for the GBIF citation)")
        con.execute(f"COPY (SELECT datasetkey, sum(n)::BIGINT AS n FROM read_parquet('{work}/batches/batch_*[0-9]/*/*.parquet') "
                    f"GROUP BY 1 ORDER BY n DESC) TO '{out / 'datasets.csv'}' (HEADER)")
    except (KeyboardInterrupt, duckdb.InterruptException):
        print()
        log("Paused during the final merge. Run the same command to resume; finished buckets are kept.")
        raise SystemExit(0)
    finally:
        con.close()

    s = state["settings"]
    meta = {
        "snapshot": s["snapshot"], "source": s["source"], "filter": s["filter"],
        "h3_res": args.res, "max_uncertainty_m": s["max_uncertainty"], "exclude_nc": s["exclude_nc"],
        "files": state["n_files"], "records": totals["records"], "species": totals["species"], "rows": totals["rows"],
        "built": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=2))
    log(f"Done: {meta['records']:,} records, {meta['species']:,} species names, {meta['rows']:,} rows -> {out}")
    log(f"The saved batches in {work}/batches can be deleted once you're happy with the result.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--snapshot", required=True, help="GBIF snapshot date, e.g. 2026-12-01")
    ap.add_argument("--source", help="Override the Parquet glob (default: the us-east-1 snapshot)")
    ap.add_argument("--filter", default="", help="Extra SQL WHERE clause, e.g. \"kingdom = 'Plantae'\"")
    ap.add_argument("--res", type=int, default=5, help="H3 resolution (default 5, about 250 km2)")
    ap.add_argument("--max-uncertainty", type=float, default=50000, help="Drop records less precise than this (meters)")
    ap.add_argument("--exclude-nc", action="store_true", help="Drop CC BY-NC records")
    ap.add_argument("--work", type=Path, default=ROOT / "data" / "work" / "gbif_batches",
                    help="Where batches and working files go (use the external drive)")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "work" / "gbif", help="Final outputs for step 03")
    ap.add_argument("--batch-mb", type=float, default=1000, help="Snapshot data per batch in MB (default 1000)")
    ap.add_argument("--buckets", type=int, default=32, help="Species groups the output is split into (default 32)")
    ap.add_argument("--max-hours", type=float, help="Stop cleanly after the batch that passes this many hours")
    ap.add_argument("--max-batches", type=int, help="Stop cleanly after this many batches")
    ap.add_argument("--status", action="store_true", help="Show progress and exit")
    ap.add_argument("--restart", action="store_true", help="Discard saved batches and start over")
    ap.add_argument("--memory", help="DuckDB memory limit, e.g. 8GB (about half your RAM)")
    ap.add_argument("--temp", help="Spill directory (default: <work>/tmp)")
    ap.add_argument("--max-temp", default="3.5GiB", help="Cap on spill space (default 3.5GiB, safe for FAT32 drives)")
    ap.add_argument("--threads", type=int)
    args = ap.parse_args()

    src = args.source or f"s3://gbif-open-data-us-east-1/occurrence/{args.snapshot}/occurrence.parquet/*"
    state = load_or_init_state(args, src)
    total = len(state["batches"])
    if args.status:
        done = len(done_batches(args.work, total))
        print(f"{done} of {total} batches done ({100 * done / total:.0f}%) in {args.work}")
        return
    if args.temp is None:
        args.temp = str(args.work / "tmp")
    if run_batches(args, state):
        log("All batches done. Final step: merge, assign hexes, write outputs.")
        finalize(args, state)


if __name__ == "__main__":
    main()
