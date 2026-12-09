#!/usr/bin/env python3
"""
Phase 2, step 2: match GBIF species to Open Tree tips and publish range tables.

Reads
  data/work/gbif/{species,occ_species}.parquet, meta.json   (from 02_gbif_aggregate.py)
  data/v1/tree/band_*.parquet                               (from 01_tree.py)
  data/raw/**/taxonomy.tsv, synonyms.tsv                    (OTT)

Writes  data/v1/occ/
  leaf/part_NNNN.parquet   leaf, h3 (res 5), n      sorted by leaf, split into parts by leaf range
  clade_r3.parquet         pre, h3 (res 3), n       precomputed for clades too big to sum live
  clade_stats.parquet      pre, n_records, n_leaves for those same clades
and adds an "occ" block to data/v1/manifest.json.

Small clades are summed in the browser straight from the leaf parts (one range scan).
Big clades, where that scan would exceed --row-limit rows, read their precomputed rollup.
"""
import argparse
import json
import shutil
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

ROOT = Path(__file__).resolve().parent.parent
KINGDOM_GROUPS = {  # GBIF kingdom -> Open Tree clade used to break name ties
    "Animalia": "Metazoa", "Plantae": "Chloroplastida", "Fungi": "Fungi",
    "Bacteria": "Bacteria", "Archaea": "Archaea",
}


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def find_one(pattern):
    hits = sorted((ROOT / "data" / "raw").glob(pattern))
    return hits[0] if hits else None


def h3_parent_sql(col, res):
    """Parent cell with plain bit math (no h3 extension needed)."""
    low = 3 * (15 - res)
    return (f"((({col} | ((1::BIGINT << {low}) - 1)) & ~(15::BIGINT << 52)) | ({res}::BIGINT << 52))")


def norm_name(s):
    return " ".join(s.replace("×", "").split()).lower()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gbif", type=Path, default=ROOT / "data" / "work" / "gbif")
    ap.add_argument("--data", type=Path, default=ROOT / "data" / "v1")
    ap.add_argument("--taxonomy", type=Path)
    ap.add_argument("--synonyms", type=Path)
    ap.add_argument("--row-limit", type=int, default=250_000, help="Leaf rows above which a clade gets a rollup")
    ap.add_argument("--part-rows", type=int, default=2_000_000, help="Target rows per leaf part file")
    ap.add_argument("--rollup-res", type=int, default=3)
    ap.add_argument("--doi", help="GBIF derived dataset DOI, once registered")
    ap.add_argument("--memory", help="DuckDB memory limit")
    args = ap.parse_args()

    tax_path = args.taxonomy or find_one("**/taxonomy.tsv")
    syn_path = args.synonyms or find_one("**/synonyms.tsv")
    meta = json.loads((args.gbif / "meta.json").read_text())
    def gbif_src(name):  # folder of parts (current) or single file (older runs)
        d = args.gbif / name
        return f"{d}/*.parquet" if d.is_dir() else f"{args.gbif}/{name}.parquet"
    if not meta.get("records"):
        raise SystemExit(f"{args.gbif / 'meta.json'} reports 0 records. Fix step 02 first; nothing was changed.")
    manifest_path = args.data / "manifest.json"
    manifest = json.loads(manifest_path.read_text())

    con = duckdb.connect()
    con.execute("SET preserve_insertion_order = false;")
    tmp_dir = ROOT / "data" / "work" / "duckdb_tmp"   # inside data/, which git ignores
    tmp_dir.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory = '{tmp_dir}';")
    if args.memory:
        con.execute(f"SET memory_limit = '{args.memory}';")

    # ------------------------------------------------------------ tree
    log("Loading tree nodes")
    t = con.execute(f"SELECT pre, tip_lo, n_tips, node_id, name FROM read_parquet('{args.data}/tree/band_*.parquet') ORDER BY pre").fetchnumpy()
    pre_all, tip_lo_all, n_tips_all = t["pre"].astype(np.int64), t["tip_lo"].astype(np.int64), t["n_tips"].astype(np.int64)
    ott_to_leaf = {}
    for nid, lo in zip(t["node_id"], tip_lo_all):
        if nid.startswith("ott"):
            ott_to_leaf[int(nid[3:])] = int(lo)
    groups = {}
    want_groups = set(KINGDOM_GROUPS.values())
    for nm, lo, nt in zip(t["name"], tip_lo_all, n_tips_all):
        if nm in want_groups and nt > groups.get(nm, (0, 0))[1]:
            groups[nm] = (int(lo), int(nt))
    log(f"  {len(pre_all):,} nodes, {len(ott_to_leaf):,} with OTT ids, groups: {', '.join(sorted(groups))}")

    # ------------------------------------------------------------ names
    log(f"Reading accepted species names from {tax_path}")
    accepted = defaultdict(set)
    with open(tax_path, encoding="utf-8") as f:
        next(f)
        for line in f:
            p = line.split("\t|\t")
            if len(p) < 4 or p[3] != "species":
                continue
            uid = int(p[0])
            if uid in ott_to_leaf:
                accepted[norm_name(p[2])].add(uid)
    synonyms = defaultdict(set)
    if syn_path and syn_path.exists():
        log(f"Reading synonyms from {syn_path}")
        with open(syn_path, encoding="utf-8") as f:
            next(f)
            for line in f:
                p = line.split("\t|\t")
                if len(p) < 2:
                    continue
                try:
                    uid = int(p[1])
                except ValueError:
                    continue
                if uid in ott_to_leaf:
                    synonyms[norm_name(p[0])].add(uid)
    log(f"  {len(accepted):,} accepted names, {len(synonyms):,} synonyms")

    def in_group(uid, kingdom):
        g = groups.get(KINGDOM_GROUPS.get(kingdom, ""))
        if not g:
            return False
        lo = ott_to_leaf[uid]
        return g[0] <= lo < g[0] + g[1]

    def resolve(cands, kingdom):
        if len(cands) == 1:
            return next(iter(cands))
        fit = [u for u in cands if in_group(u, kingdom)]
        return fit[0] if len(fit) == 1 else None

    # ------------------------------------------------------------ crosswalk
    log("Matching GBIF species to tips")
    sp = con.execute(f"SELECT sid, kingdom, species, n_records FROM read_parquet('{gbif_src('species')}')").fetchnumpy()
    sids, leaves = [], []
    report = defaultdict(lambda: {"names": 0, "names_matched": 0, "records": 0, "records_matched": 0, "via_synonym": 0})
    for sid, kingdom, name, nrec in zip(sp["sid"], sp["kingdom"], sp["species"], sp["n_records"]):
        kingdom = kingdom or "unknown"
        r = report[kingdom]
        r["names"] += 1
        r["records"] += int(nrec)
        key = norm_name(name)
        uid, via_syn = None, False
        if key in accepted:
            uid = resolve(accepted[key], kingdom)
        if uid is None and key in synonyms:
            uid, via_syn = resolve(synonyms[key], kingdom), True
        if uid is None:
            continue
        sids.append(int(sid))
        leaves.append(ott_to_leaf[uid])
        r["names_matched"] += 1
        r["records_matched"] += int(nrec)
        r["via_synonym"] += int(via_syn)
    tot = {k: sum(r[k] for r in report.values()) for k in ("names", "names_matched", "records", "records_matched", "via_synonym")}
    for k, r in sorted(report.items(), key=lambda kv: -kv[1]["records"]):
        log(f"  {k:<12} names {r['names_matched']:>9,}/{r['names']:<9,} records {100 * r['records_matched'] / max(1, r['records']):5.1f}% matched")
    log(f"  TOTAL        names {tot['names_matched']:,}/{tot['names']:,}, records {100 * tot['records_matched'] / max(1, tot['records']):.1f}% matched "
        f"({tot['via_synonym']:,} names via synonyms)")
    (args.gbif / "crosswalk_report.json").write_text(json.dumps({"total": tot, "by_kingdom": report}, indent=2))
    con.register("xwalk", pa.table({"sid": pa.array(sids, pa.int32()), "leaf": pa.array(leaves, pa.int32())}))

    # ------------------------------------------------------------ leaf table
    log("Building leaf x cell table")
    con.execute(f"""
        CREATE TABLE leafocc AS
        SELECT x.leaf, o.h3, sum(o.n)::INTEGER AS n
        FROM read_parquet('{gbif_src('occ_species')}') o JOIN xwalk x USING (sid)
        GROUP BY ALL ORDER BY leaf, h3
    """)
    per = con.execute("SELECT leaf, count(*) AS rows, sum(n) AS recs FROM leafocc GROUP BY leaf ORDER BY leaf").fetchnumpy()
    leaf_ids = per["leaf"].astype(np.int64)
    leaf_rows = per["rows"].astype(np.int64)
    leaf_recs = per["recs"].astype(np.int64)
    total_rows = int(leaf_rows.sum())
    log(f"  {total_rows:,} rows across {len(leaf_ids):,} tips with records")

    occ_dir = args.data / "occ"
    if occ_dir.exists():
        shutil.rmtree(occ_dir)
    (occ_dir / "leaf").mkdir(parents=True)

    # parts: whole leaves only, so a leaf never straddles two files
    parts, start, acc = [], 0, 0
    for i, r in enumerate(leaf_rows):
        acc += int(r)
        if acc >= args.part_rows or i == len(leaf_rows) - 1:
            parts.append((int(leaf_ids[start]), int(leaf_ids[i]) + 1))
            start, acc = i + 1, 0
    log(f"Writing {len(parts)} leaf parts")
    manifest_parts = []
    for j, (lo, hi) in enumerate(parts):
        rel = f"occ/leaf/part_{j:04d}.parquet"
        con.execute(f"COPY (SELECT leaf, h3, n FROM leafocc WHERE leaf >= {lo} AND leaf < {hi} ORDER BY leaf, h3) "
                    f"TO '{args.data / rel}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 16384)")
        manifest_parts.append([lo, hi, rel])

    # ------------------------------------------------------------ rollups
    csum_rows = np.concatenate([[0], np.cumsum(leaf_rows)])
    csum_recs = np.concatenate([[0], np.cumsum(leaf_recs)])
    a = np.searchsorted(leaf_ids, tip_lo_all, side="left")
    b = np.searchsorted(leaf_ids, tip_lo_all + n_tips_all, side="left")
    rows_in = csum_rows[b] - csum_rows[a]
    big = rows_in > args.row_limit
    log(f"Rolling up {int(big.sum()):,} big clades to H3 res {args.rollup_res}")
    # Big clades nest inside each other, often dozens deep. Joining every leaf to every big ancestor
    # explodes, so instead: count each leaf once toward its smallest big clade, then pass totals up
    # the big-clade tree one level at a time, deepest first.
    bidx = np.nonzero(big)[0]                      # rows are in preorder, so ancestors come first
    b_lo = tip_lo_all[bidx]
    b_hi = b_lo + n_tips_all[bidx]
    nb = len(bidx)
    parent_b = np.full(nb, -1, dtype=np.int32)
    bdepth = np.zeros(nb, dtype=np.int32)
    stack = []
    for j in range(nb):
        while stack and not (b_lo[stack[-1]] <= b_lo[j] and b_hi[j] <= b_hi[stack[-1]]):
            stack.pop()
        if stack:
            parent_b[j], bdepth[j] = stack[-1], len(stack)
        stack.append(j)
    owner = np.full(int((tip_lo_all + n_tips_all).max()) + 1, -1, dtype=np.int32)
    for j in range(nb):                            # deeper clades overwrite their ancestors
        owner[b_lo[j]:b_hi[j]] = j
    leaf_owner = owner[leaf_ids]
    keep = leaf_owner >= 0
    con.register("own", pa.table({"leaf": pa.array(leaf_ids[keep].astype(np.int32)),
                                  "b": pa.array(leaf_owner[keep])}))
    con.register("bigs", pa.table({"b": pa.array(np.arange(nb, dtype=np.int32)),
                                   "pre": pa.array(pre_all[bidx].astype(np.int32)),
                                   "parent_b": pa.array(parent_b),
                                   "bdepth": pa.array(bdepth)}))
    con.execute(f"""
        CREATE TABLE acc AS
        SELECT o.b, {h3_parent_sql('l.h3', args.rollup_res)} AS h3, sum(l.n)::BIGINT AS n
        FROM leafocc l JOIN own o USING (leaf) GROUP BY ALL
    """)
    max_depth = int(bdepth.max()) if nb else 0
    for d in range(max_depth, 0, -1):
        con.execute(f"""
            INSERT INTO acc
            SELECT g.parent_b AS b, a.h3, sum(a.n)::BIGINT AS n
            FROM acc a JOIN bigs g USING (b) WHERE g.bdepth = {d}
            GROUP BY ALL
        """)
        if d % 10 == 0:
            log(f"  {max_depth - d + 1}/{max_depth} levels passed up")
    con.execute(f"""
        COPY (
          SELECT g.pre, a.h3, sum(a.n)::BIGINT AS n
          FROM acc a JOIN bigs g USING (b)
          GROUP BY ALL ORDER BY g.pre, n DESC
        ) TO '{occ_dir / f"clade_r{args.rollup_res}.parquet"}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 16384)
    """)
    con.execute("DROP TABLE acc")
    stats = pa.table({
        "pre": pa.array(pre_all[big].astype(np.int32)),
        "n_records": pa.array((csum_recs[b] - csum_recs[a])[big].astype(np.int64)),
        "n_leaves": pa.array((b - a)[big].astype(np.int32)),
    })
    con.register("stats", stats)
    con.execute(f"COPY (SELECT * FROM stats ORDER BY pre) TO '{occ_dir / 'clade_stats.parquet'}' "
                f"(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 4096)")

    # ------------------------------------------------------------ manifest
    old = manifest.get("occ") or {}
    manifest["occ"] = {
        "snapshot": meta["snapshot"],
        "filter": meta.get("filter"),
        "built": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "res": meta["h3_res"],
        "rollup_res": args.rollup_res,
        "row_limit": args.row_limit,
        "parts": manifest_parts,
        "rollup": f"occ/clade_r{args.rollup_res}.parquet",
        "stats": "occ/clade_stats.parquet",
        "records": int(leaf_recs.sum()),
        "leaves": int(len(leaf_ids)),
        "match": tot,
        "doi": args.doi or old.get("doi"),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))
    log(f"Done. {manifest['occ']['records']:,} records on {manifest['occ']['leaves']:,} tips -> {occ_dir}")


if __name__ == "__main__":
    main()
