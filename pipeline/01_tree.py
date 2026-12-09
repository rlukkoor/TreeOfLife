#!/usr/bin/env python3
"""
Phase 1: Open Tree of Life synthetic tree -> static files the viewer reads.

Reads
  data/raw/**/labelled_supertree.tre   (Open Tree synthesis, newick)
  data/raw/**/taxonomy.tsv             (Open Tree Taxonomy, OTT)

Writes  data/v1/
  manifest.json                 versions, counts, band stats, search shard info
  tree/band_KK.parquet          every node whose tip count is in [2^KK, 2^(KK+1)), sorted by pre
  tree/ids.parquet              node_id -> pre, band (sorted by node_id, for URL lookups)
  search/XX.json, XXX.json      name index shards, sorted by tip count

Key idea: nodes are numbered in preorder, so every clade is one contiguous
range [pre, pre_end) and its tips are one contiguous range [tip_lo, tip_lo + n_tips).
The viewer asks for "nodes inside this range that are big enough to see",
which is a single band range query per file. Phase 2 reuses tip_lo for GBIF.
"""
import argparse
import json
import re
import sys
import time
import unicodedata
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
TOKEN = re.compile(r"'(?:[^']|'')*'|[(),;]|[^(),;']+")
MRCA_RE = re.compile(r"^mrcaott\d+ott\d+$")
OTT_RE = re.compile(r"^(.*?)_?ott(\d+)$")
ROW_GROUP = 16384
SEARCH_SPLIT = 25000  # split a 2 letter shard into 3 letter shards above this


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def find_one(pattern, preferred=None):
    hits = sorted((ROOT / "data" / "raw").glob(pattern))
    if preferred:
        hits = [h for h in hits if preferred in str(h)] or hits
    return hits[0] if hits else None


# ---------------------------------------------------------------- newick
def clean_label(tok):
    tok = tok.strip()
    if not tok:
        return None
    if tok.startswith("'"):
        return tok[1:-1].replace("''", "'")
    if ":" in tok:  # drop branch length if present
        tok = tok.split(":", 1)[0]
    return tok


def parse_newick(text):
    """Iterative parser. Node ids come out in preorder."""
    parent, label, is_tip = [], [], []
    stack = []
    last_closed = -1
    expect_tip = True

    def add(p, lab, tip):
        parent.append(p)
        label.append(lab)
        is_tip.append(tip)
        return len(parent) - 1

    for m in TOKEN.finditer(text):
        t = m.group(0)
        if t == "(":
            stack.append(add(stack[-1] if stack else -1, "", False))
            expect_tip, last_closed = True, -1
        elif t == ",":
            if expect_tip:
                add(stack[-1], "", True)
            expect_tip, last_closed = True, -1
        elif t == ")":
            if expect_tip:
                add(stack[-1], "", True)
            last_closed = stack.pop()
            expect_tip = False
        elif t == ";":
            break
        else:
            lab = clean_label(t)
            if lab is None:
                continue
            if expect_tip:
                last_closed = add(stack[-1] if stack else -1, lab, True)
                expect_tip = False
            elif last_closed >= 0:
                label[last_closed] = lab
    if stack:
        raise ValueError(f"Unbalanced newick: {len(stack)} unclosed groups")
    return parent, label, is_tip


def split_label(lab, pre):
    """Return (node_id, ott, name_from_label)."""
    if not lab:
        return f"n{pre}", None, ""
    if MRCA_RE.match(lab):
        return lab, None, ""
    m = OTT_RE.match(lab)
    if m:
        ott = int(m.group(2))
        return f"ott{ott}", ott, m.group(1).replace("_", " ").strip()
    return f"n{pre}", None, lab.replace("_", " ")


# ---------------------------------------------------------------- taxonomy
def load_taxonomy(path, wanted):
    """OTT taxonomy.tsv uses '\t|\t' as the separator."""
    out = {}
    with open(path, encoding="utf-8") as f:
        next(f)  # header
        for line in f:
            parts = line.rstrip("\n").split("\t|\t")
            try:
                uid = int(parts[0])
            except ValueError:
                continue
            if uid not in wanted:
                continue
            flags = parts[6].rstrip("\t|") if len(parts) > 6 else ""
            out[uid] = (parts[2], parts[3], "extinct" in flags)
    return out


# ---------------------------------------------------------------- search
def norm(s):
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z]", "_", s)


def write_search(out_dir, names, node_ids, pre, n_tips, ranks):
    log("Writing search shards")
    by2 = defaultdict(list)
    for i, nm in enumerate(names):
        if not nm:
            continue
        key = (norm(nm) + "__")[:2]
        by2[key].append(i)
    sdir = out_dir / "search"
    sdir.mkdir(parents=True, exist_ok=True)
    split, files = [], 0

    def dump(key, idx):
        idx = sorted(idx, key=lambda i: (-int(n_tips[i]), names[i]))
        rows = [[names[i], node_ids[i], int(pre[i]), int(n_tips[i]), ranks[i]] for i in idx]
        (sdir / f"{key}.json").write_text(json.dumps(rows, separators=(",", ":"), ensure_ascii=False))

    for key, idx in by2.items():
        if len(idx) > SEARCH_SPLIT:
            split.append(key)
            by3 = defaultdict(list)
            for i in idx:
                by3[(norm(names[i]) + "___")[:3]].append(i)
            for k3, idx3 in by3.items():
                dump(k3, idx3)
                files += 1
        else:
            dump(key, idx)
            files += 1
    log(f"  {files} shards, {len(split)} split into 3 letter keys")
    return sorted(split)


# ---------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--tree", type=Path, help="labelled_supertree.tre (auto found under data/raw)")
    ap.add_argument("--taxonomy", type=Path, help="OTT taxonomy.tsv (auto found under data/raw)")
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "v1")
    ap.add_argument("--synth", default="16.1", help="Open Tree synthesis version label")
    ap.add_argument("--ott", default="3.7.3", help="OTT version label")
    args = ap.parse_args()

    tree_path = args.tree or find_one("**/labelled_supertree.tre") or find_one("**/labelled_supertree_ottnames.tre")
    tax_path = args.taxonomy or find_one("**/taxonomy.tsv")
    if not tree_path or not tree_path.exists():
        sys.exit("Tree file not found. Run pipeline/00_download.sh first or pass --tree.")
    if not tax_path or not tax_path.exists():
        sys.exit("taxonomy.tsv not found. Run pipeline/00_download.sh first or pass --taxonomy.")

    log(f"Reading {tree_path}")
    text = tree_path.read_text(encoding="utf-8")
    parent, label, is_tip = parse_newick(text)
    del text
    n = len(parent)
    log(f"Parsed {n:,} nodes")

    # Labels -> ids
    node_ids, otts, names = [], [], []
    for i, lab in enumerate(label):
        nid, ott, nm = split_label(lab, i)
        node_ids.append(nid)
        otts.append(ott)
        names.append(nm)
    del label

    # Taxonomy join for names, ranks, extinct flags
    wanted = {o for o in otts if o is not None}
    log(f"Reading {tax_path} for {len(wanted):,} taxa")
    tax = load_taxonomy(tax_path, wanted)
    ranks = [""] * n
    extinct = np.zeros(n, dtype=bool)
    for i, o in enumerate(otts):
        if o is not None and o in tax:
            nm, rk, ex = tax[o]
            names[i] = nm or names[i]
            ranks[i] = "" if rk == "no rank" else rk
            extinct[i] = ex
    log(f"Matched {sum(1 for o in otts if o in tax):,} nodes to OTT")

    # Bottom up counts (children always have larger ids than parents)
    tips_l = [1 if t else 0 for t in is_tip]
    size_l = [1] * n
    for i in range(n - 1, 0, -1):
        p = parent[i]
        tips_l[p] += tips_l[i]
        size_l[p] += size_l[i]
    depth_l = [0] * n
    for i in range(1, n):
        depth_l[i] = depth_l[parent[i]] + 1

    pre = np.arange(n, dtype=np.int32)
    par = np.asarray(parent, dtype=np.int32)
    n_tips = np.maximum(np.asarray(tips_l, dtype=np.int32), 1)
    pre_end = pre + np.asarray(size_l, dtype=np.int32)
    depth = np.asarray(depth_l, dtype=np.int16)
    tip_flag = np.asarray(is_tip, dtype=np.int32)
    tip_lo = (np.cumsum(tip_flag) - tip_flag).astype(np.int32)
    band = (np.floor(np.log2(n_tips))).astype(np.int8)
    # guard against float rounding at exact powers of two
    band = np.where((1 << (band.astype(np.int64) + 1)) <= n_tips, band + 1, band).astype(np.int8)
    total_tips = int(tip_flag.sum())
    log(f"{total_tips:,} tips, max depth {int(depth.max())}, {int(band.max()) + 1} bands")

    # Write bands
    out = args.out
    (out / "tree").mkdir(parents=True, exist_ok=True)
    for f in (out / "tree").glob("band_*.parquet"):
        f.unlink()
    names_arr = np.asarray(names, dtype=object)
    ids_arr = np.asarray(node_ids, dtype=object)
    ranks_arr = np.asarray(ranks, dtype=object)
    bands_meta = []
    for k in range(int(band.max()) + 1):
        m = band == k
        if not m.any():
            continue
        tbl = pa.table({
            "pre": pa.array(pre[m]),
            "pre_end": pa.array(pre_end[m]),
            "parent": pa.array(par[m]),
            "depth": pa.array(depth[m]),
            "n_tips": pa.array(n_tips[m]),
            "tip_lo": pa.array(tip_lo[m]),
            "node_id": pa.array(ids_arr[m], type=pa.string()),
            "name": pa.array(names_arr[m], type=pa.string()),
            "rank": pa.array(ranks_arr[m], type=pa.string()).dictionary_encode(),
            "extinct": pa.array(extinct[m]),
        })
        pq.write_table(tbl, out / "tree" / f"band_{k:02d}.parquet",
                       row_group_size=ROW_GROUP, compression="zstd", write_statistics=True)
        span = int((pre_end[m] - pre[m]).max())
        bands_meta.append({"k": k, "rows": int(m.sum()), "max_span": span})
        log(f"  band_{k:02d}: {int(m.sum()):>9,} nodes, max span {span:,}")

    # id lookup table
    order = np.argsort(ids_arr.astype(str), kind="stable")
    pq.write_table(pa.table({
        "node_id": pa.array(ids_arr[order], type=pa.string()),
        "pre": pa.array(pre[order]),
        "band": pa.array(band[order]),
    }), out / "tree" / "ids.parquet", row_group_size=ROW_GROUP, compression="zstd")
    log("  ids.parquet written")

    split = write_search(out, names, node_ids, pre, n_tips, ranks)

    manifest = {
        "data_version": out.name,
        "built": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "sources": {"opentree_synthesis": args.synth, "ott": args.ott},
        "n_nodes": n,
        "n_tips": total_tips,
        "max_depth": int(depth.max()),
        "root": {"pre": 0, "node_id": node_ids[0], "name": names[0], "n_tips": int(n_tips[0]), "band": int(band[0])},
        "bands": bands_meta,
        "search": {"split": split, "min_chars": 2},
    }
    # Keep Phase 2 range data if the tree it was built against hasn't changed
    old_path = out / "manifest.json"
    if old_path.exists():
        try:
            old = json.loads(old_path.read_text())
            if old.get("occ") and old.get("sources") == manifest["sources"] and old.get("n_tips") == total_tips:
                manifest["occ"] = old["occ"]
            elif old.get("occ"):
                log("Tree changed, so the old range data no longer lines up. Rerun 03_ranges.py.")
        except ValueError:
            pass
    old_path.write_text(json.dumps(manifest, indent=2))
    log(f"Done. Output in {out}")


if __name__ == "__main__":
    main()
