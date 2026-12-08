# Tree of Life Explorer

An interactive map of all known life. Zoom through the 2.3 million tips of the
[Open Tree of Life](https://tree.opentreeoflife.org) synthetic tree, from the root of
cellular life down to individual species.

**Live site:** https://tree-of-life-explorer.pages.dev

<!-- After the first real build: save a screenshot as docs/screenshot.png and change this line to ![screenshot](docs/screenshot.png) -->

## What it does

* Zoomable sunburst of the whole tree. Click any clade to make it the center, click the center to go up.
* Search across every named taxon.
* Shareable links for any node (`#id=ott770315`).
* Coming next: GBIF occurrence range maps for every clade, divergence dates, names and photos.

## How it works

```
Open Tree synthesis + OTT taxonomy
        │  pipeline/01_tree.py (Python, numpy, pyarrow)
        ▼
Parquet "bands" + search shards  ──►  Cloudflare R2
                                         │  HTTP range requests
                                         ▼
        site/index.html (DuckDB WASM + Canvas)  ──►  Cloudflare Pages
```

The trick that makes 2.7 million nodes browsable without a server:

1. Nodes are numbered in **preorder**, so every clade is one contiguous range of ids, and its tips are one contiguous range too.
2. Nodes are split into **bands** by size: band *k* holds every node with between 2^k and 2^(k+1) tips.
3. To draw a clade, the browser asks only the bands big enough to be visible (down to 1/1024 of the clade), for one id range. DuckDB WASM reads just the Parquet row groups it needs.

## Repo layout

```
site/index.html          the whole front end (deployed by Cloudflare Pages)
pipeline/00_download.sh  fetch Open Tree synthesis + taxonomy
pipeline/01_tree.py      build data/v1 (bands, id index, search shards, manifest)
scripts/dev_server.py    local server with HTTP Range support
scripts/upload_data.sh   push a data version to R2 with rclone
scripts/r2-cors.json     CORS policy for the R2 bucket
```

Data is never committed. It's rebuilt by the pipeline and lives in R2 under a version prefix (`v1/`).

## Run it locally

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r pipeline/requirements.txt
pipeline/00_download.sh
python3 pipeline/01_tree.py
python3 scripts/dev_server.py        # http://localhost:8787
```

## Roadmap

1. **Tree** (done): parse, index, sunburst, search
2. **Ranges**: GBIF occurrences aggregated to H3 hexagons per tip range, map pane
3. **Full scale**: all of GBIF, precomputed rollups for huge clades, decade slider
4. **Enrichment**: divergence dates, Wikidata names, images, sampling effort normalization
5. **Polish**: time mode, random organism, mobile layout

## Data and credits

* Open Tree of Life synthetic tree and Open Tree Taxonomy, CC0.
  Hinchliff et al. 2015, *Synthesis of phylogeny and taxonomy into a comprehensive tree of life*, PNAS 112:12764.
* GBIF occurrence data (Phase 2) will be cited by its download DOI.

Code is MIT licensed. Data keeps its own licenses.
