"""Cut each city's pings out of a country's grp_*/ folders, in one scan.

    python extract_cities.py DATA OUT --cities berlin munich ... [--boundaries DIR] [--processes 4] [--buffer 10] [--groups grp_0 ...]

A ping belongs to a city when it lies inside BOUNDARIES/<city>.geojson (the urban centre the streets were cut
from), widened by --buffer metres (default: match_mobility.tree_max_distance, so pings that can still match a
street at the edge are kept). Every column is kept. Writes OUT/<city>/<grp>.parquet (groups without pings in
the city are skipped) and OUT/_stats/<grp>.json; a group is done when OUT/_done/<grp> exists, so a stopped run
resumes. match_mobility.py then runs on OUT/<city>. BOUNDARIES defaults to boundaries/.
"""
import argparse
import glob
import json
import multiprocessing as mp
import os
import time

import geopandas as gpd
import polars as pl
import shapely

HERE = os.path.dirname(os.path.abspath(__file__))
BOUNDARIES_DIR = os.path.join(HERE, "boundaries")
BUFFER_M = 10          # = match_mobility.tree_max_distance
POLARS_THREADS = 4


def group_number(grp):
    return int(grp.split("_")[1])


def city_area(city, buffer_m, boundaries):
    """The city's boundary widened by buffer_m metres (in its UTM zone), in WGS84, and its lon/lat box."""
    g = gpd.read_file(os.path.join(boundaries, f"{city}.geojson")).to_crs(4326)
    utm = g.estimate_utm_crs()
    area = g.to_crs(utm).buffer(buffer_m).to_crs(4326).union_all()
    shapely.prepare(area)
    return area, area.bounds


_A = {}


def init_worker(cities, buffer_m, boundaries):
    _A.update({c: city_area(c, buffer_m, boundaries) for c in cities})


def extract_group(job):
    data, out, grp = job
    t0 = time.time()
    df = pl.concat([pl.read_parquet(f) for f in sorted(glob.glob(os.path.join(data, grp, "*.parquet")))])
    stats = dict(pings=df.height, cities={})
    for city, (area, (lon0, lat0, lon1, lat1)) in _A.items():
        box = df.filter(pl.col("longitude").is_between(lon0, lon1) & pl.col("latitude").is_between(lat0, lat1))
        if box.height:
            box = box.filter(pl.Series(shapely.contains_xy(area, box["longitude"].to_numpy(), box["latitude"].to_numpy())))
        stats["cities"][city] = dict(pings=box.height, devices=box["device_aid"].n_unique() if box.height else 0)
        if box.height:
            dst = os.path.join(out, city, f"{grp}.parquet")
            box.write_parquet(dst + ".tmp", compression="zstd")
            os.replace(dst + ".tmp", dst)
    json.dump(stats, open(os.path.join(out, "_stats", f"{grp}.json"), "w"))
    open(os.path.join(out, "_done", grp), "w").close()
    inside = sum(s["pings"] for s in stats["cities"].values())
    return f"{grp}: {df.height:,} pings, {inside:,} in the cities, {time.time() - t0:.0f}s"


def summary(out, cities):
    st = [json.load(open(f)) for f in glob.glob(os.path.join(out, "_stats", "*.json"))]
    total = sum(s["pings"] for s in st)
    print(f"\n{out}: {len(st)} groups, {total:,} pings")
    print(f"{'city':<12} {'pings':>14} {'% of country':>13} {'devices':>11}")
    rows = {}
    for c in cities:
        p = sum(s["cities"][c]["pings"] for s in st); d = sum(s["cities"][c]["devices"] for s in st)
        rows[c] = dict(pings=p, devices=d)
        print(f"{c:<12} {p:>14,} {100 * p / total:>12.2f}% {d:>11,}")
    json.dump(dict(groups=len(st), pings=total, cities=rows), open(os.path.join(out, "summary.json"), "w"), indent=2)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("data"); ap.add_argument("out")
    ap.add_argument("--cities", nargs="+", required=True)
    ap.add_argument("--processes", type=int, default=4)
    ap.add_argument("--buffer", type=float, default=BUFFER_M)
    ap.add_argument("--boundaries", default=BOUNDARIES_DIR, help="folder of <city>.geojson")
    ap.add_argument("--groups", nargs="+")
    args = ap.parse_args()
    known = sorted(os.path.basename(p)[:-len(".geojson")] for p in glob.glob(os.path.join(args.boundaries, "*.geojson")))
    if [c for c in args.cities if c not in known]:
        raise SystemExit(f"Unknown cities; there are: {', '.join(known)}")
    groups = args.groups or sorted((os.path.basename(p) for p in glob.glob(os.path.join(args.data, "grp_*"))),
                                   key=group_number)
    for sub in ["_done", "_stats"] + args.cities:
        os.makedirs(os.path.join(args.out, sub), exist_ok=True)
    cfg = os.path.join(args.out, "config.json")
    now = dict(data=os.path.abspath(args.data), cities=sorted(args.cities), buffer_m=args.buffer)
    if os.path.exists(cfg) and json.load(open(cfg)) != now:
        raise SystemExit(f"{args.out} was made with {json.load(open(cfg))}; use another OUT")
    json.dump(now, open(cfg, "w"))
    jobs = [(args.data, args.out, g) for g in groups if not os.path.exists(os.path.join(args.out, "_done", g))]
    print(f"{len(groups) - len(jobs)} of {len(groups)} groups already done", flush=True)
    if jobs:
        os.environ["POLARS_MAX_THREADS"] = str(POLARS_THREADS)
        with mp.get_context("spawn").Pool(args.processes, initializer=init_worker,
                                          initargs=(args.cities, args.buffer, args.boundaries), maxtasksperchild=8) as pool:
            for i, msg in enumerate(pool.imap_unordered(extract_group, jobs), 1):
                print(f"[{i}/{len(jobs)}] {msg}", flush=True)
    summary(args.out, args.cities)


if __name__ == "__main__":
    main()
