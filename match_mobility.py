"""
Stop and move GPS points matched to a city's streets, with each street's degree.

    python match_mobility.py PARQUET_DIR [--cities berlin munich ...] [--processes 32]
                             [--batch-size 1000] [--max-devices N] [--streets-dir DIR] [--out-dir DIR]

For each city in streets/ (default: all of them), every device's trajectory is split into stays
and moves by Infostop, each point within 10 m of a street is matched to the nearest street, and
one row is written per (stay, street) and per (move, street). README.md explains the input and
what to send back.

The streets (streets/<city>.gpkg) are the city's network inside its GHSL urban centre, merged
into continuous streets by DGDC (t_buffer 10 m, a_threshold 10 deg), in the city's UTM zone:
net_idx, degree, length (m), geometry. The settings below are the ones used for Copenhagen;
keep them, so the cities can be compared.

How it runs fast:
  1. Batches of devices run in parallel (--processes), each scanning the parquet dataset
     once for its devices.
  2. Each batch writes its own part file (match_parts/batch_<b>.npz) and nothing is ever
     rewritten; the CSVs are put together once at the end. A stopped run resumes: the
     devices are sorted, so the batches are fixed, and a batch whose part exists (made with
     the same settings and devices) is skipped.
  3. Devices that cannot add a row are skipped before Infostop: those with no point inside
     the network's bounding box (in the first scan), and those with no point within
     tree_max_distance of a street. The output is the same as without the skips.
  4. No GeoPandas in the hot loop (pyproj on numpy arrays), and nearest-street queries are
     deduplicated on a 1 m grid.

Writes, into out/<city>/:
    street_counts.csv            net_idx, degree, stop, move: per street with any point, the
                                 number of stays and of moves on it (the file to send back)
    summary.json                 devices used and left out, rows written, settings
    stop_degree_acc10_minP10.csv net_idx, degree: one row per (stay, street)
    move_degree_acc10_minP10.csv net_idx, degree: one row per (move, street)
    match_parts/                 one file per batch, for resuming (can be deleted afterwards)

Requires numpy, polars, shapely >= 2, pyproj, geopandas, infostop, tqdm (requirements.txt).
"""

import argparse
import glob
import json
import multiprocessing as mp
import os

import numpy as np
import polars as pl
import shapely
from tqdm import tqdm

HERE = os.path.dirname(os.path.abspath(__file__))

# --------------------------------------------------------------------------
# Your data: the column names in your parquet files (right-hand side)
# --------------------------------------------------------------------------
COLUMNS = dict(
    aid="aid",                                  # device id
    timestamp="timestamp",                      # time of the point: datetime, or a number (TIMESTAMP_UNIT)
    longitude="longitude",                      # WGS84 degrees
    latitude="latitude",
    horizontal_accuracy="horizontal_accuracy",  # metres (ACCURACY = "horizontal_accuracy")
    location_method="location_method",          # gps / fused / wifi / cell (ACCURACY = "gps")
    date="date",                                # calendar day of the point; if missing (or None): from timestamp
)
TIMESTAMP_UNIT = "s"   # when timestamp is a number: "s", "ms", "us" or "ns" since 1970-01-01 (UTC)

# Which points count as accurate (--accuracy):
#   "horizontal_accuracy"  horizontal_accuracy <= the limits below (as for Copenhagen)
#   "gps"                  location_method == "gps", for data without an accuracy column; it stands in
#                          for both limits below
ACCURACY = "horizontal_accuracy"

# --------------------------------------------------------------------------
# Settings: as for Copenhagen; keep them
# --------------------------------------------------------------------------
horizontal_accuracy_N = 10      # a device needs min_points points this accurate (m) ...
min_points = 10
min_span = 7                    # ... spread over more than this many days
horizontal_accuracy_hard = 10   # points less accurate than this (m) are dropped
tree_max_distance = 10          # points further than this (m) from every street are not matched

INFOSTOP = dict(
    r2=10,                        # metres (the points are projected to the city's UTM zone)
    min_size=2,
    distance_metric="euclidean",  # REQUIRED: data is in meters, not lat/lon
)

BATCH_SIZE = 1000     # devices per parquet scan (--batch-size)
PROCESSES = min(32, os.cpu_count() or 1)   # batches in parallel (--processes)
POLARS_THREADS = 2    # polars threads in each worker
GRID_SNAP = 1.0       # metres; dedup cell size for tree queries. 0 disables.
BBOX_PAD_DEG = 0.005  # pad of the network's lon/lat box (>= 300 m, far more than tree_max_distance)

STREETS_DIR = os.path.join(HERE, "streets")
OUT_DIR = os.path.join(HERE, "out")
STOP_NAME = "stop_degree_acc10_minP10.csv"
MOVE_NAME = "move_degree_acc10_minP10.csv"
COUNTS_NAME = "street_counts.csv"
SUMMARY_NAME = "summary.json"
PARTS_NAME = "match_parts"

ACCURACY_COLUMN = {"horizontal_accuracy": "horizontal_accuracy", "gps": "location_method"}
COLS = ["aid", "timestamp", "longitude", "latitude", ACCURACY_COLUMN[ACCURACY]]
NO_STOPS = "No stop events found"   # Infostop's error for a device without a single stay
SECONDS = {"s": 1, "ms": 1e3, "us": 1e6, "ns": 1e9}

# the bbox test sees the points with accuracy <= horizontal_accuracy_N; they hold every point
# the matching uses only while the hard filter is not looser
assert horizontal_accuracy_hard <= horizontal_accuracy_N
assert TIMESTAMP_UNIT in SECONDS


def configure(accuracy=None, aid=None):
    """Set ACCURACY and the device id column; run in the main process and in every worker."""
    global ACCURACY, COLS
    if accuracy is not None:
        if accuracy not in ACCURACY_COLUMN:
            raise SystemExit(f"--accuracy must be one of {', '.join(ACCURACY_COLUMN)}")
        ACCURACY = accuracy
    if aid is not None:
        COLUMNS["aid"] = aid
    COLS = ["aid", "timestamp", "longitude", "latitude", ACCURACY_COLUMN[ACCURACY]]


def accurate(limit):
    """The points that count as accurate: within limit metres, or gps fixes (ACCURACY = "gps")."""
    if ACCURACY == "gps":
        return pl.col("location_method") == "gps"
    return pl.col("horizontal_accuracy") <= limit


def settings(net):
    """Everything a part file depends on besides its devices; a part made otherwise is redone."""
    acc = "accGPS" if ACCURACY == "gps" else f"accN{horizontal_accuracy_N}_hard{horizontal_accuracy_hard}"
    return (f"{acc}_minP{min_points}_span{min_span}"
            f"_d{tree_max_distance}_grid{GRID_SNAP}_r2{INFOSTOP['r2']}_min{INFOSTOP['min_size']}"
            f"_crs{net.crs.to_epsg()}_unit{TIMESTAMP_UNIT}_streets{len(net)}")


# --------------------------------------------------------------------------
# Network
# --------------------------------------------------------------------------
def read_network(path):
    """The streets, row i = net_idx i, in the city's UTM zone (metres)."""
    import geopandas as gpd
    net = gpd.read_file(path).sort_values("net_idx").reset_index(drop=True)
    if not np.array_equal(net["net_idx"].to_numpy(), np.arange(len(net))):
        raise ValueError(f"{path}: net_idx is not 0 .. {len(net) - 1}")
    if net.crs is None or not net.crs.is_projected:
        raise ValueError(f"{path}: the streets must be in a projected CRS in metres, not {net.crs}")
    return net


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def scan(dst):
    """The parquet dataset with the columns renamed to COLS (+ date), and date added if missing."""
    lf = pl.scan_parquet(f"{dst}/**/*.parquet", hive_partitioning=True)
    have = lf.collect_schema().names()
    # date is optional: without it, the day is taken from timestamp; only ACCURACY's column is needed
    unused = set(ACCURACY_COLUMN.values()) - {ACCURACY_COLUMN[ACCURACY]}
    want = {ours: theirs for ours, theirs in COLUMNS.items()
            if theirs and ours not in unused and (ours != "date" or theirs in have)}
    missing = [theirs for theirs in want.values() if theirs not in have]
    if missing:
        raise SystemExit(f"{dst}: no column {', '.join(missing)} (found: {', '.join(have)}); "
                         "set COLUMNS at the top of match_mobility.py")
    lf = lf.rename({theirs: ours for ours, theirs in want.items() if theirs != ours})
    schema = lf.collect_schema()
    if "date" not in want:
        ts = pl.col("timestamp")
        day = ts.dt.date() if schema["timestamp"].is_temporal() else pl.from_epoch(ts, time_unit=TIMESTAMP_UNIT).dt.date()
        lf = lf.with_columns(day.alias("date"))
    elif schema["date"] == pl.String:
        lf = lf.with_columns(pl.col("date").str.to_date())
    return lf


def collect_streaming(lazy):
    """collect() with the streaming engine, across polars API versions."""
    try:
        return lazy.collect(engine="streaming")
    except TypeError:
        return lazy.collect(streaming=True)


def timestamps_as_float(series):
    """Infostop wants a float64 time column in seconds. Handle int and datetime columns."""
    if series.dtype.is_temporal():
        return series.dt.epoch("s").to_numpy().astype(np.float64)
    return series.to_numpy().astype(np.float64) / SECONDS[TIMESTAMP_UNIT]


def unique_pair_mask(a, b):
    """Boolean mask keeping one row per distinct (a[i], b[i]) pair."""
    if len(a) == 0:
        return np.zeros(0, dtype=bool)
    key = np.stack([a, b], axis=1)
    _, idx = np.unique(key, axis=0, return_index=True)
    keep = np.zeros(len(a), dtype=bool)
    keep[idx] = True
    return keep


def nearest_segment(points, tree, max_distance=tree_max_distance):
    """For each point, return the index of the nearest segment (or -1 if none within max_distance)."""
    pt_i, seg_i = tree.query_nearest(
        points, max_distance=max_distance, return_distance=False, all_matches=False
    )
    out = np.full(len(points), -1, dtype=np.int64)
    out[pt_i] = seg_i
    return out


def snap_and_query(x, y, tree, max_distance=tree_max_distance, cell=GRID_SNAP):
    """
    Nearest segment for every point, but the STRtree is only queried once per
    occupied grid cell. A representative *original* coordinate is used for each
    cell, so no rounding error is introduced into the query itself.
    """
    if len(x) == 0:
        return np.zeros(0, dtype=np.int64)
    if not cell:
        return nearest_segment(shapely.points(x, y), tree, max_distance)

    key = np.stack([np.floor(x / cell), np.floor(y / cell)], axis=1).astype(np.int64)
    _, first_idx, inv = np.unique(key, axis=0, return_index=True, return_inverse=True)
    inv = np.asarray(inv).reshape(-1)
    segs_unique = nearest_segment(
        shapely.points(x[first_idx], y[first_idx]), tree, max_distance
    )
    return segs_unique[inv]


def cat(chunks, dtype):
    return np.concatenate(chunks).astype(dtype) if chunks else np.zeros(0, dtype=dtype)


def part_done(path, aids, setting):
    """A part counts only when it was made with these settings and exactly these devices."""
    if not os.path.exists(path):
        return False
    try:
        with np.load(path) as z:
            return (str(z["settings"]) == setting and int(z["n_aids"]) == len(aids)
                    and str(z["first_aid"]) == str(aids[0]) and str(z["last_aid"]) == str(aids[-1]))
    except Exception:
        return False


# --------------------------------------------------------------------------
# Workers
# --------------------------------------------------------------------------
_W = {}


def init_worker(dst, net_path, accuracy=None, aid=None):
    configure(accuracy, aid)
    from shapely import STRtree
    from pyproj import Transformer
    from infostop import Infostop
    net = read_network(net_path)
    _W["tree"] = STRtree(net.geometry.to_numpy())
    _W["degree"] = net["degree"].to_numpy()
    _W["transformer"] = Transformer.from_crs(4326, net.crs, always_xy=True)
    _W["model"] = Infostop(**INFOSTOP)
    _W["lf"] = scan(dst)


def process_device(one):
    """(stop net_idx, stop degree, move net_idx, move degree) of one device, or None when no
    point is within tree_max_distance of a street. Raises what Infostop raises."""
    # --- project (numpy only, no GeoDataFrame) ---
    x, y = _W["transformer"].transform(one["longitude"].to_numpy(), one["latitude"].to_numpy())
    x = np.ascontiguousarray(x, dtype=np.float64)
    y = np.ascontiguousarray(y, dtype=np.float64)

    # --- nearest segment first: a device with no match adds no row, so Infostop is skipped ---
    segs = snap_and_query(x, y, _W["tree"], tree_max_distance, GRID_SNAP)
    matched = segs != -1
    if not matched.any():
        return None

    # --- Infostop on the whole trajectory (rows already sorted by timestamp) ---
    t = timestamps_as_float(one["timestamp"])
    labels = np.asarray(_W["model"].fit_predict(np.column_stack([x, y, t])))

    # each contiguous visit to a label gets a unique id
    new_visit = np.empty(len(labels), dtype=bool)
    new_visit[0] = True
    new_visit[1:] = labels[1:] != labels[:-1]
    visit_idx = np.cumsum(new_visit)

    segs_m = segs[matched]
    labels_m = labels[matched]
    visit_m = visit_idx[matched]
    degree_m = _W["degree"][segs_m].astype(np.float64)

    # stops: one row per (visit, net_idx) -- each stay counted separately
    is_stop = labels_m != -1
    keep = unique_pair_mask(visit_m[is_stop], segs_m[is_stop])
    stop = (segs_m[is_stop][keep], degree_m[is_stop][keep])

    # moves: one row per (moveID, net_idx)
    is_move = ~is_stop
    keep = unique_pair_mask(visit_m[is_move], segs_m[is_move])
    move = (segs_m[is_move][keep], degree_m[is_move][keep])
    return stop[0], stop[1], move[0], move[1]


def process_batch(job):
    """One batch of devices -> its part file. Returns (devices, no stops, unmatched, errors)."""
    b, aids, part, setting = job
    df = collect_streaming(
        _W["lf"].select(COLS)
          .filter(accurate(horizontal_accuracy_hard))
          .filter(pl.col("aid").is_in(aids))
          .sort(["aid", "timestamp"])
    )
    out = [[], [], [], []]
    n_no_stops = n_unmatched = 0
    errors = []
    if df.height:
        for key, one in df.partition_by("aid", as_dict=True).items():
            aid = key[0] if isinstance(key, tuple) else key
            try:
                res = process_device(one)
            except Exception as e:
                # no stays: the points cannot be split into stops and moves, so the device is left out
                if NO_STOPS in str(e):
                    n_no_stops += 1
                else:
                    errors.append(f"Error processing AID {aid}: {e}")
                continue
            if res is None:
                n_unmatched += 1
                continue
            for lst, arr in zip(out, res):
                lst.append(arr)
    del df

    tmp = part[:-len(".npz")] + ".tmp.npz"
    np.savez(tmp,
             stop_net_idx=cat(out[0], np.int64), stop_degree=cat(out[1], np.float64),
             move_net_idx=cat(out[2], np.int64), move_degree=cat(out[3], np.float64),
             n_no_stops=n_no_stops, n_unmatched=n_unmatched, n_errors=len(errors),
             settings=setting, n_aids=len(aids), first_aid=str(aids[0]), last_aid=str(aids[-1]))
    os.replace(tmp, part)
    return len(aids), n_no_stops, n_unmatched, errors


# --------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------
def eligible_devices(dst, net):
    """Devices with min_points accurate points over more than min_span days (sorted), and how
    many of them have a point inside the network's lon/lat box."""
    lon0, lat0, lon1, lat1 = (float(v) for v in net.to_crs(4326).total_bounds)
    lon0, lat0, lon1, lat1 = lon0 - BBOX_PAD_DEG, lat0 - BBOX_PAD_DEG, lon1 + BBOX_PAD_DEG, lat1 + BBOX_PAD_DEG
    devices = (
        scan(dst).filter(accurate(horizontal_accuracy_N))
          .group_by("aid")
          .agg(
              pl.len().alias("len"),
              (pl.col("date").max() - pl.col("date").min()).alias("span"),
              (pl.col("longitude").is_between(lon0, lon1) & pl.col("latitude").is_between(lat0, lat1))
                .any().alias("inside"),
          )
          .filter(
              (pl.col("len") >= min_points)
              & (pl.col("span") > pl.duration(days=min_span))
          )
          .select("aid", "inside")
          .collect()
    )
    near = devices.filter(pl.col("inside")).get_column("aid").sort().to_list()
    return devices.height, near


def run_city(city, dst, args):
    net_path = os.path.join(args.streets_dir, f"{city}.gpkg")
    out_dir = os.path.join(args.out_dir, city)
    parts_dir = os.path.join(out_dir, PARTS_NAME)
    os.makedirs(parts_dir, exist_ok=True)

    net = read_network(net_path)
    setting = settings(net)
    print(f"\n{city}: {len(net):,} streets (EPSG:{net.crs.to_epsg()})")

    n_eligible, eligible = eligible_devices(dst, net)
    print(f"{n_eligible:,} eligible devices, {len(eligible):,} with a point near {city}'s streets")
    if args.max_devices is not None:
        eligible = eligible[:args.max_devices]
        print(f"testing on the first {len(eligible):,}")

    batches = [eligible[s:s + args.batch_size] for s in range(0, len(eligible), args.batch_size)]
    parts = [os.path.join(parts_dir, f"batch_{b:06d}.npz") for b in range(len(batches))]
    jobs = [(b, aids, parts[b], setting) for b, aids in enumerate(batches)
            if not part_done(parts[b], aids, setting)]
    print(f"{len(batches) - len(jobs):,} of {len(batches):,} batches already done")

    if jobs:
        # spawned workers read these at start: few polars threads each, no hidden BLAS/OpenMP threads
        # (set after the main process's first scan, which keeps all its threads)
        os.environ["POLARS_MAX_THREADS"] = str(POLARS_THREADS)
        for var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
            os.environ[var] = "1"
        ctx = mp.get_context("spawn")   # polars is not fork-safe
        n_no_stops = 0
        with ctx.Pool(args.processes, initializer=init_worker, initargs=(dst, net_path, ACCURACY, COLUMNS["aid"])) as pool:
            bar = tqdm(total=sum(len(j[1]) for j in jobs), unit="dev", smoothing=0.05)
            for n_dev, no_stops, _, errors in pool.imap_unordered(process_batch, jobs):
                n_no_stops += no_stops
                for msg in errors:
                    tqdm.write(msg)
                bar.set_postfix(no_stops=n_no_stops, refresh=False)
                bar.update(n_dev)
            bar.close()

    # put the parts together, in batch order
    stop_idx, stop_deg, move_idx, move_deg = [], [], [], []
    n_no_stops = n_unmatched = n_errors = 0
    for part in parts:
        with np.load(part) as z:
            stop_idx.append(z["stop_net_idx"]); stop_deg.append(z["stop_degree"])
            move_idx.append(z["move_net_idx"]); move_deg.append(z["move_degree"])
            n_no_stops += int(z["n_no_stops"]); n_unmatched += int(z["n_unmatched"])
            n_errors += int(z["n_errors"])
    stop_idx, stop_deg = cat(stop_idx, np.int64), cat(stop_deg, np.float64)
    move_idx, move_deg = cat(move_idx, np.int64), cat(move_deg, np.float64)
    pl.DataFrame({"net_idx": stop_idx, "degree": stop_deg}).write_csv(os.path.join(out_dir, STOP_NAME))
    pl.DataFrame({"net_idx": move_idx, "degree": move_deg}).write_csv(os.path.join(out_dir, MOVE_NAME))

    # per street: stays and moves on it (what Figure 2 uses)
    stop_n = np.bincount(stop_idx, minlength=len(net))
    move_n = np.bincount(move_idx, minlength=len(net))
    used = np.flatnonzero((stop_n > 0) | (move_n > 0))
    pl.DataFrame({"net_idx": used, "degree": net["degree"].to_numpy()[used],
                  "stop": stop_n[used], "move": move_n[used]}).write_csv(os.path.join(out_dir, COUNTS_NAME))

    summary = dict(
        city=city, streets=len(net), streets_with_points=len(used),
        devices_eligible=n_eligible, devices_near=len(eligible),
        devices_never_within_tree_max_distance=n_unmatched, devices_without_stops=n_no_stops,
        devices_with_errors=n_errors,
        stop_rows=len(stop_idx), move_rows=len(move_idx),
        test_run=args.max_devices is not None, accuracy=ACCURACY, settings=setting,
    )
    with open(os.path.join(out_dir, SUMMARY_NAME), "w") as f:
        json.dump(summary, f, indent=2)
    print(f"Saved {len(stop_idx):,} stop degrees and {len(move_idx):,} move degrees to {out_dir}.")
    print(f"Of {len(eligible):,} devices near the streets: {n_unmatched:,} never within "
          f"{tree_max_distance} m of one, {n_no_stops:,} left out (Infostop found no stop events)"
          + (f", {n_errors:,} failed (see the messages above)" if n_errors else ""))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("dst", help="folder of parquet files (searched recursively)")
    ap.add_argument("--cities", nargs="+", help="cities of the streets folder (default: all)")
    ap.add_argument("--processes", type=int, default=PROCESSES)
    ap.add_argument("--batch-size", type=int, default=BATCH_SIZE)
    ap.add_argument("--max-devices", type=int, default=None, help="first N devices only (a test)")
    ap.add_argument("--streets-dir", default=STREETS_DIR)
    ap.add_argument("--out-dir", default=OUT_DIR)
    ap.add_argument("--accuracy", default=ACCURACY, choices=sorted(ACCURACY_COLUMN),
                    help="which points count as accurate (see ACCURACY)")
    ap.add_argument("--aid-column", default=None, help="name of the device id column (default: COLUMNS['aid'])")
    args = ap.parse_args()
    configure(args.accuracy, args.aid_column)

    if not os.path.isdir(args.dst):
        raise SystemExit(f"Not a folder: {args.dst}")
    known = sorted(os.path.basename(p)[:-len(".gpkg")] for p in glob.glob(os.path.join(args.streets_dir, "*.gpkg")))
    cities = args.cities or known
    unknown = [c for c in cities if c not in known]
    if unknown or not cities:
        raise SystemExit(f"No streets for {', '.join(unknown) or 'any city'} in {args.streets_dir} "
                         f"(there: {', '.join(known) or 'nothing'})")
    scan(args.dst)   # fails early when a column is missing
    for city in cities:
        run_city(city, args.dst, args)


if __name__ == "__main__":
    main()
