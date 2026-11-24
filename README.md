# Stop and move points on the streets of German and Swedish cities

`match_mobility.py` splits every device's GPS trajectory into stays and moves with Infostop and matches each point to
the nearest street, if one is within 10 m. It then counts, for every street, how many stays and how many moves touched
it. It is the script behind the Copenhagen numbers, unchanged except that it reads the streets from files.

## What is in the folder

```
match_mobility.py      the script
requirements.txt       the Python packages
streets/<city>.gpkg    the street networks, one per city (below)
boundaries/<city>.geojson   each city's area: the urban centre the streets were cut from (WGS84)
```

The cities are every city in Germany and Sweden with at least 500,000 people in the UN's World Urbanization Prospects
2025, all 17 of which have more than 10,000 streets. `<city>` is the name in the first column, also the name for
`--cities`.

| `<city>` | city | population (UN 2025) | area | streets | CRS |
|---|---|---|---|---|---|
| `berlin` | Berlin, Germany | 3.56 M | 682 km² | 246,364 | EPSG:32633 |
| `essen` | Essen, Germany | 2.72 M | 881 km² | 197,226 | EPSG:32632 |
| `munich` | Munich, Germany | 1.82 M | 345 km² | 132,449 | EPSG:32632 |
| `hamburg` | Hamburg, Germany | 1.76 M | 479 km² | 126,963 | EPSG:32632 |
| `stockholm` | Stockholm, Sweden | 1.50 M | 340 km² | 94,641 | EPSG:32634 |
| `cologne` | Cologne, Germany | 1.13 M | 296 km² | 64,128 | EPSG:32632 |
| `dusseldorf` | Dusseldorf, Germany | 0.91 M | 246 km² | 68,977 | EPSG:32632 |
| `frankfurt` | Frankfurt, Germany | 0.90 M | 193 km² | 49,300 | EPSG:32632 |
| `stuttgart` | Stuttgart, Germany | 0.90 M | 257 km² | 61,722 | EPSG:32632 |
| `bonn` | Bonn, Germany | 0.76 M | 274 km² | 56,917 | EPSG:32632 |
| `dortmund` | Dortmund, Germany | 0.75 M | 254 km² | 80,180 | EPSG:32632 |
| `wuppertal` | Wuppertal, Germany | 0.66 M | 220 km² | 54,643 | EPSG:32632 |
| `nuremberg` | Nuremberg, Germany | 0.64 M | 171 km² | 41,854 | EPSG:32632 |
| `hanover` | Hanover, Germany | 0.61 M | 204 km² | 62,067 | EPSG:32632 |
| `gothenburg` | Gothenburg, Sweden | 0.56 M | 192 km² | 73,270 | EPSG:32632 |
| `dresden` | Dresden, Germany | 0.55 M | 161 km² | 57,668 | EPSG:32633 |
| `leipzig` | Leipzig, Germany | 0.54 M | 180 km² | 49,138 | EPSG:32633 |

Each network holds OpenStreetMap's streets inside the city's urban centre in the GHSL Urban Centre Database (R2024A),
merged into continuous streets by DGDC (`t_buffer` 10 m, `a_threshold` 10°): segments that meet at an angle under 10°
are one street. A street's `degree` is the number of other streets it touches. The columns are `net_idx` (0 .. n − 1),
`degree`, `length` (m) and the geometry, in the city's UTM zone.

`boundaries/<city>.geojson` is that urban centre's polygon, in WGS84, with its GHSL id and name, area (km²) and GHSL's
population estimate for 2025. The script does not need it: a device counts for a city when it has a point within
10 m of one of its streets. It shows which area the counts cover, for example to find the devices with points in the
area.

## Install

Python 3.10 or newer:

```
pip install -r requirements.txt
```

## Your data

A folder of parquet files, searched recursively. Hive partitions such as `date=2025-01-01/` are read as columns. The
script needs, per GPS point:

| column | what |
|---|---|
| `aid` | device id |
| `timestamp` | time of the point: a datetime, or a number of seconds since 1970-01-01 UTC |
| `longitude`, `latitude` | WGS84 degrees |
| `horizontal_accuracy` | metres |
| `date` | the point's calendar day (optional: taken from `timestamp` when there is none) |

If your columns have other names, set them in `COLUMNS` at the top of the script. If `timestamp` is a number in
milliseconds (or µs, ns), set `TIMESTAMP_UNIT`. Points from outside the cities can stay in: a device counts for a city
only if it has a point near the city's streets.

Leave the settings below `COLUMNS` as they are, so the cities can be compared with Copenhagen:

- a device is used if it has at least 10 points with an accuracy of 10 m or better, spread over more than 7 days;
- points less accurate than 10 m are dropped;
- Infostop runs on each device's whole trajectory (`r2` = 10 m, `min_size` = 2, its defaults otherwise: a stay is at
  least 5 minutes);
- a point is matched to the nearest street within 10 m, and is not matched if there is none;
- one row is written per (stay, street) and per (move, street).

## Run

A test on a few devices first:

```
python match_mobility.py /path/to/parquet --cities cologne --max-devices 2000
```

Then everything (all the cities, one after the other):

```
python match_mobility.py /path/to/parquet --processes 32
```

`--cities berlin munich` runs only those. For Copenhagen, 1.1 million devices with a point near the streets took 36
minutes on 32 processes (about 500 devices a second). Each city also scans the whole dataset once at the start, to
find the devices near it. A stopped run resumes where it stopped: start it again with the same arguments.

## What to send back

For each city, two small files in `out/<city>/`:

- `street_counts.csv`: per street with any point, `net_idx`, `degree`, `stop` (stays on it) and `move` (moves on it)
- `summary.json`: how many devices were used and left out, and the settings

They hold no device ids, times or coordinates, only counts per street. The other files in `out/<city>/` are the same
counts row by row (`stop_degree_acc10_minP10.csv`, `move_degree_acc10_minP10.csv`, large) and the resume files
(`match_parts/`, which can be deleted after the run).
