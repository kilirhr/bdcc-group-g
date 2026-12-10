# Group G source validator

`validate_sources.py` (version g-1.0) checks a release folder outside Spark, with the
Python standard library only. It runs in `python:3.12-slim-bookworm`, and the release
is mounted read-only.

## Build once

From the repository root:

```bash
docker build -t bdcc-validator:group-g docker
```

`run.sh` does not build the image, so run this before the first `run.sh` call and
again whenever `validate_sources.py` or the `Dockerfile` changes.

## Run

```bash
bash docker/run.sh <release-folder> <run-name> [payment-day]

bash docker/run.sh Data/development_G dev_initial
bash docker/run.sh <path-to>/full_G full_initial
```

The payment day defaults to `2026-01-31`. C1 and C2 are 08:00 UTC on the two following
days. The results land in `docker/output/<run-name>/`, and the run name must be a new
folder.

## Output

Each run writes `run_record.json` and six CSVs:

| File | Read by | Content |
| --- | --- | --- |
| `run_record.json` | 01_land_raw | gate, image ID, SHA-256 and bytes of every input, counts, rejection reasons |
| `source_profile.csv` | 02_profile_sources | key, replay, version and conflict counts per source |
| `cutoff_profile.csv` | 03_clean_snapshots | status counts per source and cutoff |
| `deliveries.csv`, `rejected.csv`, `replays.csv`, `conflicts.csv` | evidence | the rows behind the counts |

Committed runs:

- `output/dev_initial`: development_G, 2026-11-20, gate PASS
- `output/full_initial`: full_G, 2026-11-20, gate PASS, 830 deliveries

## Upload to Databricks

Upload the nine release CSVs to `/Volumes/workspace/<schema>/landing/<release>/` and the
validator output to `/Volumes/workspace/<schema>/landing/validator/<run-name>/`:

| Configuration | schema | release | validator_run |
| --- | --- | --- | --- |
| development extract | bdcc_g_dev | development_G | dev_initial |
| full release | bdcc_g_full | full_G | full_initial |

Notebooks 01 to 03 compare their counts with these files by `assert`, so upload the same
CSV files to the Volume that the validator read.
