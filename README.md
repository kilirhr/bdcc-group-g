# Big Data and Cloud Computing Project, Group G

**Payment reconciliation: can Finance sign off payment day D = 2026-01-31 at each reporting cutoff?**

Group members: Carolina Prado, Chantal Fiess, Gilberto Junior, Kali Ferguson, Khadija Belhamra, Kilian Roehrer

## What this repository does

Every morning at 08:00 UTC, Finance compares what the bank should receive for a payment day
(processor captures less reversals and completed refunds) with what the settlement providers
actually posted. The close is checked twice, at C1 (08:00 UTC on D+1) and C2 (08:00 UTC on D+2),
because later deliveries can change the answer.

The pipeline:

1. checks the raw release in Docker before it is used (source validation),
2. lands it in Databricks and profiles the sources and keys (Q1),
3. builds a snapshot of every source as it was known at C1 and at C2,
4. rebuilds every payment at both cutoffs: expected, settled, outstanding and status (Q2),
5. publishes the exception queue and the daily close with a SIGN_OFF or HOLD decision per bank and currency (Q3),
6. benchmarks the storage layouts and the seven-day trace (Q4),
7. runs as a multi-task Databricks Job that can be failed, repaired and rerun (Q5).

Result for `full_G`: Finance can sign off BANK05 EUR and holds the other eight bank and currency
groups at both cutoffs. The reasons, numbers and traces are in the project report.

## Repository structure

| Path | Content |
|---|---|
| `docker/` | Source validator (`validate_sources.py`), `Dockerfile`, `run.sh`, its own README and the validator output per run (`output/<run>/`) |
| `01_land_raw.ipynb` | Land the CSVs, check every row and delivery, compare with the validator |
| `02_profile_sources.ipynb` | Q1: source profile, key scope, join cardinality, source exclusion |
| `03_clean_snapshots.ipynb` | Snapshot of each source per cutoff: replays, versions, conflicts |
| `04_reconstruct_payments.ipynb` | Q2: `reconciliation` table and the payment trace |
| `05_exceptions_and_signoff.ipynb` | Q3: `exception_queue`, `daily_close`, C1 to C2 bridge, seven-day trace. Has the `fail_after` switch for Q5 |
| `06_Benchmarks.ipynb` | Q4: CSV vs Parquet vs date-partitioned Parquet, on-demand vs stored trace |
| `07_recovery_check.ipynb` | Q5: compares the three outputs of a recovery run with a clean run |
| `job/bdcc_g_close_job.json` | Databricks Job definition: tasks 01 to 05 with job parameters |
| `Data/` | Development extract `development_G` and the data dictionary (the full release is not stored in Git) |

## Requirements

- Docker (locally or in GitHub Codespaces) for the validator. It uses the Python standard library only.
- Databricks Free Edition with serverless compute and Unity Catalog (catalog `workspace`).
- No other dependencies: the notebooks use PySpark and Spark SQL as provided by Databricks.

## How to run

### 1. Validate the release in Docker

From the repository root (details in [docker/README.md](docker/README.md)):

```bash
docker build -t bdcc-validator:group-g docker
bash docker/run.sh Data/development_G dev_check
bash docker/run.sh <path-to>/full_G full_check
```

`run.sh` does not build the image, so the build comes first. The arguments are
`bash docker/run.sh <release-folder> <run-name> [payment-day]`, and the payment day defaults to
`2026-01-31`. The release is mounted read-only.

A run writes `run_record.json` (gate, image ID, size and SHA-256 of every input file, row checks)
and six CSVs to `docker/output/<run-name>/`: `source_profile.csv`, `cutoff_profile.csv`,
`deliveries.csv`, `rejected.csv`, `replays.csv` and `conflicts.csv`.

The runs behind the report are already in the repository: `docker/output/dev_initial` for
`development_G` and `docker/output/full_initial` for `full_G`, both with gate PASS. A run name
can be used only once, so a new run needs a new name, such as `dev_check` above. Its
`source_profile.csv` and `cutoff_profile.csv` are identical to the committed ones:

```bash
diff docker/output/dev_check/source_profile.csv docker/output/dev_initial/source_profile.csv
diff docker/output/dev_check/cutoff_profile.csv docker/output/dev_initial/cutoff_profile.csv
```

### 2. Upload to Databricks

Each release has its own schema: `bdcc_g_dev` for `development_G`, `bdcc_g_full` for `full_G`.
Run the first cells of `01_land_raw` once: they create the schema, the Volume `landing` and the
upload folders, then stop with "Missing in ..." until the files are there. Upload:

```
/Volumes/workspace/<schema>/landing/
├── <release>/                    the nine CSVs
└── validator/<validator_run>/    the validator output (run_record.json and six CSVs)
```

Use copies of the same files that the validator read: notebook 01 compares the file sizes with
`run_record.json`. The folder name under `validator/` is the value of the widget `validator_run`.

### 3. Run the notebooks or the Job

Run `01` to `05` in order with these widgets, then `06` for the benchmarks:

| Widget | Development | Full release |
|---|---|---|
| `schema` | `bdcc_g_dev` | `bdcc_g_full` |
| `release` | `development_G` | `full_G` |
| `validator_run` | `dev_initial` | `full_initial` |
| `payment_day` | `2026-01-31` | `2026-01-31` |
| `cutoff_ids` | `C1,C2` | `C1,C2` |
| `window_days` | `7` | `7` |

Or run the Job defined in `job/bdcc_g_close_job.json`. To recreate it in another workspace,
change the notebook paths to your own folder and create it with the Databricks CLI
(`databricks jobs create --json @job/bdcc_g_close_job.json`) or build the five tasks in the UI.
Every task receives the job parameters, which have the same names as the widgets. Retries and
serverless auto-optimisation are off, so a failed task stays visible until it is repaired.

All output tables are Delta tables partitioned by `cutoff_id`. Each run replaces only the cutoffs
in `cutoff_ids` (`INSERT INTO ... REPLACE WHERE`), so rerunning C2 never duplicates rows and
never touches C1.

## Outputs

| Table | Grain | Notebook |
|---|---|---|
| `reconciliation` | one row per cutoff, payment key and currency | 04 |
| `exception_queue` | one case per cutoff, affected key, currency and reason, with action and source references | 05 |
| `daily_close` | one row per cutoff, payment day, bank and currency, with totals, status counts, blocking cases and the decision | 05 |

Amounts are integer minor units. EUR and GBP are never added together.

## Notes per question

All notebooks read `catalog` and `schema` and write their tables to the selected schema. Each
notebook also reads the widgets from the table above that it needs, so set the same values
everywhere. Run the notebooks in order: each one uses the tables of the previous ones.

### Q1: sources and keys (`02_profile_sources`)

Needs notebook 01. Profiles the eight sources (rows, rejected rows, replays, versions, conflicts,
distinct keys with and without the system prefix), measures two joins before and after
(payment to bank, posting to payment) and shows why `merchant_campaigns` and
`terminal_service_tickets` are excluded. Every count is compared with the validator's
`source_profile.csv`. The ninth file, the delivery manifest, is checked in notebook 01.

### Q2: expected, settled and outstanding (`03_clean_snapshots`, `04_reconstruct_payments`)

Notebook 03 builds one snapshot per source and cutoff and compares it with the validator's
`cutoff_profile.csv`. Notebook 04 rebuilds every payment at C1 and C2, publishes
`reconciliation` and traces one payment through both snapshots. Set `trace_payment_key`
(for example `GW01|000000674`) to trace another payment; empty picks one automatically.

### Q3: exceptions and sign-off (`05_exceptions_and_signoff`)

Publishes `exception_queue` and `daily_close`, explains every change between C1 and C2 with
the source rows behind it, and lists the cases still open at C2 in the seven-day window.
Set `trace_case_key` to follow another case. Keep `fail_after = none` outside the Q5 exercise.

### Q4: benchmarks (`06_Benchmarks`)

Needs notebooks 01 to 05 with both cutoffs published. Compares CSV, plain Parquet and
date-partitioned Parquet on the same daily close query for D at C2, and the on-demand
seven-day trace with the stored trace `q3_c2_investigation`. Each configuration gets a
warm-up and repeated timed runs; the notebook checks that all designs return the same rows
and reports the runs, medians, input sizes, cache conditions and query plans. Record the
compute and environment version in the `compute_notes` widget. Layout copies are written to
`landing/benchmarks/daily_close/` for each run, outside the timed queries.

### Q5: failure, repair and rerun (Job + `07_recovery_check`)

Copy the landing files into two new schemas, `bdcc_g_clean` and `bdcc_g_recovery`, then start
the Job with "Run now with different parameters":

| Run | Parameters | Expected result |
|---|---|---|
| Clean | `schema=bdcc_g_clean`, `cutoff_ids=C1,C2`, `fail_after=none` | Reference run, all tasks succeed |
| A | `schema=bdcc_g_recovery`, `cutoff_ids=C1` | C1 published |
| B | `schema=bdcc_g_recovery`, `cutoff_ids=C2`, `fail_after=exception_queue` | Task 05 fails after `exception_queue` commits C2 and before `daily_close` (partial publication) |
| Repair of B | Repair run, no parameter changes | Task 05 finds the marker of this run and publishes `daily_close` for C2 |
| Rerun | `schema=bdcc_g_recovery`, `fail_after=none` | Same results again |

After the repair and again after the rerun, run `07_recovery_check` with
`test_schema=bdcc_g_recovery`, `clean_schema=bdcc_g_clean` and `stage=after_repair` or
`stage=after_rerun`. It checks row counts, duplicates on each table's grain, `EXCEPT ALL` in
both directions, the C1 fingerprint and the Delta history, and stores the result in
`bdcc_g_recovery.q5_recovery_check`.
