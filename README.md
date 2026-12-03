# Big Data and Cloud Computing Project Group G

Required Volume layout:
/Volumes/workspace/bdcc_g_dev/landing/
└── development_G/
   ├── delivery_manifests.csv
   ├── gateway_requests.csv
   ├── processor_events.csv
   ├── refund_events.csv
   ├── settlement_lines.csv
   ├── reference_mappings.csv
   ├── terminal_assignments.csv
   ├── merchant_campaigns.csv
   └── terminal_service_tickets.csv

## Task 4 benchmarks

Use [06_Benchmarks.ipynb](06_Benchmarks.ipynb) for both the daily close storage
comparison and the seven-day unresolved-case trace benchmark.

Run notebooks 01–05 with both cutoffs published and the seven-day window
selected in notebooks 04 and 05. For a development benchmark, run notebook
06 with the same catalog, `bdcc_g_dev` schema, and payment day. Record the
Databricks compute and environment version in the `compute_notes` widget.

Notebook 06 checks all three daily layouts against the published Daily Close
and checks that both historical designs return identical case rows. It reports
individual timings, medians, input sizes, cache conditions, and query plans.
Daily layout copies are written to a new folder under
`landing/benchmarks/daily_close/` for each run. Their creation and the refresh
of the saved trace are outside the timed queries. Use notebook 05's query
profile for the trace refresh time if it is unavailable in the commit metrics.
