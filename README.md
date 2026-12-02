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

Use notebook 06 for the daily close storage comparison. Use notebook 07 for the
seven-day unresolved-case trace benchmark.

Run notebooks 01–05 for the release you want to measure, with both cutoffs
published and the seven-day window selected in notebooks 04 and 05. Then run
notebook 07 with the same catalog, schema, and payment day. Use `bdcc_g_dev`
for a smoke test and `bdcc_g_full` for the report. Record the Databricks
compute and environment version in the `compute_notes` widget.

Notebook 07 checks that both designs return identical case rows and reports the
individual timings, medians, input sizes, and query plans. The saved trace
query measures reading the already published table. Record the cost of building
that table separately from notebook 05's query profile if it is unavailable in
the table's commit metrics.
