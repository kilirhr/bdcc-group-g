"""BDCC project source validator (Group G), adapted from the P2 transaction validator.

Run 'python validate_sources.py --help' for the file contract.

What it does (source validation only -- the close itself runs in Databricks):
  1. File contract   : the 9 CSVs exist and carry the dictionary columns in the supplied order.
  2. Manifest        : every row belongs to a known logical delivery and each delivery holds
                       exactly its declared number of physical rows.
  3. Row checks      : identifiers, real UTC timestamps, integer minor units, versions, codes.
  4. Replays         : same scoped key + version + identical business payload -> counted once.
  5. Conflicts       : same scoped key + version with a different payload -> listed with sources.
  6. Cutoff control  : per reporting cutoff, how many rows are available, rejected, replayed,
                       superseded, quarantined and current. Databricks must reproduce these.
Nothing is deleted: every delivered row lands in exactly one group and the counts reconcile.
"""
import argparse
import csv
import hashlib
import json
import os
import platform
import re
import sqlite3
import sys
import tempfile
import time
from collections import Counter
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

VERSION = "g-1.0"
STAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")
DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
DIGITS = re.compile(r"[0-9]+")
BIGINT_MAX = 9223372036854775807
SEP = "\x1f"  # joins key parts inside the working database; never appears in the data
CURRENCIES = {"EUR", "GBP"}  # release dictionary: both have 100 minor units per major unit

MANIFEST = "delivery_manifests"
MANIFEST_FIELDS = "delivery_id source_table source_file delivered_at logical_batch declared_row_count".split()

# One entry per candidate source, taken from DATA_DICT.xlsx.
#   key       : business key scoped to its issuing system (namespace first)
#   bare      : the same key without the namespace, to measure cross-system collisions
#   version   : version column of a versioned fact (None = unversioned)
#   effective : time the fact becomes effective (None = no such column)
#   required  : identifiers that must not be blank
#   stamps / optional_stamps / days : UTC timestamps, blank-allowed timestamps, calendar dates
#   amounts   : positive integers (minor units, basis points)
#   signed    : signed non-zero integers (provider postings already carry their sign)
#   codes     : enumerations that decide how money is counted
SOURCES = {
    "gateway_requests": dict(
        fields="""source_row_id delivery_id gateway_system gateway_reference request_timestamp
        customer_id card_token issuer_bank_id terminal_system terminal_id operation_cd
        payment_method_cd service_id channel_cd terminal_country_cd card_country_cd currency_cd
        requested_amount_minor response_cd entry_mode_cd authentication_cd device_id""".split(),
        key=["gateway_system", "gateway_reference"], bare=["gateway_reference"],
        version=None, effective="request_timestamp",
        required=["gateway_system", "gateway_reference", "terminal_system", "terminal_id"],
        stamps=["request_timestamp"], amounts=["requested_amount_minor"],
        codes={"currency_cd": CURRENCIES}),
    "processor_events": dict(
        fields="""source_row_id delivery_id processor_system event_id version processor_reference
        event_type effective_at amount_minor currency_cd settlement_due_at related_event_id""".split(),
        key=["processor_system", "event_id"], bare=["event_id"],
        version="version", effective="effective_at",
        required=["processor_system", "event_id", "processor_reference"],
        stamps=["effective_at", "settlement_due_at"], amounts=["amount_minor"],
        codes={"currency_cd": CURRENCIES, "event_type": {"AUTHORISATION", "CAPTURE", "REVERSAL"}}),
    "refund_events": dict(
        fields="""source_row_id delivery_id processor_system refund_id version processor_reference
        capture_event_id refund_status effective_at amount_minor currency_cd""".split(),
        key=["processor_system", "refund_id"], bare=["refund_id"],
        version="version", effective="effective_at",
        required=["processor_system", "refund_id", "processor_reference", "capture_event_id"],
        stamps=["effective_at"], amounts=["amount_minor"],
        codes={"currency_cd": CURRENCIES, "refund_status": {"REQUESTED", "COMPLETED"}}),
    "settlement_lines": dict(
        fields="""source_row_id delivery_id provider_system posting_id version provider_reference
        posting_type effective_at booking_date bank_id currency_cd signed_amount_minor""".split(),
        key=["provider_system", "posting_id"], bare=["posting_id"],
        version="version", effective="effective_at",
        required=["provider_system", "posting_id", "provider_reference"],  # bank_id may be missing
        stamps=["effective_at"], days=["booking_date"], signed=["signed_amount_minor"],
        codes={"currency_cd": CURRENCIES, "posting_type": {"CAPTURE", "REVERSAL", "REFUND"}}),
    "reference_mappings": dict(
        fields="""source_row_id delivery_id mapping_system mapping_id version from_system
        from_reference gateway_system gateway_reference effective_at""".split(),
        key=["mapping_system", "mapping_id"], bare=["mapping_id"],
        version="version", effective="effective_at",
        required=["mapping_system", "mapping_id", "from_system", "from_reference",
                  "gateway_system", "gateway_reference"],
        stamps=["effective_at"]),
    "terminal_assignments": dict(
        fields="""source_row_id delivery_id terminal_system assignment_id terminal_id merchant_id
        acquiring_bank_id country_cd valid_from valid_to""".split(),
        key=["terminal_system", "assignment_id"], bare=["assignment_id"],
        version=None, effective=None,
        required=["terminal_system", "assignment_id", "terminal_id", "acquiring_bank_id"],
        stamps=["valid_from", "valid_to"], interval=("valid_from", "valid_to", True)),
    "merchant_campaigns": dict(
        fields="""source_row_id delivery_id merchant_system campaign_id merchant_id campaign_start
        campaign_end channel_cd offer_type discount_basis_points""".split(),
        key=["merchant_system", "campaign_id"], bare=["campaign_id"],
        version=None, effective=None,
        required=["merchant_system", "campaign_id", "merchant_id"],
        days=["campaign_start", "campaign_end"], amounts=["discount_basis_points"],
        interval=("campaign_start", "campaign_end", False)),
    "terminal_service_tickets": dict(
        fields="""source_row_id delivery_id terminal_system ticket_id terminal_id opened_at
        closed_at issue_category priority ticket_status""".split(),
        key=["terminal_system", "ticket_id"], bare=["ticket_id"],
        version=None, effective=None,
        required=["terminal_system", "ticket_id", "terminal_id"],
        stamps=["opened_at"], optional_stamps=["closed_at"],
        interval=("opened_at", "closed_at", False)),
}


def epoch(value):
    """Seconds since 1970 for a real 'YYYY-MM-DDTHH:MM:SSZ' instant, else None.

    The pattern alone is not enough: 2026-99-99T12:00:00Z matches it and is not a time."""
    if not STAMP.fullmatch(value):
        return None
    try:
        moment = datetime(int(value[0:4]), int(value[5:7]), int(value[8:10]),
                          int(value[11:13]), int(value[14:16]), int(value[17:19]),
                          tzinfo=timezone.utc)
    except ValueError:
        return None
    return int(moment.timestamp())


def valid_day(value):
    if not DAY.fullmatch(value):
        return False
    try:
        date(int(value[0:4]), int(value[5:7]), int(value[8:10]))
    except ValueError:
        return False
    return True


def positive_integer(value):
    digits = value.lstrip("0")
    return bool(DIGITS.fullmatch(value)) and bool(digits) and len(digits) <= 19 and int(digits) <= BIGINT_MAX


def signed_integer(value):
    return positive_integer(value[1:] if value.startswith("-") else value)


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def rows(path, fields):
    """Yield (record number, list of values). Record 1 is the header, as in P2."""
    with path.open(encoding="utf-8-sig", newline="") as source:
        reader = csv.reader(source, strict=True)
        header = next(reader, None)
        if header != fields:
            raise ValueError(f"{path.name}: expected the dictionary columns in their supplied order")
        width = len(fields)
        for line, row in enumerate(reader, start=2):
            if len(row) != width:
                raise ValueError(f"{path.name}: wrong number of fields in record {line}")
            yield line, row


def read_manifest(path):
    """Return ({delivery_id: (source_table, delivered_epoch, delivered_text, declared)}, rejected rows)."""
    seen, deliveries, rejected = Counter(), {}, []
    loaded = list(rows(path, MANIFEST_FIELDS))
    for _, row in loaded:
        seen[row[0]] += 1
    for line, row in loaded:
        delivery_id, table, file_name, delivered_at, _, declared = row
        if not delivery_id.strip():
            issue = "missing_identifier"
        elif seen[delivery_id] > 1:
            issue = "duplicate_delivery_id"
        elif table not in SOURCES or file_name != f"{table}.csv":
            issue = "unknown_source"
        elif epoch(delivered_at) is None:
            issue = "invalid_timestamp"
        elif not DIGITS.fullmatch(declared):
            issue = "invalid_row_count"
        else:
            deliveries[delivery_id] = (table, epoch(delivered_at), delivered_at, int(declared))
            continue
        rejected.append((line, issue, row))
    return deliveries, rejected


def make_checker(name, spec, deliveries):
    """Build the row check for one source. Returns (reason, field) with reason '' when usable."""
    index = {field: position for position, field in enumerate(spec["fields"])}
    required = [(index[f], f) for f in spec["required"]]
    stamps = [(index[f], f) for f in spec.get("stamps", [])]
    optional_stamps = [(index[f], f) for f in spec.get("optional_stamps", [])]
    days = [(index[f], f) for f in spec.get("days", [])]
    amounts = [(index[f], f) for f in spec.get("amounts", [])]
    signed = [(index[f], f) for f in spec.get("signed", [])]
    codes = [(index[f], f, allowed) for f, allowed in spec.get("codes", {}).items()]
    version = index[spec["version"]] if spec["version"] else None
    interval = spec.get("interval")
    reversal = (index["event_type"], index["related_event_id"]) if name == "processor_events" else None

    def check(row):
        for position, field in required:
            if not row[position].strip():
                return "missing_identifier", field
        if reversal and row[reversal[0]] == "REVERSAL" and not row[reversal[1]].strip():
            return "missing_identifier", "related_event_id"
        delivery = deliveries.get(row[1])
        if delivery is None or delivery[0] != name:
            return "unknown_delivery", "delivery_id"
        for position, field in stamps:
            if epoch(row[position]) is None:
                return "invalid_timestamp", field
        for position, field in optional_stamps:
            if row[position] and epoch(row[position]) is None:
                return "invalid_timestamp", field
        for position, field in days:
            if not valid_day(row[position]):
                return "invalid_timestamp", field
        for position, field in amounts:
            if not positive_integer(row[position]):
                return "invalid_amount", field
        for position, field in signed:
            if not signed_integer(row[position]):
                return "invalid_amount", field
        if version is not None and not positive_integer(row[version]):
            return "invalid_version", spec["version"]
        for position, field, allowed in codes:
            if row[position] not in allowed:
                return "invalid_code", field
        if interval:
            start, end, strict = row[index[interval[0]]], row[index[interval[1]]], interval[2]
            if end and (end < start or (strict and end == start)):  # fixed-width UTC text sorts by time
                return "invalid_interval", interval[1]
        return "", ""

    return check


def validate_source(name, spec, path, deliveries, cutoffs, writers, workdir):
    """Two passes, as in P2: decide the groups first, then write the evidence rows."""
    fields = spec["fields"]
    index = {field: position for position, field in enumerate(fields)}
    key_at = [index[f] for f in spec["key"]]
    version_at = index[spec["version"]] if spec["version"] else None
    effective_at = index[spec["effective"]] if spec["effective"] else None
    payload_at = [p for p, f in enumerate(fields) if f not in ("source_row_id", "delivery_id")]
    check = make_checker(name, spec, deliveries)

    database = sqlite3.connect(workdir / f"{name}.sqlite")
    database.executescript("""
        PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF; PRAGMA temp_store = FILE;
        CREATE TABLE f (line INTEGER, rid TEXT, k TEXT, v INTEGER, p BLOB, d INTEGER, e INTEGER);
    """)
    os.environ["SQLITE_TMPDIR"] = str(workdir)

    delivered = Counter()          # physical rows per delivery_id, incl. repeats and rejected rows
    reasons = Counter()
    rejected_delivered = []        # delivery time of each rejected row (None = cannot be placed)
    counts = dict(delivered=0, rejected=0, replays=0, distinct_facts=0)

    def usable():
        for line, row in rows(path, fields):
            counts["delivered"] += 1
            delivered[row[1]] += 1
            issue, field = check(row)
            key = "|".join(row[p] for p in key_at)
            if issue:
                counts["rejected"] += 1
                reasons[issue] += 1
                known = deliveries.get(row[1])
                rejected_delivered.append(known[1] if known and known[0] == name else None)
                writers["rejected"].writerow(dict(
                    source_table=name, source_record=line, reason=issue, field=field,
                    source_row_id=row[0], delivery_id=row[1], business_key=key,
                    version=row[version_at] if version_at is not None else "",
                    record_json=json.dumps(dict(zip(fields, row)), separators=(",", ":"))))
                continue
            payload = hashlib.blake2b(SEP.join(row[p] for p in payload_at).encode(), digest_size=8).digest()
            yield (line, row[0], SEP.join(row[p] for p in key_at),
                   int(row[version_at]) if version_at is not None else 1, payload,
                   deliveries[row[1]][1],
                   epoch(row[effective_at]) if effective_at is not None else None)

    database.executemany("INSERT INTO f VALUES (?,?,?,?,?,?,?)", usable())
    database.execute("CREATE INDEX f_order ON f (k, v, p, d, rid, e, line)")

    # Replays: identical payload under the same scoped key and version. Keep the earliest delivery.
    database.execute("""
        CREATE TABLE ranked AS
        SELECT line, rid, k, v, p,
               row_number() OVER (PARTITION BY k, v, p ORDER BY d, rid) AS n,
               first_value(line) OVER (PARTITION BY k, v, p ORDER BY d, rid) AS kept
        FROM f""")
    replay_of = dict(database.execute("SELECT line, kept FROM ranked WHERE n > 1"))
    # Conflicts: after removing replays, one key and version still has more than one payload.
    conflict_lines = dict(database.execute("""
        SELECT line, k || '|v' || v FROM ranked
        WHERE n = 1 AND (k, v) IN (SELECT k, v FROM ranked WHERE n = 1 GROUP BY k, v HAVING count(*) > 1)"""))
    profile = dict(zip(
        ("distinct_facts", "distinct_keys", "distinct_bare_keys", "multi_version_keys", "max_version"),
        database.execute(f"""
            SELECT count(*), count(DISTINCT k), count(DISTINCT substr(k, instr(k, '{SEP}') + 1)),
                   (SELECT count(*) FROM (SELECT k FROM ranked WHERE n = 1 GROUP BY k HAVING count(DISTINCT v) > 1)),
                   coalesce(max(v), 0)
            FROM ranked WHERE n = 1""").fetchone()))
    counts.update(replays=len(replay_of), distinct_facts=profile["distinct_facts"])

    # Cutoff control totals: the same policy the Databricks pipeline applies.
    by_cutoff = []
    for cutoff_id, cutoff_text in cutoffs:
        limit = epoch(cutoff_text)
        available = sum(n for d, n in delivered.items()
                        if d in deliveries and deliveries[d][0] == name and deliveries[d][1] <= limit)
        rejected = sum(1 for moment in rejected_delivered if moment is not None and moment <= limit)
        waiting, eligible = database.execute(
            "SELECT coalesce(sum(e IS NOT NULL AND e > ?), 0), coalesce(sum(e IS NULL OR e <= ?), 0) "
            "FROM f WHERE d <= ?", (limit, limit, limit)).fetchone()
        facts, superseded, quarantined, quarantined_keys, current = database.execute("""
            WITH eligible AS (SELECT * FROM f WHERE d <= ? AND (e IS NULL OR e <= ?)),
            ranked AS (SELECT k, v, row_number() OVER (PARTITION BY k, v, p ORDER BY d, rid) AS n FROM eligible),
            facts AS (SELECT k, v, max(v) OVER (PARTITION BY k) AS top,
                             count(*) OVER (PARTITION BY k, v) AS same_version FROM ranked WHERE n = 1)
            SELECT count(*), coalesce(sum(v < top), 0),
                   coalesce(sum(v = top AND same_version > 1), 0),
                   count(DISTINCT CASE WHEN v = top AND same_version > 1 THEN k END),
                   coalesce(sum(v = top AND same_version = 1), 0)
            FROM facts""", (limit, limit)).fetchone()
        row = dict(cutoff_id=cutoff_id, cutoff_utc=cutoff_text, source_table=name,
                   delivered_by_cutoff=available, rejected=rejected, not_yet_effective=waiting,
                   replays=eligible - facts, superseded_versions=superseded,
                   quarantined_rows=quarantined, quarantined_keys=quarantined_keys,
                   current_facts=current)
        if available != rejected + waiting + (eligible - facts) + superseded + quarantined + current:
            raise ValueError(f"{name}: cutoff {cutoff_id} does not reconcile")
        by_cutoff.append(row)
    database.close()
    (workdir / f"{name}.sqlite").unlink()

    # Second pass: fetch the rows named above and write them with their source references.
    wanted = set(replay_of) | set(replay_of.values()) | set(conflict_lines)
    found = {line: row for line, row in rows(path, fields) if line in wanted} if wanted else {}
    for line in sorted(replay_of):
        row, kept = found[line], found[replay_of[line]]
        writers["replays"].writerow(dict(
            source_table=name, source_record=line, source_row_id=row[0], delivery_id=row[1],
            business_key="|".join(row[p] for p in key_at),
            version=row[version_at] if version_at is not None else "",
            kept_record=replay_of[line], kept_source_row_id=kept[0], kept_delivery_id=kept[1]))
    groups = {}
    for line, group in conflict_lines.items():
        groups.setdefault(group, []).append(line)
    for group in sorted(groups):
        members = [found[line] for line in sorted(groups[group])]
        differing = [fields[p] for p in payload_at if len({m[p] for m in members}) > 1]
        for line in sorted(groups[group]):
            row = found[line]
            writers["conflicts"].writerow(dict(
                source_table=name, conflict_group=group.replace(SEP, "|"), source_record=line,
                source_row_id=row[0], delivery_id=row[1], delivered_at=deliveries[row[1]][2],
                differing_fields=" ".join(differing),
                record_json=json.dumps(dict(zip(fields, row)), separators=(",", ":"))))

    # Manifest reconciliation: physical rows per logical delivery against the declared count.
    unknown = sum(n for d, n in delivered.items() if d not in deliveries or deliveries[d][0] != name)
    mismatched = 0
    for delivery_id in sorted(d for d, value in deliveries.items() if value[0] == name):
        _, _, delivered_at, declared = deliveries[delivery_id]
        actual = delivered.get(delivery_id, 0)
        mismatched += actual != declared
        writers["deliveries"].writerow(dict(
            source_table=name, delivery_id=delivery_id, delivered_at=delivered_at,
            declared_row_count=declared, actual_row_count=actual,
            status="MATCH" if actual == declared else "MISMATCH"))

    counts.update(
        conflict_groups=len(groups), conflict_rows=len(conflict_lines),
        distinct_keys=profile["distinct_keys"], distinct_bare_keys=profile["distinct_bare_keys"],
        multi_version_keys=profile["multi_version_keys"], max_version=profile["max_version"],
        deliveries=sum(1 for v in deliveries.values() if v[0] == name),
        mismatched_deliveries=mismatched, unknown_delivery_rows=unknown)
    if counts["delivered"] != counts["rejected"] + counts["replays"] + counts["distinct_facts"]:
        raise ValueError(f"{name}: delivered rows do not reconcile")
    return counts, dict(sorted(reasons.items())), by_cutoff


OUTPUTS = {
    "rejected": "source_table source_record reason field source_row_id delivery_id business_key version record_json",
    "replays": "source_table source_record source_row_id delivery_id business_key version kept_record kept_source_row_id kept_delivery_id",
    "conflicts": "source_table conflict_group source_record source_row_id delivery_id delivered_at differing_fields record_json",
    "deliveries": "source_table delivery_id delivered_at declared_row_count actual_row_count status",
}
PROFILE = """source_table grain_key version_column delivered rejected replays distinct_facts distinct_keys
distinct_bare_keys multi_version_keys max_version conflict_groups conflict_rows deliveries
mismatched_deliveries unknown_delivery_rows""".split()
CUTOFF = """cutoff_id cutoff_utc source_table delivered_by_cutoff rejected not_yet_effective replays
superseded_versions quarantined_rows quarantined_keys current_facts""".split()


def process(input_dir, staging, run, cutoffs):
    started = datetime.now(timezone.utc)
    clock = time.monotonic()
    files = {name: input_dir / f"{name}.csv" for name in [MANIFEST] + list(SOURCES)}
    for path in files.values():
        if not path.is_file():
            raise FileNotFoundError(f"file unavailable: {path}")
    inputs = {path.name: dict(sha256=checksum(path), bytes=path.stat().st_size) for path in files.values()}

    deliveries, manifest_rejected = read_manifest(files[MANIFEST])
    summary, reasons, cutoff_rows = {}, {}, []
    from contextlib import ExitStack
    with ExitStack() as stack, tempfile.TemporaryDirectory() as scratch:
        writers = {}
        for name, columns in OUTPUTS.items():
            stream = stack.enter_context((staging / f"{name}.csv").open("w", newline="", encoding="utf-8"))
            writers[name] = csv.DictWriter(stream, fieldnames=columns.split(), lineterminator="\n")
            writers[name].writeheader()
        for line, issue, row in manifest_rejected:
            writers["rejected"].writerow(dict(
                source_table=MANIFEST, source_record=line, reason=issue, field="", source_row_id="",
                delivery_id=row[0], business_key=row[0], version="",
                record_json=json.dumps(dict(zip(MANIFEST_FIELDS, row)), separators=(",", ":"))))
        for name, spec in SOURCES.items():
            step = time.monotonic()
            summary[name], reasons[name], by_cutoff = validate_source(
                name, spec, files[name], deliveries, cutoffs, writers, Path(scratch))
            cutoff_rows += by_cutoff
            print(f"  {name}: {json.dumps(summary[name])} ({time.monotonic() - step:.1f}s)", flush=True)

    with (staging / "source_profile.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=PROFILE, lineterminator="\n")
        writer.writeheader()
        for name, spec in SOURCES.items():
            writer.writerow(dict(summary[name], source_table=name, grain_key="+".join(spec["key"]),
                                 version_column=spec["version"] or ""))
    with (staging / "cutoff_profile.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=CUTOFF, lineterminator="\n")
        writer.writeheader()
        writer.writerows(cutoff_rows)

    for path in files.values():
        if checksum(path) != inputs[path.name]["sha256"]:
            raise ValueError(f"input changed during the run: {path.name}")
    # The gate answers one question: can every delivered row be placed in time and is every
    # delivery complete? Rejected rows, replays and conflicts are handled by policy downstream.
    blocking = (len(manifest_rejected)
                + sum(c["mismatched_deliveries"] + c["unknown_delivery_rows"] for c in summary.values()))
    record = dict(status="complete", gate="PASS" if blocking == 0 else "HOLD",
                  validator_version=VERSION, run=run, input_dir=str(input_dir), inputs=inputs,
                  manifest=dict(deliveries=len(deliveries), rejected=len(manifest_rejected)),
                  cutoffs=dict(cutoffs), counts=summary, rejection_reasons=reasons,
                  cutoff_counts=cutoff_rows, python=platform.python_version(),
                  platform=platform.machine(), image_id=os.getenv("IMAGE_ID", "unrecorded"),
                  program_sha256=checksum(Path(__file__)), start_utc=started.isoformat(),
                  elapsed_seconds=round(time.monotonic() - clock, 3),
                  output_sha256={p.name: checksum(p) for p in sorted(staging.glob("*.csv"))})
    (staging / "run_record.json").write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def main():
    parser = argparse.ArgumentParser(description="Validate one BDCC release folder into a new run folder.")
    parser.add_argument("--input-dir", type=Path, required=True,
                        help="folder holding delivery_manifests.csv and the eight source CSVs")
    parser.add_argument("--output-dir", type=Path, required=True, help="existing writable parent")
    parser.add_argument("--run", required=True, help="new folder name within the output directory")
    parser.add_argument("--payment-day", default="2026-01-31",
                        help="target payment day D (UTC). C1 = D+1 08:00Z, C2 = D+2 08:00Z")
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]*", args.run):
        parser.error("use letters, digits, dash or underscore for the run name")
    if not valid_day(args.payment_day):
        parser.error("use YYYY-MM-DD for the payment day")
    day = date.fromisoformat(args.payment_day)
    cutoffs = [(f"C{n}", f"{day + timedelta(days=n)}T08:00:00Z") for n in (1, 2)]
    if not args.input_dir.is_dir():
        print(f"INPUT ERROR: folder unavailable: {args.input_dir}", file=sys.stderr)
        return 2
    target = args.output_dir / args.run
    try:
        if target.exists():
            raise FileExistsError(f"{target} already exists; choose a new run name")
        with tempfile.TemporaryDirectory(dir=args.output_dir) as tmp:
            staged = Path(tmp) / "results"
            staged.mkdir()
            record = process(args.input_dir, staged, args.run, cutoffs)
            staged.rename(target)
    except (ValueError, csv.Error, FileNotFoundError) as error:
        print(f"INPUT ERROR: {error}", file=sys.stderr)
        return 2
    except OSError as error:
        print(f"OUTPUT ERROR: {error}", file=sys.stderr)
        return 3
    totals = {k: sum(c[k] for c in record["counts"].values())
              for k in ("delivered", "rejected", "replays", "distinct_facts", "conflict_groups")}
    print(f"COMPLETE {args.run}: gate={record['gate']} {json.dumps(totals)}")
    return 0 if record["gate"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
