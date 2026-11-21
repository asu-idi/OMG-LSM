#!/usr/bin/env python3
"""Extract exact Storage CP event counts from a procp.log UTC time window.

The CP prints GetTime() (UTC, one-second precision) on a line before each
StorageService event. Windows are half-open [start, end). Raw logs stay outside
the benchmark repository; the compact JSON records their SHA-256 and line span.
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
from math import gcd
from pathlib import Path
import re


TIME = re.compile(rb"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun) [A-Z][a-z]{2} +\d+ \d\d:\d\d:\d\d \d{4}$")
EVENT = re.compile(
    r"^\[storage\] (NotifyCreate|NotifyLink|RequestDelete|"
    r"★DUP RequestDelete IGNORED|★UNTRACKED RequestDelete)\s+"
    r"path=(\S+) shard=(\d+)"
)
DIRECT = re.compile(r"^/kg/s(\d+)/(\d+)\.sst$")
NESTED = re.compile(r"^/kg/s(\d+)/(\d+)/(\d+)\.sst$")
BATCH = re.compile(r"^\[storage\] link-batch n=(\d+) shard=(\d+)")
COUNTER_KEYS = (
    "notify_create", "request_delete", "notify_link", "duplicate_delete",
    "untracked_delete_diagnostic", "link_batch_calls",
)


def iso_utc(text):
    try:
        value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    if value.tzinfo is None or value.utcoffset().total_seconds() != 0:
        raise argparse.ArgumentTypeError("use a UTC ISO timestamp, e.g. 2026-09-24T23:07:12Z")
    return value.astimezone(timezone.utc)


def stamp(value):
    return value.isoformat().replace("+00:00", "Z")


def path_category(path):
    nested = NESTED.fullmatch(path)
    if nested:
        return "nested", "s" + nested.group(1)
    direct = DIRECT.fullmatch(path)
    if direct:
        return "direct", "s" + direct.group(1)
    return "other", "unknown"


def count_dict(counter):
    return {key: counter.get(key, 0) for key in COUNTER_KEYS}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log", required=True, type=Path)
    parser.add_argument("--start", required=True, type=iso_utc)
    parser.add_argument("--end", required=True, type=iso_utc)
    parser.add_argument("--output", type=Path, help="write JSON; otherwise print on stdout")
    args = parser.parse_args()
    if args.end <= args.start:
        parser.error("--end must be after --start")
    duration = (args.end - args.start).total_seconds()
    digest = hashlib.sha256()
    counts = Counter()
    categories = defaultdict(Counter)
    origins = defaultdict(Counter)
    origin_categories = defaultdict(Counter)
    request_shards = defaultdict(Counter)
    malformed = []
    first = last = None
    current_time = None
    current_time_line = None
    total_lines = 0
    source_size = 0
    for number, raw in enumerate(args.log.open("rb"), 1):
        total_lines = number
        source_size += len(raw)
        digest.update(raw)
        line = raw.strip()
        if TIME.fullmatch(line):
            current_time = datetime.strptime(line.decode("ascii"), "%a %b %d %H:%M:%S %Y").replace(tzinfo=timezone.utc)
            current_time_line = number
            continue
        if current_time is None or not (args.start <= current_time < args.end):
            continue
        decoded = line.decode("utf-8", errors="replace")
        match = EVENT.match(decoded)
        if not match:
            batch = BATCH.match(decoded)
            if batch:
                counts["link_batch_calls"] += 1
            elif decoded.startswith("[storage] ") and "path=" in decoded:
                malformed.append(number)
            continue
        name, path, shard = match.groups()
        if name == "NotifyCreate":
            kind = "notify_create"
        elif name == "NotifyLink":
            kind = "notify_link"
        elif name == "RequestDelete":
            kind = "request_delete"
        elif name.startswith("★DUP"):
            kind = "duplicate_delete"
        else:
            kind = "untracked_delete_diagnostic"
        counts[kind] += 1
        category, origin = path_category(path)
        categories[category][kind] += 1
        origins[origin][kind] += 1
        origin_categories[origin + "/" + category][kind] += 1
        request_shards[shard][kind] += 1
        record = {"timestamp_utc": stamp(current_time),
                  "timestamp_line": current_time_line, "event_line": number}
        if first is None:
            first = record
        last = record
    if first is None:
        parser.error("no Storage CP events found in the selected window")
    own = counts["notify_create"]
    release = counts["request_delete"] + counts["duplicate_delete"]
    divisor = gcd(own, release)
    profile = {
        "schema_version": 1,
        "own_weight": own,
        "release_weight": release,
        "source": {"path": str(args.log), "sha256": digest.hexdigest(),
                   "size_bytes": source_size, "line_count": total_lines,
                   "timestamp_source": "procp_server GetTime(): UTC, one-second precision"},
        "window": {"start_utc": stamp(args.start), "end_utc": stamp(args.end),
                   "duration_s": duration, "bounds": "start inclusive, end exclusive",
                   "first_storage_event": first, "last_storage_event": last,
                   "observed_event_span_s": (
                       iso_utc(last["timestamp_utc"]) -
                       iso_utc(first["timestamp_utc"])).total_seconds()},
        "counts": {**count_dict(counts), "own_calls": own,
                   "release_calls": release, "all_storage_event_lines":
                   sum(counts[key] for key in COUNTER_KEYS) - counts["link_batch_calls"],
                   "by_path_category": {k: count_dict(v) for k, v in sorted(categories.items())},
                   "by_origin": {k: count_dict(v) for k, v in sorted(origins.items())},
                   "by_origin_and_category": {k: count_dict(v) for k, v in sorted(origin_categories.items())},
                   "by_request_shard": {k: count_dict(v) for k, v in sorted(request_shards.items())}},
        "rates_per_s": {"own_calls": own / duration, "release_calls": release / duration,
                        "link_mutations": counts["notify_link"] / duration},
        "ratios": {"own_to_release_raw": [own, release],
                   "own_to_release_reduced": [own // divisor, release // divisor] if divisor else [0, 0],
                   "own_over_release": own / release if release else None},
        "quality": {"malformed_storage_event_lines": malformed,
                    "has_migration_link_events": counts["notify_link"] != 0,
                    "has_duplicate_or_untracked_delete":
                    counts["duplicate_delete"] != 0 or counts["untracked_delete_diagnostic"] != 0},
    }
    rendered = json.dumps(profile, indent=2, ensure_ascii=False) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(rendered)
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
