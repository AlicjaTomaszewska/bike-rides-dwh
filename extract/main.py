"""Extract Divvy Trips from the City of Chicago Socrata API into the landing zone.

One Parquet file per calendar month:
    raw/divvy_trips/year=YYYY/month=MM/trips.parquet
    raw/divvy_trips/_manifests/YYYY-MM.json

Months to extract are given as an inclusive range (START_MONTH..END_MONTH, format YYYY-MM).
When run as a Cloud Run Job with several tasks, months are split between tasks
using CLOUD_RUN_TASK_INDEX / CLOUD_RUN_TASK_COUNT.
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests

API_URL = "https://data.cityofchicago.org/resource/fg6s-gzvg.json"
PAGE_SIZE = 50_000
RAW_PREFIX = "raw/divvy_trips"

SOURCE_COLUMNS = [
    "trip_id",
    "start_time",
    "stop_time",
    "bike_id",
    "trip_duration",
    "from_station_id",
    "from_station_name",
    "to_station_id",
    "to_station_name",
    "user_type",
    "gender",
    "birth_year",
    "from_latitude",
    "from_longitude",
    "to_latitude",
    "to_longitude",
]

SCHEMA = pa.schema(
    [(c, pa.string()) for c in SOURCE_COLUMNS]
    + [
        ("_source_month", pa.string()),
        ("_batch_id", pa.string()),
        ("_extracted_at", pa.timestamp("us", tz="UTC")),
    ]
)

log = logging.getLogger("divvy-extract")


def parse_month(value: str) -> date:
    return datetime.strptime(value, "%Y-%m").date().replace(day=1)


def next_month(d: date) -> date:
    return date(d.year + (d.month == 12), d.month % 12 + 1, 1)


def month_range(start: date, end: date) -> list[date]:
    months, cur = [], start
    while cur <= end:
        months.append(cur)
        cur = next_month(cur)
    return months


def fetch_page(session: requests.Session, month: date, after_trip_id: int | None) -> list[dict]:
    where = (
        f"start_time >= '{month.isoformat()}T00:00:00' "
        f"AND start_time < '{next_month(month).isoformat()}T00:00:00'"
    )
    if after_trip_id is not None:
        where += f" AND trip_id > {after_trip_id}"
    params = {
        "$select": ",".join(SOURCE_COLUMNS),
        "$where": where,
        "$order": "trip_id",
        "$limit": PAGE_SIZE,
    }
    for attempt in range(1, 6):
        try:
            resp = session.get(API_URL, params=params, timeout=300)
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == 5:
                raise
            wait = 2**attempt
            log.warning("Request failed (%s), retry %d in %ds", exc, attempt, wait)
            time.sleep(wait)
    return []


def extract_month(session: requests.Session, month: date) -> list[dict]:
    rows: list[dict] = []
    after: int | None = None
    while True:
        page = fetch_page(session, month, after)
        rows.extend(page)
        log.info("%s: fetched %d rows (total %d)", month.strftime("%Y-%m"), len(page), len(rows))
        if len(page) < PAGE_SIZE:
            return rows
        after = int(float(page[-1]["trip_id"]))


def to_parquet_bytes(rows: list[dict], month: date, batch_id: str, extracted_at: datetime) -> bytes:
    columns = {c: [r.get(c) for r in rows] for c in SOURCE_COLUMNS}
    columns["_source_month"] = [month.strftime("%Y-%m")] * len(rows)
    columns["_batch_id"] = [batch_id] * len(rows)
    columns["_extracted_at"] = [extracted_at] * len(rows)
    table = pa.Table.from_pydict(columns, schema=SCHEMA)
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    return buf.getvalue()


class Sink:
    """Writes objects either to a GCS bucket or to a local directory."""

    def __init__(self, bucket: str | None, local_dir: str | None):
        self.local_dir = Path(local_dir) if local_dir else None
        self.bucket = None
        if bucket:
            from google.cloud import storage

            self.bucket = storage.Client().bucket(bucket)

    def write(self, path: str, data: bytes, content_type: str) -> str:
        if self.bucket is not None:
            self.bucket.blob(path).upload_from_string(data, content_type=content_type)
            return f"gs://{self.bucket.name}/{path}"
        target = self.local_dir / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        return str(target)


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-month", default=os.getenv("START_MONTH"))
    parser.add_argument("--end-month", default=os.getenv("END_MONTH"))
    parser.add_argument("--batch-id", default=os.getenv("BATCH_ID"))
    parser.add_argument("--bucket", default=os.getenv("BUCKET"))
    parser.add_argument("--local-dir", default=os.getenv("LOCAL_DIR"))
    args = parser.parse_args()

    if not args.start_month:
        parser.error("--start-month (or START_MONTH) is required")
    if not args.bucket and not args.local_dir:
        parser.error("--bucket (or BUCKET) or --local-dir is required")

    start = parse_month(args.start_month)
    end = parse_month(args.end_month) if args.end_month else start
    batch_id = args.batch_id or f"manual_{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"

    task_index = int(os.getenv("CLOUD_RUN_TASK_INDEX", "0"))
    task_count = int(os.getenv("CLOUD_RUN_TASK_COUNT", "1"))
    months = month_range(start, end)[task_index::task_count]
    log.info("Task %d/%d, batch %s, months: %s", task_index, task_count, batch_id,
             [m.strftime("%Y-%m") for m in months])

    sink = Sink(args.bucket, args.local_dir)
    session = requests.Session()
    token = os.getenv("SOCRATA_APP_TOKEN")
    if token:
        session.headers["X-App-Token"] = token

    for month in months:
        extracted_at = datetime.now(timezone.utc)
        rows = extract_month(session, month)
        ym = month.strftime("%Y-%m")
        data_path = f"{RAW_PREFIX}/year={month.year}/month={month.month:02d}/trips.parquet"
        uri = sink.write(data_path, to_parquet_bytes(rows, month, batch_id, extracted_at),
                         "application/octet-stream")
        manifest = {
            "source_month": ym,
            "batch_id": batch_id,
            "record_count": len(rows),
            "extracted_at": extracted_at.isoformat(),
            "uri": uri,
        }
        sink.write(f"{RAW_PREFIX}/_manifests/{ym}.json", json.dumps(manifest).encode(),
                   "application/json")
        log.info("%s: wrote %d rows to %s", ym, len(rows), uri)

    return 0


if __name__ == "__main__":
    sys.exit(main())
