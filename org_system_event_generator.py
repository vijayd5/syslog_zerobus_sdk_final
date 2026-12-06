import argparse
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from zerobus.sdk.shared import TableProperties
from zerobus.sdk.sync import ZerobusSdk

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import record_pb2  # noqa: E402

DEFAULT_WORKSPACE_URL = "https://dbc-cce953ec-20db.cloud.databricks.com"
DEFAULT_SERVER_ENDPOINT = "https://7474645949675283.zerobus.us-east-2.cloud.databricks.com"
DEFAULT_TARGET_TABLE = "zerobus_systemlog.mountpt.streaming_events"

DEFAULT_SERVICES = [
    "finguard-ingest",
    "dqx-validator",
    "fraud-scorer",
    "alert-dispatcher",
]

SCENARIOS: list[tuple[str, str, str, str, str]] = [
    ("INFO", "BATCH_COMMIT", "SUCCESS", "", "Committed batch of synthetic events"),
    ("INFO", "HEARTBEAT", "SUCCESS", "", "Service heartbeat check passed"),
    ("WARN", "RULE_VIOLATION", "QUARANTINED", "DQ_NULL_AMOUNT", "Flagged record with missing amount"),
    ("WARN", "RETRY_ATTEMPT", "RETRYING", "TRANSIENT_TIMEOUT", "Retrying downstream call after timeout"),
    ("ERROR", "PIPELINE_FAILURE", "FAILED", "ERR_STAGE_500", "Unhandled error while processing events"),
]


def build_simulated_log_event(
    service_name: str | None = None,
    environment: str = "dev",
    rng: random.Random | None = None,
) -> record_pb2.StreamingEvent:
    """Build a StreamingEvent protobuf message matching record.proto."""
    r = rng or random
    svc = service_name or r.choice(DEFAULT_SERVICES)
    level, event_type, status, error_code, base_msg = r.choice(SCENARIOS)

    now_utc = datetime.now(timezone.utc)
    event_dt = now_utc - timedelta(seconds=r.randint(0, 120))
    event_ts_us = int(event_dt.timestamp() * 1_000_000)
    ingested_at_us = int(now_utc.timestamp() * 1_000_000)
    event_date_int = int(event_dt.strftime("%Y%m%d"))
    duration_ms = r.randint(15, 4500)

    msg = record_pb2.StreamingEvent(
        event_id=str(uuid.uuid4()),
        event_timestamp=event_ts_us,
        event_date=event_date_int,
        ingested_at=ingested_at_us,
        service_name=svc,
        environment=environment,
        host_or_cluster_id=f"node-{r.randint(1, 6):02d}",
        trace_id=f"trc-{uuid.uuid4().hex[:12]}",
        job_or_run_id=f"run-{r.randint(1000, 9999)}",
        log_level=level,
        event_type=event_type,
        status=status,
        error_code=error_code,
        duration_ms=duration_ms,
        event_message=f"{base_msg} ({svc})",
    )
    msg.context["batch_id"] = str(r.randint(100, 999))
    msg.context["records_processed"] = str(r.randint(10, 5000))
    msg.context["synthetic"] = "true"
    return msg


def stream_log_events(
    interval_seconds: float = 0.2,
    max_events: int | None = None,
    dry_run: bool = True,
    service_name: str | None = None,
) -> None:
    """Continuously generate log events; prints locally in dry_run or streams via ZerobusSdk."""
    workspace_url = os.environ.get("DATABRICKS_WORKSPACE_URL", DEFAULT_WORKSPACE_URL)
    server_endpoint = os.environ.get("ZEROBUS_SERVER_ENDPOINT", DEFAULT_SERVER_ENDPOINT)
    table_name = os.environ.get("TARGET_TABLE", DEFAULT_TARGET_TABLE).strip()

    if dry_run:
        print(f"[DRY RUN] Generating StreamingEvent records for '{table_name}' every {interval_seconds}s")
        sent = 0
        try:
            while max_events is None or sent < max_events:
                event = build_simulated_log_event(service_name=service_name)
                print(event)
                sent += 1
                time.sleep(interval_seconds)
        except KeyboardInterrupt:
            print("Stopped log generator.")
        return

    client_id = os.environ.get("DATABRICKS_CLIENT_ID")
    client_secret = os.environ.get("DATABRICKS_CLIENT_SECRET")

    if not client_id or not client_secret:
        raise ValueError("Set DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET before streaming.")

    sdk = ZerobusSdk(server_endpoint, workspace_url)
    descriptor_bytes = record_pb2.StreamingEvent.DESCRIPTOR.file.serialized_pb
    table_properties = TableProperties(table_name, descriptor_bytes)
    stream = sdk.create_stream(client_id, client_secret, table_properties)

    print(f"Starting log generator -> {table_name} ({workspace_url})")
    sent = 0
    try:
        while max_events is None or sent < max_events:
            event = build_simulated_log_event(service_name=service_name)
            stream.ingest_record_offset(event)
            print(event.event_id, event.log_level, event.event_message)
            sent += 1
            time.sleep(interval_seconds)
        stream.flush()
    except KeyboardInterrupt:
        print("Stopped log generator.")
    finally:
        stream.close()


def _cli() -> None:
    parser = argparse.ArgumentParser(description="Simulate and stream StreamingEvent records.")
    parser.add_argument("--interval", type=float, default=0.2, help="Sleep interval in seconds")
    parser.add_argument("--max-events", type=int, default=10, help="Number of events to emit (0 for infinite)")
    parser.add_argument("--live", action="store_true", help="Send via ZerobusSdk instead of dry-run")
    parser.add_argument("--service", type=str, default=None, help="Optional fixed service_name")
    args = parser.parse_args()

    limit = None if args.max_events == 0 else args.max_events
    stream_log_events(
        interval_seconds=args.interval,
        max_events=limit,
        dry_run=not args.live,
        service_name=args.service,
    )


if __name__ == "__main__":
    _cli()