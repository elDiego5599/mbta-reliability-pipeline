"""Generate a small synthetic dataset for a full dbt build."""

import argparse
import csv
import io
import shutil
import zipfile
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from google.transit import gtfs_realtime_pb2

from mbta_reliability.bronze import write_snapshot
from mbta_reliability.poller import FetchLog
from mbta_reliability.silver import compact_hour
from mbta_reliability.static import sync_static

SERVICE_DATE = "20261125"
SERVICE_DAY = datetime(2026, 11, 25, tzinfo=ZoneInfo("America/New_York"))
SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 60 * SECONDS_PER_MINUTE
SERVICE_START_HOUR = 7
START = SERVICE_DAY.replace(hour=SERVICE_START_HOUR)
SERVICE_START_SECONDS = SERVICE_START_HOUR * SECONDS_PER_HOUR
WINDOW_HOURS = 2
WINDOW_S = WINDOW_HOURS * SECONDS_PER_HOUR
POLL_INTERVAL_S = 30
VOLUME_LOOKBACK_DAYS = 7
TRIP_UPDATE_POLL_INTERVAL_S = 5 * SECONDS_PER_MINUTE
ALERTS_POLL_INTERVAL_S = SECONDS_PER_MINUTE
ROUTE_ID = "fixture-route"
PRIOR_ROUTE_ID = "fixture-prior-route"
STOP_IDS = ("fixture-stop-1", "fixture-stop-2", "fixture-stop-3", "fixture-stop-4")
STOP_COORDINATE_SPACING_DEG = 0.015
METERS_PER_LATITUDE_DEGREE = 111_195
SEGMENT_DISTANCE_M = STOP_COORDINATE_SPACING_DEG * METERS_PER_LATITUDE_DEGREE
STOP_COORDINATES = tuple(
    (42.0 + index * STOP_COORDINATE_SPACING_DEG, -71.0) for index in range(len(STOP_IDS))
)
TRIP_COUNT = 12
TRIP_SPACING_S = 9 * SECONDS_PER_MINUTE
STOP_SPACING_S = 270
LATE_TRIP_INDEX = 4
LATE_TRIP_ID = f"fixture-trip-{LATE_TRIP_INDEX:02d}"
LATE_TRIP_DELAY_S = 120
DELAY_START_STOP_SEQUENCE = 2
DELAY_START_ELAPSED_S = (DELAY_START_STOP_SEQUENCE - 1) * STOP_SPACING_S
GAP_START_OFFSET_S = 118 * SECONDS_PER_MINUTE
GAP_DURATION_S = 60
ALERT_DURATION_S = SECONDS_PER_HOUR
FIXTURE_PID = 0
FEEDS = ("VehiclePositions", "TripUpdates", "Alerts")


def _csv_text(headers: list[str], rows: Iterable[Mapping[str, object]]) -> str:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=headers, lineterminator="\n", restval="")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def _make_gtfs_zip() -> bytes:
    trips: list[dict[str, object]] = []
    stop_times: list[dict[str, object]] = []
    route_patterns = [
        {
            "route_pattern_id": "fixture-pattern",
            "route_id": ROUTE_ID,
            "direction_id": "0",
            "route_pattern_name": "Fixture pattern",
            "route_pattern_typicality": "1",
            "route_pattern_sort_order": "1",
            "representative_trip_id": "fixture-trip-00",
            "canonical_route_pattern": "1",
        }
    ]
    for trip_index in range(TRIP_COUNT):
        trip_id = f"fixture-trip-{trip_index:02d}"
        trips.append(
            {
                "route_id": ROUTE_ID,
                "service_id": "fixture-weekday",
                "trip_id": trip_id,
                "trip_headsign": f"Fixture trip {trip_index:02d}",
                "direction_id": "0",
                "shape_id": "fixture-shape",
                "wheelchair_accessible": "0",
                "trip_route_type": "3",
                "route_pattern_id": "fixture-pattern",
                "bikes_allowed": "0",
            }
        )
        trip_start = trip_index * TRIP_SPACING_S
        for sequence, stop_id in enumerate(STOP_IDS, start=1):
            seconds = SERVICE_START_SECONDS + trip_start + (sequence - 1) * STOP_SPACING_S
            time_text = (
                f"{seconds // SECONDS_PER_HOUR:02d}:"
                f"{(seconds % SECONDS_PER_HOUR) // SECONDS_PER_MINUTE:02d}:"
                f"{seconds % SECONDS_PER_MINUTE:02d}"
            )
            stop_times.append(
                {
                    "trip_id": trip_id,
                    "arrival_time": time_text,
                    "departure_time": time_text,
                    "stop_id": stop_id,
                    "stop_sequence": str(sequence),
                    "pickup_type": "0",
                    "drop_off_type": "0",
                    "timepoint": "1",
                    "checkpoint_id": f"fixture-checkpoint-{sequence}",
                    "continuous_pickup": "0",
                    "continuous_drop_off": "0",
                }
            )

    members = {
        "agency.txt": _csv_text(
            ["agency_id", "agency_name", "agency_url", "agency_timezone"],
            [
                {
                    "agency_id": "fixture-agency",
                    "agency_name": "Fixture Transit",
                    "agency_url": "https://example.invalid",
                    "agency_timezone": "America/New_York",
                }
            ],
        ),
        "feed_info.txt": _csv_text(
            ["feed_version", "feed_start_date", "feed_end_date"],
            [
                {
                    "feed_version": "fixture-v1",
                    "feed_start_date": SERVICE_DATE,
                    "feed_end_date": SERVICE_DATE,
                }
            ],
        ),
        "routes.txt": _csv_text(
            [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
                "route_url",
                "route_color",
                "route_text_color",
                "route_sort_order",
                "route_fare_class",
                "line_id",
                "listed_route",
                "network_id",
            ],
            [
                {
                    "route_id": ROUTE_ID,
                    "agency_id": "fixture-agency",
                    "route_short_name": "F1",
                    "route_long_name": "Fixture Line",
                    "route_desc": "Local bus",
                    "route_type": "3",
                    "route_color": "336699",
                    "route_text_color": "FFFFFF",
                    "route_sort_order": "1",
                    "line_id": "fixture-line",
                    "listed_route": "1",
                }
            ],
        ),
        "stops.txt": _csv_text(
            [
                "stop_id",
                "stop_code",
                "stop_name",
                "stop_desc",
                "platform_code",
                "platform_name",
                "stop_lat",
                "stop_lon",
                "zone_id",
                "stop_address",
                "stop_url",
                "level_id",
                "location_type",
                "parent_station",
                "wheelchair_boarding",
                "municipality",
                "on_street",
                "at_street",
                "vehicle_type",
            ],
            [
                {
                    "stop_id": stop_id,
                    "stop_name": f"Fixture Stop {sequence}",
                    "stop_lat": f"{latitude:.6f}",
                    "stop_lon": f"{longitude:.6f}",
                    "location_type": "0",
                    "wheelchair_boarding": "0",
                    "municipality": "Fixture",
                    "vehicle_type": "3",
                }
                for sequence, (stop_id, (latitude, longitude)) in enumerate(
                    zip(STOP_IDS, STOP_COORDINATES, strict=True), start=1
                )
            ],
        ),
        "trips.txt": _csv_text(
            [
                "route_id",
                "service_id",
                "trip_id",
                "trip_headsign",
                "trip_short_name",
                "direction_id",
                "block_id",
                "shape_id",
                "wheelchair_accessible",
                "trip_route_type",
                "route_pattern_id",
                "bikes_allowed",
            ],
            trips,
        ),
        "stop_times.txt": _csv_text(
            [
                "trip_id",
                "arrival_time",
                "departure_time",
                "stop_id",
                "stop_sequence",
                "stop_headsign",
                "pickup_type",
                "drop_off_type",
                "timepoint",
                "checkpoint_id",
                "continuous_pickup",
                "continuous_drop_off",
            ],
            stop_times,
        ),
        "route_patterns.txt": _csv_text(
            [
                "route_pattern_id",
                "route_id",
                "direction_id",
                "route_pattern_name",
                "route_pattern_time_desc",
                "route_pattern_typicality",
                "route_pattern_sort_order",
                "representative_trip_id",
                "canonical_route_pattern",
            ],
            route_patterns,
        ),
        "shapes.txt": _csv_text(
            [
                "shape_id",
                "shape_pt_lat",
                "shape_pt_lon",
                "shape_pt_sequence",
                "shape_dist_traveled",
            ],
            [
                {
                    "shape_id": "fixture-shape",
                    "shape_pt_lat": f"{latitude:.6f}",
                    "shape_pt_lon": f"{longitude:.6f}",
                    "shape_pt_sequence": str(sequence),
                    "shape_dist_traveled": f"{(sequence - 1) * SEGMENT_DISTANCE_M:.1f}",
                }
                for sequence, (latitude, longitude) in enumerate(STOP_COORDINATES, start=1)
            ],
        ),
        "calendar.txt": _csv_text(
            [
                "service_id",
                "monday",
                "tuesday",
                "wednesday",
                "thursday",
                "friday",
                "saturday",
                "sunday",
                "start_date",
                "end_date",
            ],
            [
                {
                    "service_id": "fixture-weekday",
                    "monday": "0",
                    "tuesday": "0",
                    "wednesday": "1",
                    "thursday": "0",
                    "friday": "0",
                    "saturday": "0",
                    "sunday": "0",
                    "start_date": SERVICE_DATE,
                    "end_date": SERVICE_DATE,
                }
            ],
        ),
        "calendar_dates.txt": _csv_text(
            ["service_id", "date", "exception_type", "holiday_name"],
            [],
        ),
    }

    output = io.BytesIO()
    with zipfile.ZipFile(output, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, body in members.items():
            info = zipfile.ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, body.encode("utf-8"))
    return output.getvalue()


def _header(header_ts: int) -> gtfs_realtime_pb2.FeedMessage:
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = header_ts
    return message


def _position_for(elapsed_s: int) -> tuple[float, float, int]:
    stop_index = min(elapsed_s // STOP_SPACING_S, len(STOP_IDS) - 2)
    if elapsed_s >= STOP_SPACING_S * (len(STOP_IDS) - 1):
        fraction = 1.0
    else:
        fraction = (elapsed_s - stop_index * STOP_SPACING_S) / STOP_SPACING_S
    start_lat, start_lon = STOP_COORDINATES[stop_index]
    end_lat, end_lon = STOP_COORDINATES[stop_index + 1]
    latitude = start_lat + (end_lat - start_lat) * fraction
    longitude = start_lon + (end_lon - start_lon) * fraction
    sequence = min(len(STOP_IDS), max(1, (elapsed_s - POLL_INTERVAL_S) // STOP_SPACING_S + 2))
    return latitude, longitude, sequence


def _vehicle_snapshot(
    header_ts: int,
    trips: list[tuple[str, int]],
    service_date: str = SERVICE_DATE,
    route_id: str = ROUTE_ID,
) -> bytes:
    message = _header(header_ts)
    for trip_id, trip_start in trips:
        elapsed_s = header_ts - trip_start
        delay_s = LATE_TRIP_DELAY_S if trip_id == LATE_TRIP_ID else 0
        last_stop_elapsed_s = STOP_SPACING_S * (len(STOP_IDS) - 1)
        if not 0 <= elapsed_s <= last_stop_elapsed_s + delay_s:
            continue
        if trip_id == LATE_TRIP_ID:
            elapsed_s -= min(delay_s, max(0, elapsed_s - DELAY_START_ELAPSED_S))
        entity = message.entity.add()
        entity.id = f"entity-{trip_id}"
        vehicle = entity.vehicle
        vehicle.vehicle.id = f"vehicle-{trip_id}"
        vehicle.trip.trip_id = trip_id
        vehicle.trip.route_id = route_id
        vehicle.trip.direction_id = 0
        vehicle.trip.start_date = service_date
        vehicle.timestamp = header_ts
        latitude, longitude, sequence = _position_for(elapsed_s)
        vehicle.position.latitude = latitude
        vehicle.position.longitude = longitude
        vehicle.current_stop_sequence = sequence
        vehicle.stop_id = STOP_IDS[min(sequence - 1, len(STOP_IDS) - 1)]
        vehicle.current_status = (
            gtfs_realtime_pb2.VehiclePosition.STOPPED_AT
            if elapsed_s % STOP_SPACING_S == 0
            else gtfs_realtime_pb2.VehiclePosition.IN_TRANSIT_TO
        )
    return message.SerializeToString()


def _trip_updates_snapshot(header_ts: int, trip_id: str) -> bytes:
    message = _header(header_ts)
    entity = message.entity.add()
    entity.id = f"update-{trip_id}"
    update = entity.trip_update
    update.trip.trip_id = trip_id
    update.trip.route_id = ROUTE_ID
    update.trip.direction_id = 0
    update.trip.start_date = SERVICE_DATE
    stop_update = update.stop_time_update.add()
    stop_update.stop_sequence = 2
    stop_update.stop_id = STOP_IDS[1]
    stop_update.arrival.time = header_ts
    stop_update.arrival.delay = 0
    stop_update.departure.time = header_ts
    stop_update.departure.delay = 0
    return message.SerializeToString()


def _alert_snapshot(header_ts: int, revision: int) -> bytes:
    message = _header(header_ts)
    entity = message.entity.add()
    entity.id = "fixture-alert"
    alert = entity.alert
    period = alert.active_period.add()
    period.start = header_ts
    period.end = header_ts + ALERT_DURATION_S
    informed = alert.informed_entity.add()
    informed.route_id = ROUTE_ID
    alert.header_text.translation.add(text=f"Fixture service notice {revision}", language="en")
    return message.SerializeToString()


def _fetch_log_row(
    feed: str,
    attempt_at: int,
    *,
    status: int,
    payload: bytes | None,
    outcome: str,
    header_ts: int | None,
) -> dict[str, object]:
    return {
        "feed": feed,
        "attempt": 1,
        "attempt_at": float(attempt_at),
        "status": status,
        "bytes": len(payload) if payload is not None else 0,
        "latency_ms": 0,
        "error": None,
        "header_ts": header_ts,
        "stale": False if payload is not None else None,
        "outcome": outcome,
    }


def build(data_dir: Path) -> None:
    """Write the synthetic static, realtime, and fetch-log inputs."""
    data_dir = Path(data_dir)
    if data_dir.exists() and any(data_dir.iterdir()):
        message = f"refusing to write fixture into non-empty output directory: {data_dir}"
        raise FileExistsError(message)
    bronze_dir = data_dir / "bronze"
    data_dir.mkdir(parents=True, exist_ok=True)

    static_zip = _make_gtfs_zip()
    fixed_now = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)
    with httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                content=static_zip,
                headers={"ETag": '"fixture-v1"'},
                request=request,
            )
        )
    ) as client:
        sync_static(client, data_dir, now=lambda: fixed_now)

    trip_starts = [
        (
            f"fixture-trip-{index:02d}",
            int((START + timedelta(seconds=index * TRIP_SPACING_S)).timestamp()),
        )
        for index in range(TRIP_COUNT)
    ]
    prior_service_date = (SERVICE_DAY - timedelta(days=VOLUME_LOOKBACK_DAYS)).strftime("%Y%m%d")
    prior_trip_starts = [
        (trip_id, trip_start - VOLUME_LOOKBACK_DAYS * SECONDS_PER_HOUR * 24)
        for trip_id, trip_start in trip_starts
    ]
    rows: list[dict[str, object]] = []
    hours: dict[str, set[tuple[str, int]]] = {feed: set() for feed in FEEDS}
    start_ts = int(START.timestamp())

    try:
        prior_start_ts = start_ts - VOLUME_LOOKBACK_DAYS * SECONDS_PER_HOUR * 24
        for offset in range(0, SECONDS_PER_HOUR, POLL_INTERVAL_S):
            header_ts = prior_start_ts + offset
            payload = _vehicle_snapshot(
                header_ts,
                prior_trip_starts,
                service_date=prior_service_date,
                route_id=PRIOR_ROUTE_ID,
            )
            write_snapshot(data_dir, "VehiclePositions", header_ts, payload)
            at = datetime.fromtimestamp(header_ts, UTC)
            hours["VehiclePositions"].add((at.strftime("%Y-%m-%d"), at.hour))

        for offset in range(0, WINDOW_S, POLL_INTERVAL_S):
            if GAP_START_OFFSET_S <= offset < GAP_START_OFFSET_S + GAP_DURATION_S:
                continue
            header_ts = start_ts + offset
            payload = _vehicle_snapshot(header_ts, trip_starts)
            write_snapshot(data_dir, "VehiclePositions", header_ts, payload)
            at = datetime.fromtimestamp(header_ts, UTC)
            hours["VehiclePositions"].add((at.strftime("%Y-%m-%d"), at.hour))
            rows.append(
                _fetch_log_row(
                    "VehiclePositions",
                    header_ts,
                    status=200,
                    payload=payload,
                    outcome="written",
                    header_ts=header_ts,
                )
            )

        for offset in range(0, WINDOW_S, TRIP_UPDATE_POLL_INTERVAL_S):
            header_ts = start_ts + offset
            trip_id = trip_starts[min(offset // TRIP_UPDATE_POLL_INTERVAL_S, TRIP_COUNT - 1)][0]
            payload = _trip_updates_snapshot(header_ts, trip_id)
            write_snapshot(data_dir, "TripUpdates", header_ts, payload)
            at = datetime.fromtimestamp(header_ts, UTC)
            hours["TripUpdates"].add((at.strftime("%Y-%m-%d"), at.hour))
            rows.append(
                _fetch_log_row(
                    "TripUpdates",
                    header_ts,
                    status=200,
                    payload=payload,
                    outcome="written",
                    header_ts=header_ts,
                )
            )

        for offset in range(0, WINDOW_S, ALERTS_POLL_INTERVAL_S):
            attempt_at = start_ts + offset
            if offset in (0, SECONDS_PER_HOUR):
                header_ts = attempt_at
                payload = _alert_snapshot(header_ts, offset // SECONDS_PER_HOUR + 1)
                write_snapshot(data_dir, "Alerts", header_ts, payload)
                at = datetime.fromtimestamp(header_ts, UTC)
                hours["Alerts"].add((at.strftime("%Y-%m-%d"), at.hour))
                rows.append(
                    _fetch_log_row(
                        "Alerts",
                        attempt_at,
                        status=200,
                        payload=payload,
                        outcome="written",
                        header_ts=header_ts,
                    )
                )
            else:
                rows.append(
                    _fetch_log_row(
                        "Alerts",
                        attempt_at,
                        status=304,
                        payload=None,
                        outcome="unchanged",
                        header_ts=None,
                    )
                )

        for feed, feed_hours in hours.items():
            for date, hour in sorted(feed_hours):
                compact_hour(data_dir, feed, date, hour)
    finally:
        if bronze_dir.exists():
            shutil.rmtree(bronze_dir)

    fetch_log = FetchLog(data_dir, pid=FIXTURE_PID, start_ts=start_ts)
    for row in rows:
        fetch_log.append(row)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out_dir", type=Path)
    args = parser.parse_args()
    build(args.out_dir)


if __name__ == "__main__":
    main()
