from datetime import datetime
from zoneinfo import ZoneInfo

import httpx
import pyarrow.parquet as pq
from dagster import DefaultScheduleStatus, build_schedule_context, materialize

from mbta_reliability.orchestration.definitions import defs
from mbta_reliability.orchestration.static_assets import (
    STATIC_ASSETS,
    STATIC_DAILY_SCHEDULE,
    STATIC_SOURCE_TABLES,
    static_gtfs,
)
from mbta_reliability.static import static_dir, version_dir


def _client_for(*responses):
    queue = list(responses)
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        response = queue.pop(0)
        return response

    client = httpx.Client(transport=httpx.MockTransport(handler))
    client.seen = seen
    return client


def test_static_schedule_is_stopped_and_runs_daily_in_local_time():
    assert STATIC_DAILY_SCHEDULE.default_status is DefaultScheduleStatus.STOPPED
    assert STATIC_DAILY_SCHEDULE.cron_schedule == "0 4 * * *"
    assert STATIC_DAILY_SCHEDULE.execution_timezone == "America/Bogota"

    tick = STATIC_DAILY_SCHEDULE.evaluate_tick(
        build_schedule_context(
            repository_def=defs.get_repository_def(),
            scheduled_execution_time=datetime(2026, 12, 7, 4, 0, tzinfo=ZoneInfo("America/Bogota")),
        )
    )

    assert len(tick.run_requests) == 1


def test_shadow_writes_version_then_uses_etag_without_changing_files(
    tmp_path, gtfs_zip, monkeypatch
):
    data_dir = tmp_path / "shadow"
    monkeypatch.setenv("MBTA_DATA_DIR", str(data_dir))
    body = gtfs_zip()
    client = _client_for(
        httpx.Response(200, content=body, headers={"ETag": '"e1"'}),
        httpx.Response(304),
    )

    first = materialize(STATIC_ASSETS, resources={"static_http_client": client})
    assert first.success
    rows = pq.read_table(static_dir(data_dir) / "versions.parquet").to_pylist()
    assert len(rows) == 1
    target = version_dir(data_dir, rows[0]["sha12"])
    first_files = {path.name: path.stat().st_mtime_ns for path in target.iterdir()}

    second = materialize(STATIC_ASSETS, resources={"static_http_client": client})

    assert second.success
    assert len(list(static_dir(data_dir).glob("feed_version=*"))) == 1
    assert {path.name: path.stat().st_mtime_ns for path in target.iterdir()} == first_files
    assert client.seen[1].headers["If-None-Match"] == '"e1"'
    client.close()


def test_shadow_updates_etag_for_same_version_without_rewriting_files(
    tmp_path, gtfs_zip, monkeypatch
):
    data_dir = tmp_path / "shadow"
    monkeypatch.setenv("MBTA_DATA_DIR", str(data_dir))
    body = gtfs_zip()
    client = _client_for(
        httpx.Response(200, content=body, headers={"ETag": '"e1"'}),
        httpx.Response(200, content=body, headers={"ETag": '"e2"'}),
        httpx.Response(304),
    )

    first = materialize(STATIC_ASSETS, resources={"static_http_client": client})
    assert first.success
    rows = pq.read_table(static_dir(data_dir) / "versions.parquet").to_pylist()
    target = version_dir(data_dir, rows[0]["sha12"])
    first_files = {path.name: path.stat().st_mtime_ns for path in target.iterdir()}

    second = materialize(STATIC_ASSETS, resources={"static_http_client": client})

    assert second.success
    rows = pq.read_table(static_dir(data_dir) / "versions.parquet").to_pylist()
    assert len(rows) == 1
    assert rows[0]["etag"] == '"e2"'
    assert {path.name: path.stat().st_mtime_ns for path in target.iterdir()} == first_files

    third = materialize(STATIC_ASSETS, resources={"static_http_client": client})

    assert third.success
    assert client.seen[2].headers["If-None-Match"] == '"e2"'
    client.close()


def test_failed_shadow_sync_can_be_retried_without_partial_version(tmp_path, gtfs_zip, monkeypatch):
    data_dir = tmp_path / "shadow"
    monkeypatch.setenv("MBTA_DATA_DIR", str(data_dir))
    client = _client_for(
        httpx.Response(200, content=b"not a zip"),
        httpx.Response(200, content=gtfs_zip(), headers={"ETag": '"e1"'}),
    )

    failed = materialize(
        STATIC_ASSETS,
        resources={"static_http_client": client},
        raise_on_error=False,
    )

    assert not failed.success
    assert not static_dir(data_dir).exists()

    recovered = materialize(STATIC_ASSETS, resources={"static_http_client": client})

    assert recovered.success
    rows = pq.read_table(static_dir(data_dir) / "versions.parquet").to_pylist()
    assert len(rows) == 1
    assert (version_dir(data_dir, rows[0]["sha12"]) / "MBTA_GTFS.zip").is_file()
    client.close()


def test_static_asset_is_registered_in_dagster_definitions():
    specs = {spec.key.to_user_string() for spec in defs.resolve_all_asset_specs()}

    expected = {f"static/{table}" for table in STATIC_SOURCE_TABLES}
    assert expected <= specs
    assert static_gtfs in STATIC_ASSETS
