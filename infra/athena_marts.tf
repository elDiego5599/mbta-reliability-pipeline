locals {
  mart_tables = {
    mart_dim_routes = {
      mart_dir = "dim_routes"
      columns = [
        { name = "route_id", type = "string" },
        { name = "feed_version", type = "string" },
        { name = "route_short_name", type = "string" },
        { name = "route_long_name", type = "string" },
        { name = "route_desc", type = "string" },
        { name = "route_type", type = "int" },
        { name = "mode", type = "string" },
        { name = "route_color", type = "string" },
        { name = "route_text_color", type = "string" },
        { name = "route_sort_order", type = "int" },
        { name = "line_id", type = "string" },
        { name = "is_in_scope", type = "boolean" },
      ]
    }
    mart_dim_stops = {
      mart_dir = "dim_stops"
      columns = [
        { name = "stop_id", type = "string" },
        { name = "feed_version", type = "string" },
        { name = "stop_name", type = "string" },
        { name = "station_id", type = "string" },
        { name = "parent_station", type = "string" },
        { name = "location_type", type = "int" },
        { name = "platform_name", type = "string" },
        { name = "stop_lat", type = "double" },
        { name = "stop_lon", type = "double" },
        { name = "municipality", type = "string" },
      ]
    }
    mart_fct_headways = {
      mart_dir = "fct_headways"
      columns = [
        { name = "service_date", type = "date" },
        { name = "route_id", type = "string" },
        { name = "direction_id", type = "int" },
        { name = "feed_version", type = "string" },
        { name = "station_id", type = "string" },
        { name = "stop_id", type = "string" },
        { name = "stop_sequence", type = "int" },
        { name = "trip_id", type = "string" },
        { name = "prev_trip_id", type = "string" },
        { name = "route_pattern_id", type = "string" },
        { name = "prev_route_pattern_id", type = "string" },
        { name = "trip_source", type = "string" },
        { name = "crossing_ts", type = "double" },
        { name = "prev_crossing_ts", type = "double" },
        { name = "crossing_local", type = "timestamp" },
        { name = "hour_start_ts", type = "bigint" },
        { name = "headway_s", type = "double" },
        { name = "crossing_method", type = "string" },
        { name = "prev_crossing_method", type = "string" },
        { name = "crossing_uncertainty_s", type = "bigint" },
        { name = "prev_crossing_uncertainty_s", type = "bigint" },
        { name = "headway_uncertainty_s", type = "bigint" },
        { name = "headway_status", type = "string" },
      ]
    }
    mart_fct_schedule_adherence = {
      mart_dir = "fct_schedule_adherence"
      columns = [
        { name = "service_date", type = "date" },
        { name = "trip_id", type = "string" },
        { name = "stop_sequence", type = "int" },
        { name = "route_id", type = "string" },
        { name = "direction_id", type = "int" },
        { name = "route_pattern_id", type = "string" },
        { name = "feed_version", type = "string" },
        { name = "stop_id", type = "string" },
        { name = "station_id", type = "string" },
        { name = "checkpoint_id", type = "string" },
        { name = "crossing_ts", type = "double" },
        { name = "crossing_local", type = "timestamp" },
        { name = "scheduled_ts", type = "double" },
        { name = "scheduled_local", type = "timestamp" },
        { name = "scheduled_reference", type = "string" },
        { name = "hour_start_ts", type = "bigint" },
        { name = "adherence_s", type = "double" },
        { name = "is_on_time", type = "boolean" },
        { name = "crossing_method", type = "string" },
        { name = "crossing_uncertainty_s", type = "bigint" },
        { name = "adherence_status", type = "string" },
      ]
    }
    mart_fct_segment_speeds = {
      mart_dir = "fct_segment_speeds"
      columns = [
        { name = "service_date", type = "date" },
        { name = "trip_id", type = "string" },
        { name = "route_id", type = "string" },
        { name = "direction_id", type = "int" },
        { name = "route_pattern_id", type = "string" },
        { name = "trip_source", type = "string" },
        { name = "feed_version", type = "string" },
        { name = "shape_id", type = "string" },
        { name = "from_stop_sequence", type = "int" },
        { name = "to_stop_sequence", type = "int" },
        { name = "from_stop_id", type = "string" },
        { name = "to_stop_id", type = "string" },
        { name = "from_station_id", type = "string" },
        { name = "to_station_id", type = "string" },
        { name = "from_crossing_ts", type = "double" },
        { name = "to_crossing_ts", type = "double" },
        { name = "from_crossing_local", type = "timestamp" },
        { name = "hour_start_ts", type = "bigint" },
        { name = "travel_time_s", type = "double" },
        { name = "distance_m", type = "double" },
        { name = "speed_kmh", type = "double" },
        { name = "from_crossing_method", type = "string" },
        { name = "to_crossing_method", type = "string" },
        { name = "from_crossing_uncertainty_s", type = "bigint" },
        { name = "to_crossing_uncertainty_s", type = "bigint" },
        { name = "segment_status", type = "string" },
      ]
    }
    mart_agg_route_hour_reliability = {
      mart_dir = "agg_route_hour_reliability"
      columns = [
        { name = "service_date", type = "date" },
        { name = "route_id", type = "string" },
        { name = "direction_id", type = "int" },
        { name = "hour_start_ts", type = "bigint" },
        { name = "hour_start_local", type = "timestamp" },
        { name = "local_hour", type = "int" },
        { name = "station_id", type = "string" },
        { name = "scheduled_headway_count", type = "bigint" },
        { name = "scheduled_headway_p50_s", type = "double" },
        { name = "is_frequent", type = "boolean" },
        { name = "vp_coverage", type = "double" },
        { name = "headway_count", type = "bigint" },
        { name = "valid_headway_count", type = "bigint" },
        { name = "excluded_uncertainty_count", type = "bigint" },
        { name = "excluded_clamped_count", type = "bigint" },
        { name = "headway_status", type = "string" },
        { name = "headway_p50_s", type = "double" },
        { name = "headway_p90_s", type = "double" },
        { name = "headway_ratio", type = "double" },
        { name = "bunching_rate", type = "double" },
        { name = "gapping_rate", type = "double" },
        { name = "adherence_count", type = "bigint" },
        { name = "valid_adherence_count", type = "bigint" },
        { name = "on_time_share", type = "double" },
        { name = "adherence_p50_s", type = "double" },
      ]
    }
  }
}

resource "aws_glue_catalog_table" "marts" {
  for_each = local.mart_tables

  name          = each.key
  database_name = aws_glue_catalog_database.mbta_reliability.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "EXTERNAL"            = "TRUE"
    "classification"      = "parquet"
    "parquet.compression" = "ZSTD"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/marts/${each.value.mart_dir}/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
      parameters = {
        "serialization.format" = "1"
      }
    }

    dynamic "columns" {
      for_each = each.value.columns
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}

resource "aws_athena_named_query" "mart_route_reliability_by_hour" {
  name      = "mart_route_reliability_by_hour"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      a.route_id,
      r.mode,
      a.local_hour,
      count(*) AS route_hours,
      avg(a.on_time_share) AS avg_on_time_share,
      avg(a.headway_p50_s) AS avg_headway_p50_s,
      avg(a.bunching_rate) AS avg_bunching_rate,
      avg(a.gapping_rate) AS avg_gapping_rate
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_agg_route_hour_reliability"].name} AS a
    JOIN ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_dim_routes"].name} AS r
      ON a.route_id = r.route_id
    WHERE r.is_in_scope = true
      AND a.service_date >= DATE '2026-11-25'
      AND a.headway_status = 'reported'
    GROUP BY a.route_id, r.mode, a.local_hour
    ORDER BY a.route_id, a.local_hour;
  SQL

  depends_on = [aws_glue_catalog_table.marts]
}

resource "aws_athena_named_query" "mart_slowest_corridor_segments" {
  name      = "mart_slowest_corridor_segments"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      s.route_id,
      r.mode,
      fs.stop_name AS from_stop_name,
      ts.stop_name AS to_stop_name,
      count(*) AS observations,
      approx_percentile(s.speed_kmh, 0.5) AS median_speed_kmh,
      approx_percentile(s.travel_time_s, 0.9) AS p90_travel_time_s
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_fct_segment_speeds"].name} AS s
    JOIN ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_dim_routes"].name} AS r
      ON s.route_id = r.route_id
    JOIN ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_dim_stops"].name} AS fs
      ON s.from_stop_id = fs.stop_id
    JOIN ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_dim_stops"].name} AS ts
      ON s.to_stop_id = ts.stop_id
    WHERE s.segment_status = 'valid'
      AND s.speed_kmh IS NOT NULL
      AND s.service_date >= DATE '2026-11-25'
    GROUP BY s.route_id, r.mode, fs.stop_name, ts.stop_name
    HAVING count(*) >= 30
    ORDER BY median_speed_kmh ASC
    LIMIT 25;
  SQL

  depends_on = [aws_glue_catalog_table.marts]
}

resource "aws_athena_named_query" "mart_schedule_adherence_by_route" {
  name      = "mart_schedule_adherence_by_route"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      a.route_id,
      r.mode,
      count_if(a.adherence_status = 'valid') AS valid_rows,
      avg(CASE WHEN a.adherence_status = 'valid' THEN CASE WHEN a.is_on_time THEN 1.0 ELSE 0.0 END END) AS on_time_share,
      approx_percentile(CASE WHEN a.adherence_status = 'valid' THEN a.adherence_s END, 0.5) AS median_adherence_s,
      count_if(a.adherence_status = 'implausible_adherence') AS implausible_rows
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_fct_schedule_adherence"].name} AS a
    JOIN ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.marts["mart_dim_routes"].name} AS r
      ON a.route_id = r.route_id
    WHERE a.service_date >= DATE '2026-11-25'
    GROUP BY a.route_id, r.mode
    HAVING count_if(a.adherence_status = 'valid') >= 100
    ORDER BY on_time_share ASC
    LIMIT 25;
  SQL

  depends_on = [aws_glue_catalog_table.marts]
}
