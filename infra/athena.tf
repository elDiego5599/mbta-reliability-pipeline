resource "aws_glue_catalog_database" "mbta_reliability" {
  name        = replace(var.project_name, "-", "_")
  description = "MBTA GTFS-RT silver Parquet tables for serverless Athena queries."
}

resource "aws_athena_workgroup" "mbta_reliability" {
  name          = var.project_name
  state         = "ENABLED"
  force_destroy = false

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    requester_pays_enabled             = false
    bytes_scanned_cutoff_per_query     = 104857600

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location       = "s3://${aws_s3_bucket.data_lake.id}/athena-results/"
      expected_bucket_owner = var.aws_account_id

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

locals {
  silver_tables = {
    silver_vehicle_positions = {
      feed_dir = "VehiclePositions"
      columns = [
        { name = "header_ts", type = "bigint" },
        { name = "entity_id", type = "string" },
        { name = "is_deleted", type = "boolean" },
        { name = "trip__trip_id", type = "string" },
        { name = "trip__route_id", type = "string" },
        { name = "trip__direction_id", type = "int" },
        { name = "trip__start_time", type = "string" },
        { name = "trip__start_date", type = "string" },
        { name = "trip__schedule_relationship", type = "string" },
        { name = "trip__modified_trip", type = "struct<modifications_id:string,affected_trip_id:string,start_time:string,start_date:string>" },
        { name = "vehicle__id", type = "string" },
        { name = "vehicle__label", type = "string" },
        { name = "vehicle__license_plate", type = "string" },
        { name = "vehicle__wheelchair_accessible", type = "string" },
        { name = "position__latitude", type = "float" },
        { name = "position__longitude", type = "float" },
        { name = "position__bearing", type = "float" },
        { name = "position__odometer", type = "double" },
        { name = "position__speed", type = "float" },
        { name = "current_stop_sequence", type = "int" },
        { name = "stop_id", type = "string" },
        { name = "current_status", type = "string" },
        { name = "timestamp", type = "bigint" },
        { name = "congestion_level", type = "string" },
        { name = "occupancy_status", type = "string" },
        { name = "occupancy_percentage", type = "int" },
        { name = "multi_carriage_details", type = "array<struct<id:string,label:string,occupancy_status:string,occupancy_percentage:int,carriage_sequence:int>>" },
      ]
    }
    silver_alerts = {
      feed_dir = "Alerts"
      columns = [
        { name = "header_ts", type = "bigint" },
        { name = "entity_id", type = "string" },
        { name = "is_deleted", type = "boolean" },
        { name = "active_period", type = "array<struct<start:bigint,end:bigint>>" },
        { name = "communication_period", type = "array<struct<start:bigint,end:bigint>>" },
        { name = "impact_period", type = "array<struct<start:bigint,end:bigint>>" },
        { name = "informed_entity", type = "array<struct<agency_id:string,route_id:string,route_type:int,trip:struct<trip_id:string,route_id:string,direction_id:int,start_time:string,start_date:string,schedule_relationship:string,modified_trip:struct<modifications_id:string,affected_trip_id:string,start_time:string,start_date:string>>,stop_id:string,direction_id:int>>" },
        { name = "cause", type = "string" },
        { name = "effect", type = "string" },
        { name = "url__translation", type = "array<struct<text:string,language:string>>" },
        { name = "header_text__translation", type = "array<struct<text:string,language:string>>" },
        { name = "description_text__translation", type = "array<struct<text:string,language:string>>" },
        { name = "tts_header_text__translation", type = "array<struct<text:string,language:string>>" },
        { name = "tts_description_text__translation", type = "array<struct<text:string,language:string>>" },
        { name = "severity_level", type = "string" },
        { name = "image__localized_image", type = "array<struct<url:string,media_type:string,language:string>>" },
        { name = "image_alternative_text__translation", type = "array<struct<text:string,language:string>>" },
        { name = "cause_detail__translation", type = "array<struct<text:string,language:string>>" },
        { name = "effect_detail__translation", type = "array<struct<text:string,language:string>>" },
      ]
    }
    silver_trip_updates = {
      feed_dir = "TripUpdates"
      columns = [
        { name = "header_ts", type = "bigint" },
        { name = "entity_id", type = "string" },
        { name = "is_deleted", type = "boolean" },
        { name = "trip__trip_id", type = "string" },
        { name = "trip__route_id", type = "string" },
        { name = "trip__direction_id", type = "int" },
        { name = "trip__start_time", type = "string" },
        { name = "trip__start_date", type = "string" },
        { name = "trip__schedule_relationship", type = "string" },
        { name = "trip__modified_trip", type = "struct<modifications_id:string,affected_trip_id:string,start_time:string,start_date:string>" },
        { name = "vehicle__id", type = "string" },
        { name = "vehicle__label", type = "string" },
        { name = "vehicle__license_plate", type = "string" },
        { name = "vehicle__wheelchair_accessible", type = "string" },
        { name = "stop_time_update__stop_sequence", type = "int" },
        { name = "stop_time_update__stop_id", type = "string" },
        { name = "stop_time_update__arrival", type = "struct<delay:int,time:bigint,uncertainty:int,scheduled_time:bigint>" },
        { name = "stop_time_update__departure", type = "struct<delay:int,time:bigint,uncertainty:int,scheduled_time:bigint>" },
        { name = "stop_time_update__departure_occupancy_status", type = "string" },
        { name = "stop_time_update__schedule_relationship", type = "string" },
        { name = "stop_time_update__stop_time_properties", type = "struct<assigned_stop_id:string,stop_headsign:string,pickup_type:string,drop_off_type:string>" },
        { name = "timestamp", type = "bigint" },
        { name = "delay", type = "int" },
        { name = "trip_properties__trip_id", type = "string" },
        { name = "trip_properties__start_date", type = "string" },
        { name = "trip_properties__start_time", type = "string" },
        { name = "trip_properties__shape_id", type = "string" },
        { name = "trip_properties__trip_headsign", type = "string" },
        { name = "trip_properties__trip_short_name", type = "string" },
      ]
    }
  }
}

resource "aws_glue_catalog_table" "silver" {
  for_each = local.silver_tables

  name          = each.key
  database_name = aws_glue_catalog_database.mbta_reliability.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    "EXTERNAL"                               = "TRUE"
    "classification"                         = "parquet"
    "parquet.compression"                    = "ZSTD"
    "projection.enabled"                     = "true"
    "projection.snapshot_date.type"          = "date"
    "projection.snapshot_date.format"        = "yyyy-MM-dd"
    "projection.snapshot_date.range"         = "2026-11-25,NOW"
    "projection.snapshot_date.interval"      = "1"
    "projection.snapshot_date.interval.unit" = "DAYS"
    "storage.location.template"              = "s3://${aws_s3_bucket.data_lake.id}/silver/${each.value.feed_dir}/date=$${snapshot_date}/"
  }

  partition_keys {
    name = "snapshot_date"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data_lake.id}/silver/${each.value.feed_dir}/"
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

resource "aws_athena_named_query" "smoke_silver_vehicle_positions" {
  name      = "smoke_silver_vehicle_positions"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      header_ts,
      vehicle__id,
      trip__route_id,
      trip__direction_id,
      current_stop_sequence,
      position__latitude,
      "timestamp",
      occupancy_percentage,
      element_at(multi_carriage_details, 1).carriage_sequence AS first_carriage_sequence,
      "$path" AS source_file
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.silver["silver_vehicle_positions"].name}
    WHERE snapshot_date = '2026-12-14'
    LIMIT 10;
  SQL

  depends_on = [aws_glue_catalog_table.silver]
}

resource "aws_athena_named_query" "smoke_silver_alerts" {
  name      = "smoke_silver_alerts"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      header_ts,
      entity_id,
      cause,
      effect,
      element_at(active_period, 1).start AS active_start,
      element_at(active_period, 1)."end" AS active_end,
      element_at(informed_entity, 1).route_id AS first_route_id,
      element_at(informed_entity, 1).direction_id AS first_direction_id,
      element_at(informed_entity, 1).trip.direction_id AS first_trip_direction_id,
      "$path" AS source_file
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.silver["silver_alerts"].name}
    WHERE snapshot_date = '2026-12-14'
    LIMIT 10;
  SQL

  depends_on = [aws_glue_catalog_table.silver]
}

resource "aws_athena_named_query" "smoke_silver_trip_updates" {
  name      = "smoke_silver_trip_updates"
  workgroup = aws_athena_workgroup.mbta_reliability.name
  database  = aws_glue_catalog_database.mbta_reliability.name
  query     = <<-SQL
    SELECT
      header_ts,
      entity_id,
      trip__route_id,
      trip__direction_id,
      stop_time_update__stop_sequence,
      "timestamp",
      stop_time_update__arrival.delay AS arrival_delay,
      stop_time_update__arrival.time AS arrival_time,
      "$path" AS source_file
    FROM ${aws_glue_catalog_database.mbta_reliability.name}.${aws_glue_catalog_table.silver["silver_trip_updates"].name}
    WHERE snapshot_date = '2026-12-14'
    LIMIT 10;
  SQL

  depends_on = [aws_glue_catalog_table.silver]
}
