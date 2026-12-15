WITH headway_counts AS (
    SELECT
        'headways' AS metric_group,
        headway_status AS status,
        COUNT(*) AS row_count
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet')
    GROUP BY headway_status
),
segment_counts AS (
    SELECT
        'segment_speeds' AS metric_group,
        segment_status AS status,
        COUNT(*) AS row_count
    FROM read_parquet('.marts/fct_segment_speeds/fct_segment_speeds.parquet')
    GROUP BY segment_status
),
adherence_counts AS (
    SELECT
        'schedule_adherence' AS metric_group,
        adherence_status AS status,
        COUNT(*) AS row_count
    FROM read_parquet('.marts/fct_schedule_adherence/fct_schedule_adherence.parquet')
    GROUP BY adherence_status
),
combined AS (
    SELECT * FROM headway_counts
    UNION ALL
    SELECT * FROM segment_counts
    UNION ALL
    SELECT * FROM adherence_counts
)
SELECT
    metric_group,
    status,
    row_count,
    CAST(row_count AS DOUBLE) / SUM(row_count) OVER (PARTITION BY metric_group) AS share
FROM combined
ORDER BY
    metric_group ASC,
    row_count DESC,
    status ASC
