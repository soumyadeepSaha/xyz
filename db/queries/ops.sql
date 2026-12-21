-- name: InsertMetricPoints :copyfrom
INSERT INTO ops.metric_points (ts, service, metric, labels, value) VALUES (@ts, @service, @metric, @labels, @value);

-- name: MetricSeries :many
SELECT to_timestamp(floor(extract(epoch FROM ts) / @bucket_sec::int) * @bucket_sec::int)::timestamptz AS t,
       service, labels, avg(value)::float8 AS v
  FROM ops.metric_points
 WHERE metric = @metric AND ts >= @from_ts::timestamptz AND ts < @to_ts::timestamptz
   AND (sqlc.narg(service)::text IS NULL OR service = sqlc.narg(service)::text)
 GROUP BY 1, 2, 3
 ORDER BY 1;

-- name: CompareWindows :many
WITH win AS (
  SELECT service, metric, labels, avg(value) AS avg_v, max(value) AS max_v
    FROM ops.metric_points WHERE ts >= @win_from::timestamptz AND ts < @win_to::timestamptz GROUP BY 1, 2, 3
), base AS (
  SELECT service, metric, labels, avg(value) AS avg_v
    FROM ops.metric_points WHERE ts >= @base_from::timestamptz AND ts < @base_to::timestamptz GROUP BY 1, 2, 3
)
SELECT win.service, win.metric, win.labels, win.avg_v::float8 AS avg_v, win.max_v::float8 AS max_v, COALESCE(base.avg_v, 0)::float8 AS base_v
  FROM win LEFT JOIN base USING (service, metric, labels);

-- name: PruneMetrics :exec
DELETE FROM ops.metric_points WHERE ts < now() - interval '24 hours';
