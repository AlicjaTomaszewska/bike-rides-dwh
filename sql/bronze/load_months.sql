-- Loads months [@month_from, @month_to] from the landing zone into bronze.
-- Re-loading a month replaces it, so the step is idempotent.
BEGIN TRANSACTION;

DELETE FROM `bikerides-518917.bronze.divvy_trips_raw`
WHERE _source_month BETWEEN @month_from AND @month_to;

INSERT INTO `bikerides-518917.bronze.divvy_trips_raw` (
  trip_id, start_time, stop_time, bike_id, trip_duration,
  from_station_id, from_station_name, to_station_id, to_station_name,
  user_type, gender, birth_year,
  from_latitude, from_longitude, to_latitude, to_longitude,
  _source_month, _batch_id, _extracted_at, _source_file, _loaded_at
)
SELECT
  trip_id, start_time, stop_time, bike_id, trip_duration,
  from_station_id, from_station_name, to_station_id, to_station_name,
  user_type, gender, birth_year,
  from_latitude, from_longitude, to_latitude, to_longitude,
  PARSE_DATE('%Y-%m', _source_month),
  _batch_id,
  _extracted_at,
  _FILE_NAME,
  CURRENT_TIMESTAMP()
FROM `bikerides-518917.bronze.ext_divvy_trips`
WHERE DATE(year, month, 1) BETWEEN @month_from AND @month_to;

COMMIT TRANSACTION;
