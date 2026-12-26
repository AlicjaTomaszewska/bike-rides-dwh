-- Tables owned by the orchestration layer (not by Dataform). Safe to re-run.

-- Landing zone exposed to BigQuery: one Parquet file per month, hive-partitioned paths.
CREATE EXTERNAL TABLE IF NOT EXISTS `bikerides-518917.bronze.ext_divvy_trips`
WITH PARTITION COLUMNS (year INT64, month INT64)
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://bikerides-518917-landing/raw/divvy_trips/year=*'],
  hive_partition_uri_prefix = 'gs://bikerides-518917-landing/raw/divvy_trips'
);

-- Bronze: source columns 1:1 as strings + load metadata.
CREATE TABLE IF NOT EXISTS `bikerides-518917.bronze.divvy_trips_raw` (
  trip_id STRING,
  start_time STRING,
  stop_time STRING,
  bike_id STRING,
  trip_duration STRING,
  from_station_id STRING,
  from_station_name STRING,
  to_station_id STRING,
  to_station_name STRING,
  user_type STRING,
  gender STRING,
  birth_year STRING,
  from_latitude STRING,
  from_longitude STRING,
  to_latitude STRING,
  to_longitude STRING,
  _source_month DATE OPTIONS (description = 'Miesiąc źródłowy (pierwszy dzień miesiąca)'),
  _batch_id STRING OPTIONS (description = 'Identyfikator procesu ładowania'),
  _extracted_at TIMESTAMP OPTIONS (description = 'Czas pobrania z API'),
  _source_file STRING OPTIONS (description = 'Plik w GCS, z którego załadowano rekord'),
  _loaded_at TIMESTAMP OPTIONS (description = 'Czas załadowania do bronze')
)
PARTITION BY DATE_TRUNC(_source_month, MONTH)
OPTIONS (description = 'Divvy Trips - surowe dane z API Socrata (bronze)');

CREATE TABLE IF NOT EXISTS `bikerides-518917.meta.load_watermark` (
  source_name STRING NOT NULL,
  last_loaded_month DATE,
  etl_batch_id STRING,
  updated_at TIMESTAMP
)
OPTIONS (description = 'Ostatni załadowany miesiąc - punkt startowy ładowania przyrostowego');

CREATE TABLE IF NOT EXISTS `bikerides-518917.meta.etl_load_audit` (
  etl_batch_id STRING NOT NULL,
  dag_id STRING,
  load_mode STRING OPTIONS (description = 'initial | incremental | full_refresh'),
  month_from DATE,
  month_to DATE,
  load_started_at TIMESTAMP,
  load_finished_at TIMESTAMP,
  source_record_count INT64,
  bronze_record_count INT64,
  inserted_record_count INT64,
  updated_record_count INT64,
  rejected_record_count INT64,
  duplicate_record_count INT64,
  load_status STRING OPTIONS (description = 'RUNNING | SUCCESS | FAILED'),
  error_message STRING
)
OPTIONS (description = 'Audyt procesów ETL');
