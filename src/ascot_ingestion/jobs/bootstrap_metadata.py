import argparse

from pyspark.sql import SparkSession

from ascot_ingestion.utils import get_logger


logger = get_logger("ascot.bootstrap_metadata")


CONTROL_COLUMNS = """
    ingestion_id STRING,
    source_name STRING,
    source_path STRING,
    file_format STRING,
    target_catalog STRING,
    target_schema STRING,
    target_table STRING,
    checkpoint_path STRING,
    schema_location STRING,
    load_type STRING,
    active BOOLEAN,
    delimiter STRING,
    header BOOLEAN,
    infer_column_types BOOLEAN,
    schema_evolution_mode STRING,
    rescued_data_column STRING,
    max_bytes_per_trigger STRING,
    path_glob_filter STRING,
    use_managed_file_events BOOLEAN,
    created_timestamp TIMESTAMP,
    updated_timestamp TIMESTAMP
"""


AUDIT_COLUMNS = """
    ingestion_id STRING,
    source_name STRING,
    source_path STRING,
    target_table STRING,
    status STRING,
    message STRING,
    records_processed BIGINT,
    files_processed BIGINT,
    event_timestamp TIMESTAMP
"""


def parse_args():
    parser = argparse.ArgumentParser()

    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--control-table", required=True)
    parser.add_argument("--audit-table", required=True)
    parser.add_argument("--landing-root", required=True)
    parser.add_argument("--checkpoint-root", required=True)
    parser.add_argument("--schema-root", required=True)

    return parser.parse_args()


def main():
    args = parse_args()

    spark = SparkSession.builder.getOrCreate()

    logger.info(
        "Creating ASCOT metadata objects in %s.%s",
        args.catalog,
        args.schema,
    )

    spark.sql(
        f"CREATE SCHEMA IF NOT EXISTS "
        f"{args.catalog}.{args.schema}"
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {args.control_table}
        (
            {CONTROL_COLUMNS}
        )
        USING DELTA
        """
    )

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {args.audit_table}
        (
            {AUDIT_COLUMNS}
        )
        USING DELTA
        """
    )

    # Initial Motor configuration.
    # MERGE makes this operation idempotent, so the bootstrap
    # job can safely be executed again.
    motor_source_path = (
        args.landing_root.rstrip("/") + "/motor/"
    )

    motor_checkpoint_path = (
        args.checkpoint_root.rstrip("/") + "/motor/"
    )

    motor_schema_location = (
        args.schema_root.rstrip("/") + "/motor/"
    )

    spark.sql(
        f"""
        MERGE INTO {args.control_table} AS target
        USING (
            SELECT
                'MOTOR' AS ingestion_id,
                'motor' AS source_name,
                '{motor_source_path}' AS source_path,
                'csv' AS file_format,
                '{args.catalog}' AS target_catalog,
                '{args.schema}' AS target_schema,
                'bronze_raw_motor' AS target_table,
                '{motor_checkpoint_path}' AS checkpoint_path,
                '{motor_schema_location}' AS schema_location,
                'INCREMENTAL' AS load_type,
                true AS active,
                ',' AS delimiter,
                true AS header,
                false AS infer_column_types,
                'addNewColumns' AS schema_evolution_mode,
                '_rescued_data' AS rescued_data_column,
                '5g' AS max_bytes_per_trigger,
                '*.csv' AS path_glob_filter,
                true AS use_managed_file_events,
                current_timestamp() AS created_timestamp,
                current_timestamp() AS updated_timestamp
        ) AS source
        ON target.ingestion_id = source.ingestion_id

        WHEN MATCHED THEN UPDATE SET
            target.source_name = source.source_name,
            target.source_path = source.source_path,
            target.file_format = source.file_format,
            target.target_catalog = source.target_catalog,
            target.target_schema = source.target_schema,
            target.target_table = source.target_table,
            target.checkpoint_path = source.checkpoint_path,
            target.schema_location = source.schema_location,
            target.load_type = source.load_type,
            target.active = source.active,
            target.delimiter = source.delimiter,
            target.header = source.header,
            target.infer_column_types = source.infer_column_types,
            target.schema_evolution_mode = source.schema_evolution_mode,
            target.rescued_data_column = source.rescued_data_column,
            target.max_bytes_per_trigger = source.max_bytes_per_trigger,
            target.path_glob_filter = source.path_glob_filter,
            target.use_managed_file_events = source.use_managed_file_events,
            target.updated_timestamp = current_timestamp()

        WHEN NOT MATCHED THEN INSERT *
        """
    )

    logger.info("ASCOT metadata bootstrap completed successfully.")


if __name__ == "__main__":
    main()
