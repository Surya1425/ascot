import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ascot_ingestion.audit import AuditLogger
from ascot_ingestion.config import SourceConfig
from ascot_ingestion.utils import get_logger


logger = get_logger("ascot.full_reload")


def parse_args():
    parser = argparse.ArgumentParser(
        description="ASCOT metadata-driven full reload"
    )

    parser.add_argument(
        "--control-table",
        required=True,
    )

    parser.add_argument(
        "--audit-table",
        required=True,
    )

    parser.add_argument(
        "--ingestion-id",
        required=True,
    )

    return parser.parse_args()


def get_config(
    spark: SparkSession,
    control_table: str,
    ingestion_id: str,
) -> SourceConfig:
    escaped_id = ingestion_id.replace("'", "''")

    query = f"""
        SELECT
            ingestion_id,
            source_name,
            source_path,
            file_format,
            target_catalog,
            target_schema,
            target_table,
            checkpoint_path,
            schema_location,
            load_type,
            active,
            delimiter,
            header,
            infer_column_types,
            schema_evolution_mode,
            rescued_data_column,
            max_bytes_per_trigger,
            path_glob_filter,
            use_managed_file_events
        FROM {control_table}
        WHERE ingestion_id = '{escaped_id}'
          AND active = true
    """

    rows = spark.sql(query).collect()

    if len(rows) != 1:
        raise ValueError(
            f"Expected exactly one active configuration for "
            f"{ingestion_id}; found {len(rows)}."
        )

    row = rows[0]

    config = SourceConfig(
        ingestion_id=row["ingestion_id"],
        source_name=row["source_name"],
        source_path=row["source_path"],
        file_format=row["file_format"],
        target_catalog=row["target_catalog"],
        target_schema=row["target_schema"],
        target_table=row["target_table"],
        checkpoint_path=row["checkpoint_path"],
        schema_location=row["schema_location"],
        load_type=row["load_type"],
        active=row["active"],
        delimiter=row["delimiter"] or ",",
        header=(
            row["header"]
            if row["header"] is not None
            else True
        ),
        infer_column_types=(
            row["infer_column_types"]
            if row["infer_column_types"] is not None
            else False
        ),
        schema_evolution_mode=(
            row["schema_evolution_mode"]
            or "addNewColumns"
        ),
        rescued_data_column=(
            row["rescued_data_column"]
            or "_rescued_data"
        ),
        max_bytes_per_trigger=(
            row["max_bytes_per_trigger"]
            or "5g"
        ),
        path_glob_filter=row["path_glob_filter"],
        use_managed_file_events=(
            row["use_managed_file_events"]
            if row["use_managed_file_events"] is not None
            else True
        ),
    )

    config.validate()

    return config


def create_batch_reader(
    spark: SparkSession,
    config: SourceConfig,
):
    reader = (
        spark.read
        .format("cloudFiles")
        .option("cloudFiles.format", config.file_format)
        .option(
            "cloudFiles.schemaLocation",
            config.schema_location,
        )
        .option(
            "cloudFiles.schemaEvolutionMode",
            config.schema_evolution_mode,
        )
        .option(
            "cloudFiles.rescuedDataColumn",
            config.rescued_data_column,
        )
        .option(
            "cloudFiles.inferColumnTypes",
            str(config.infer_column_types).lower(),
        )
    )

    if config.file_format.lower() == "csv":
        reader = (
            reader
            .option("header", str(config.header).lower())
            .option("sep", config.delimiter)
        )

    if config.path_glob_filter:
        reader = reader.option(
            "pathGlobFilter",
            config.path_glob_filter,
        )

    return reader.load(config.source_path)


def main():
    args = parse_args()

    spark = SparkSession.builder.getOrCreate()

    config = get_config(
        spark=spark,
        control_table=args.control_table,
        ingestion_id=args.ingestion_id,
    )

    audit = AuditLogger(
        spark=spark,
        audit_table=args.audit_table,
    )

    logger.warning(
        "FULL RELOAD STARTED: %s",
        config.ingestion_id,
    )

    audit.log_start(
        ingestion_id=config.ingestion_id,
        source_name=config.source_name,
        source_path=config.source_path,
        target_table=config.full_target_table,
    )

    try:
        df = create_batch_reader(
            spark=spark,
            config=config,
        )

        df = (
            df
            .withColumn(
                "_source_file",
                F.col("_metadata.file_path"),
            )
            .withColumn(
                "_source_file_name",
                F.col("_metadata.file_name"),
            )
            .withColumn(
                "_source_file_modification_time",
                F.col("_metadata.file_modification_time"),
            )
            .withColumn(
                "_ingestion_timestamp",
                F.current_timestamp(),
            )
        )

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(config.full_target_table)
        )

        audit.log_success(
            ingestion_id=config.ingestion_id,
            source_name=config.source_name,
            source_path=config.source_path,
            target_table=config.full_target_table,
        )

        logger.warning(
            "FULL RELOAD COMPLETED: %s",
            config.ingestion_id,
        )

    except Exception as exc:
        audit.log_failure(
            ingestion_id=config.ingestion_id,
            source_name=config.source_name,
            source_path=config.source_path,
            target_table=config.full_target_table,
            error_message=str(exc),
        )

        logger.exception(
            "FULL RELOAD FAILED: %s",
            config.ingestion_id,
        )

        raise


if __name__ == "__main__":
    main()
