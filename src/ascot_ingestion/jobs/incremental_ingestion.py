import argparse
from typing import List, Optional

from pyspark.sql import SparkSession

from ascot_ingestion.audit import AuditLogger
from ascot_ingestion.config import SourceConfig
from ascot_ingestion.ingestion import create_autoloader_stream
from ascot_ingestion.utils import get_logger


logger = get_logger("ascot.incremental_ingestion")


def parse_args():
    parser = argparse.ArgumentParser(
        description="ASCOT metadata-driven incremental ingestion"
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
        required=False,
        default="",
    )

    return parser.parse_args()


def row_to_config(row) -> SourceConfig:
    return SourceConfig(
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


def get_source_configs(
    spark: SparkSession,
    control_table: str,
    ingestion_id: Optional[str],
) -> List[SourceConfig]:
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
        WHERE active = true
          AND upper(load_type) = 'INCREMENTAL'
    """

    if ingestion_id:
        escaped_id = ingestion_id.replace("'", "''")
        query += (
            f"\nAND ingestion_id = '{escaped_id}'"
        )

    rows = spark.sql(query).collect()

    configs = []

    for row in rows:
        config = row_to_config(row)
        config.validate()
        configs.append(config)

    return configs


def run_ingestion(
    spark: SparkSession,
    config: SourceConfig,
    audit: AuditLogger,
) -> None:
    logger.info(
        "Starting ingestion: %s -> %s",
        config.ingestion_id,
        config.full_target_table,
    )

    audit.log_start(
        ingestion_id=config.ingestion_id,
        source_name=config.source_name,
        source_path=config.source_path,
        target_table=config.full_target_table,
    )

    try:
        df = create_autoloader_stream(
            spark=spark,
            config=config,
        )

        query = (
            df.writeStream
            .format("delta")
            .outputMode("append")
            .option(
                "checkpointLocation",
                config.checkpoint_path,
            )
            .option(
                "mergeSchema",
                "true",
            )
            .trigger(availableNow=True)
            .toTable(config.full_target_table)
        )

        query.awaitTermination()

        audit.log_success(
            ingestion_id=config.ingestion_id,
            source_name=config.source_name,
            source_path=config.source_path,
            target_table=config.full_target_table,
        )

        logger.info(
            "Completed ingestion: %s",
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
            "Ingestion failed: %s",
            config.ingestion_id,
        )

        raise


def main():
    args = parse_args()

    spark = SparkSession.builder.getOrCreate()

    configs = get_source_configs(
        spark=spark,
        control_table=args.control_table,
        ingestion_id=args.ingestion_id or None,
    )

    if not configs:
        logger.warning(
            "No active incremental ingestion configuration found."
        )
        return

    audit = AuditLogger(
        spark=spark,
        audit_table=args.audit_table,
    )

    for config in configs:
        run_ingestion(
            spark=spark,
            config=config,
            audit=audit,
        )


if __name__ == "__main__":
    main()
