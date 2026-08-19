from pyspark.sql import DataFrame, SparkSession

from ascot_ingestion.config import SourceConfig
from ascot_ingestion.ingestion.autoloader import (
    create_autoloader_stream,
)


def create_csv_stream(
    spark: SparkSession,
    config: SourceConfig,
) -> DataFrame:
    if config.file_format.lower() != "csv":
        raise ValueError(
            "create_csv_stream requires CSV configuration"
        )

    return create_autoloader_stream(
        spark=spark,
        config=config,
    )
