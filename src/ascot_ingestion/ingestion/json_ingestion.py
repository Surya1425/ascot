from pyspark.sql import DataFrame, SparkSession

from ascot_ingestion.config import SourceConfig
from ascot_ingestion.ingestion.autoloader import (
    create_autoloader_stream,
)


def create_json_stream(
    spark: SparkSession,
    config: SourceConfig,
) -> DataFrame:
    if config.file_format.lower() != "json":
        raise ValueError(
            "create_json_stream requires JSON configuration"
        )

    return create_autoloader_stream(
        spark=spark,
        config=config,
    )
