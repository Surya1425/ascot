from pyspark.sql import DataFrame, SparkSession

from ascot_ingestion.config import SourceConfig
from ascot_ingestion.ingestion.autoloader import (
    create_autoloader_stream,
)


def create_parquet_stream(
    spark: SparkSession,
    config: SourceConfig,
) -> DataFrame:
    if config.file_format.lower() != "parquet":
        raise ValueError(
            "create_parquet_stream requires Parquet configuration"
        )

    return create_autoloader_stream(
        spark=spark,
        config=config,
    )
