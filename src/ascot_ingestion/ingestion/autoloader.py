from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ascot_ingestion.config import SourceConfig


def add_ingestion_metadata(df: DataFrame) -> DataFrame:
    return (
        df
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_file_name", F.col("_metadata.file_name"))
        .withColumn(
            "_source_file_modification_time",
            F.col("_metadata.file_modification_time"),
        )
        .withColumn("_ingestion_timestamp", F.current_timestamp())
    )


def create_autoloader_stream(
    spark: SparkSession,
    config: SourceConfig,
) -> DataFrame:
    config.validate()

    reader = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", config.file_format)
        .option(
            "cloudFiles.useManagedFileEvents",
            str(config.use_managed_file_events).lower(),
        )
        .option("cloudFiles.schemaLocation", config.schema_location)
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
        .option(
            "cloudFiles.maxBytesPerTrigger",
            config.max_bytes_per_trigger,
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

    df = reader.load(config.source_path)

    return add_ingestion_metadata(df)
