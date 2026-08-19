from typing import List

from pyspark.sql import DataFrame


def validate_required_columns(
    df: DataFrame,
    required_columns: List[str],
) -> None:
    actual_columns = {
        column.lower()
        for column in df.columns
    }

    missing_columns = [
        column
        for column in required_columns
        if column.lower() not in actual_columns
    ]

    if missing_columns:
        raise ValueError(
            "Missing required columns: "
            + ", ".join(missing_columns)
        )


def validate_no_duplicate_columns(
    df: DataFrame,
) -> None:
    columns = [
        column.lower()
        for column in df.columns
    ]

    duplicates = {
        column
        for column in columns
        if columns.count(column) > 1
    }

    if duplicates:
        raise ValueError(
            "Duplicate columns found: "
            + ", ".join(sorted(duplicates))
        )
