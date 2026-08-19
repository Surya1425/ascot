import pytest

from ascot_ingestion.config import SourceConfig


def test_invalid_format():
    config = SourceConfig(
        ingestion_id="TEST",
        source_name="test",
        source_path="/Volumes/test/source/",
        file_format="xml",
        target_catalog="edldev",
        target_schema="bronze",
        target_table="test",
        checkpoint_path="/Volumes/test/checkpoint/",
        schema_location="/Volumes/test/schema/",
    )

    with pytest.raises(ValueError):
        config.validate()


def test_invalid_source_path():
    config = SourceConfig(
        ingestion_id="TEST",
        source_name="test",
        source_path="s3://bucket/source/",
        file_format="csv",
        target_catalog="edldev",
        target_schema="bronze",
        target_table="test",
        checkpoint_path="/Volumes/test/checkpoint/",
        schema_location="/Volumes/test/schema/",
    )

    with pytest.raises(ValueError):
        config.validate()


def test_invalid_load_type():
    config = SourceConfig(
        ingestion_id="TEST",
        source_name="test",
        source_path="/Volumes/test/source/",
        file_format="csv",
        target_catalog="edldev",
        target_schema="bronze",
        target_table="test",
        checkpoint_path="/Volumes/test/checkpoint/",
        schema_location="/Volumes/test/schema/",
        load_type="UNKNOWN",
    )

    with pytest.raises(ValueError):
        config.validate()
