from ascot_ingestion.config import SourceConfig


def create_valid_config():
    return SourceConfig(
        ingestion_id="MOTOR",
        source_name="motor",
        source_path="/Volumes/edldev/landing/motor/",
        file_format="csv",
        target_catalog="edldev",
        target_schema="ascot_bronze_raw",
        target_table="bronze_raw_motor",
        checkpoint_path="/Volumes/edldev/checkpoints/motor/",
        schema_location="/Volumes/edldev/schema/motor/",
    )


def test_target_table():
    config = create_valid_config()

    assert (
        config.full_target_table
        == "edldev.ascot_bronze_raw.bronze_raw_motor"
    )


def test_valid_config():
    config = create_valid_config()
    config.validate()


def test_file_format():
    config = create_valid_config()

    assert config.file_format == "csv"


def test_managed_file_events():
    config = create_valid_config()

    assert config.use_managed_file_events is True
