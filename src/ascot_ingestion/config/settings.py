from dataclasses import dataclass
from typing import Optional


@dataclass(frozen=True)
class SourceConfig:
    ingestion_id: str
    source_name: str
    source_path: str
    file_format: str

    target_catalog: str
    target_schema: str
    target_table: str

    checkpoint_path: str
    schema_location: str

    load_type: str = "INCREMENTAL"
    active: bool = True

    delimiter: str = ","
    header: bool = True
    infer_column_types: bool = False

    schema_evolution_mode: str = "addNewColumns"
    rescued_data_column: str = "_rescued_data"

    max_bytes_per_trigger: str = "5g"

    path_glob_filter: Optional[str] = None

    use_managed_file_events: bool = True

    @property
    def full_target_table(self) -> str:
        return (
            f"{self.target_catalog}."
            f"{self.target_schema}."
            f"{self.target_table}"
        )

    def validate(self) -> None:
        if not self.ingestion_id:
            raise ValueError("ingestion_id cannot be empty")

        if not self.source_name:
            raise ValueError(
                f"{self.ingestion_id}: source_name cannot be empty"
            )

        if not self.source_path:
            raise ValueError(
                f"{self.ingestion_id}: source_path cannot be empty"
            )

        if not self.source_path.startswith("/Volumes/"):
            raise ValueError(
                f"{self.ingestion_id}: source_path must use "
                "a Unity Catalog Volume path"
            )

        if not self.checkpoint_path.startswith("/Volumes/"):
            raise ValueError(
                f"{self.ingestion_id}: checkpoint_path must use "
                "a Unity Catalog Volume path"
            )

        if not self.schema_location.startswith("/Volumes/"):
            raise ValueError(
                f"{self.ingestion_id}: schema_location must use "
                "a Unity Catalog Volume path"
            )

        if self.file_format.lower() not in {"csv", "parquet", "json"}:
            raise ValueError(
                f"{self.ingestion_id}: unsupported file format "
                f"{self.file_format}"
            )

        if self.load_type.upper() not in {
            "INCREMENTAL",
            "FULL_RELOAD",
        }:
            raise ValueError(
                f"{self.ingestion_id}: unsupported load type "
                f"{self.load_type}"
            )

        if not self.target_catalog:
            raise ValueError(
                f"{self.ingestion_id}: target_catalog cannot be empty"
            )

        if not self.target_schema:
            raise ValueError(
                f"{self.ingestion_id}: target_schema cannot be empty"
            )

        if not self.target_table:
            raise ValueError(
                f"{self.ingestion_id}: target_table cannot be empty"
            )
