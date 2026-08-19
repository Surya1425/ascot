from datetime import datetime
from typing import Optional

from pyspark.sql import Row, SparkSession


class AuditLogger:
    def __init__(
        self,
        spark: SparkSession,
        audit_table: str,
    ):
        self.spark = spark
        self.audit_table = audit_table

    def log_start(
        self,
        ingestion_id: str,
        source_name: str,
        source_path: str,
        target_table: str,
    ) -> None:
        self._write_event(
            ingestion_id=ingestion_id,
            source_name=source_name,
            source_path=source_path,
            target_table=target_table,
            status="STARTED",
            message="Ingestion started",
        )

    def log_success(
        self,
        ingestion_id: str,
        source_name: str,
        source_path: str,
        target_table: str,
        records_processed: Optional[int] = None,
        files_processed: Optional[int] = None,
    ) -> None:
        self._write_event(
            ingestion_id=ingestion_id,
            source_name=source_name,
            source_path=source_path,
            target_table=target_table,
            status="SUCCESS",
            message="Ingestion completed successfully",
            records_processed=records_processed,
            files_processed=files_processed,
        )

    def log_failure(
        self,
        ingestion_id: str,
        source_name: str,
        source_path: str,
        target_table: str,
        error_message: str,
    ) -> None:
        self._write_event(
            ingestion_id=ingestion_id,
            source_name=source_name,
            source_path=source_path,
            target_table=target_table,
            status="FAILED",
            message=error_message,
        )

    def _write_event(
        self,
        ingestion_id: str,
        source_name: str,
        source_path: str,
        target_table: str,
        status: str,
        message: str,
        records_processed: Optional[int] = None,
        files_processed: Optional[int] = None,
    ) -> None:
        row = Row(
            ingestion_id=ingestion_id,
            source_name=source_name,
            source_path=source_path,
            target_table=target_table,
            status=status,
            message=message,
            records_processed=records_processed,
            files_processed=files_processed,
            event_timestamp=datetime.utcnow(),
        )

        (
            self.spark.createDataFrame([row])
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(self.audit_table)
        )
