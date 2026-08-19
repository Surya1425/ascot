# ASCOT Data Platform

Metadata-driven Databricks Bronze ingestion framework using:

- Databricks Declarative Automation Bundles
- Auto Loader
- Databricks-managed file events
- Unity Catalog
- Delta Lake
- Azure DevOps CI/CD
- DEV / UAT / PROD targets

## Architecture

```text
Azure DevOps
     |
     v
Git Repository
     |
     v
Databricks Bundle
     |
     +--> DEV
     +--> UAT
     +--> PROD
     |
     v
Databricks Job
     |
     v
Python ingestion framework
     |
     v
ingestion_control
     |
     v
Auto Loader
     |
     v
S3 / Unity Catalog Volume
     |
     v
Bronze Delta table
     |
     v
ingestion_audit
```

## Before deployment

Update the placeholders in `databricks.yml`:

- DEV/UAT/PROD workspace URLs
- service principal application IDs
- approved runtime
- approved worker node types
- approved driver node types

Do not commit client secrets to Git.

## Initial deployment sequence

From the repository root:

```bash
databricks bundle validate -t dev
```

Then:

```bash
databricks bundle deploy -t dev
```

Run the one-time bootstrap job:

```bash
databricks bundle run ascot_metadata_bootstrap -t dev
```

Then run incremental ingestion manually for the first test:

```bash
databricks bundle run ascot_bronze_incremental -t dev
```

The incremental job is scheduled hourly after deployment.

## Initial Motor configuration

The bootstrap job creates:

```text
edldev.ascot_bronze_raw.ingestion_control
edldev.ascot_bronze_raw.ingestion_audit
```

and inserts the initial `MOTOR` configuration.

The expected landing folder is:

```text
/Volumes/edldev/ascot_bronze_raw/landing/raw/motor/
```

The checkpoint is:

```text
/Volumes/edldev/ascot_bronze_raw/landing/checkpoints/motor/
```

The Auto Loader schema location is:

```text
/Volumes/edldev/ascot_bronze_raw/landing/schema/motor/
```

The target table is:

```text
edldev.ascot_bronze_raw.bronze_raw_motor
```

## Adding another source

Add a row to:

```text
ingestion_control
```

rather than creating another ingestion implementation.

The framework supports:

```text
csv
parquet
json
```

## Full reload

Use:

```text
ascot_bronze_full_reload
```

and provide:

```text
ingestion_id = MOTOR
```

Do not run a full reload concurrently with the incremental ingestion for the same source.

## Important Auto Loader requirement

The Unity Catalog external location backing the Volume must be configured correctly for Databricks-managed file events before:

```text
cloudFiles.useManagedFileEvents = true
```

can be used successfully.

## Production flow

```text
Pull Request
     |
     v
CI
     |
     +--> pytest
     +--> ruff
     +--> bundle validate
     |
     v
DEV
     |
     v
UAT approval
     |
     v
UAT
     |
     v
PROD approval
     |
     v
PROD
```
