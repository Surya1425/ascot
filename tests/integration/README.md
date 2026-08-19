# Integration tests

Integration tests should be executed in a Databricks test workspace because
they require Spark, Unity Catalog, Volumes, Auto Loader, and actual storage.

The initial implementation keeps local CI focused on unit/configuration tests.
