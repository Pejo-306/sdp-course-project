# Spark Declarative Pipelines - Recreated Course Project

Recreated course project from Databricks Academy's [Build Data Pipelines with Apache Spark Declarative Pipelines](https://partner-academy.databricks.com/learn/courses/2971/build-data-pipelines-with-apache-spark-declarative-pipelines) course.

Recreated with the help of Claude Opus 5.5 from screenshots.

## Getting started

1. Authenticate to your Databricks workspace, if you have not done so already:

```bash
databricks configure
```

2. Edit [databricks.yml](databricks.yml) and set `targets.dev.workspace.host` to your workspace URL, `targets.dev.workspace.profile` to your CLI profile name.

3. Create catalog `sdp_course_project` via the Databricks UI.

4. Deploy databricks bundle:

```bash
databricks bundle deploy -t dev
```

5. Upload synthetic data:

```bash
CATALOG=sdp_course_project

# Create per-entity directories
databricks fs mkdir dbfs:/Volumes/$CATALOG/bronze/source/orders
databricks fs mkdir dbfs:/Volumes/$CATALOG/bronze/source/status
databricks fs mkdir dbfs:/Volumes/$CATALOG/bronze/source/customers

# Upload all synthetic data files
databricks fs cp -r data/orders/ dbfs:/Volumes/$CATALOG/bronze/source/orders
databricks fs cp -r data/status/ dbfs:/Volumes/$CATALOG/bronze/source/status
databricks fs cp -r data/customers/ dbfs:/Volumes/$CATALOG/bronze/source/customers
```

## Run ETL pipelines

1. To run `orders` ETL pipeline:

```bash
databricks bundle run orders_pipeline -t dev
```

2. To run `status` ETL pipeline:

```bash
databricks bundle run status_pipeline -t dev
```

3. To run `customers` ETL pipeline:

```bash
databricks bundle run customers_pipeline -t dev
```

4. To run a full load (all pipelines):

```bash
databricks bundle run full_load_job -t dev
```

## Test incremental load

1. Delete synthetic data from volumes:

```bash
CATALOG=sdp_course_project
VOLUME=dbfs:/Volumes/$CATALOG/bronze/source
FOLDERS=(orders status customers)

for folder in "${FOLDERS[@]}"; do
  D="$VOLUME/$folder"
  echo "Clearing $D"
  databricks fs ls "$D" | while read -r name; do
    databricks fs rm -r "$D/$name"
  done
done
```

2. Edit [status_pipeline.sql:8](src/status_pipeline/status_pipeline.sql) and set `pipelines.reset.allowed` to `true`:

```sql
CREATE OR REFRESH STREAMING TABLE bronze.status
    COMMENT "Raw orders JSON ingested incrementally"
    TBLPROPERTIES (
        "quality" = "bronze",
        "pipelines.reset.allowed" = true -- <- change this from `false` to `true`
    )
```

3. Refresh and empty all tables:

```bash
databricks bundle run orders_pipeline --full-refresh-all -t dev
databricks bundle run status_pipeline --full-refresh-all -t dev
databricks bundle run customers_pipeline --full-refresh-all -t dev
```

4. Upload first batch of synthetic data:

```bash
CATALOG=sdp_course_project
databricks fs cp data/orders/00.json dbfs:/Volumes/$CATALOG/bronze/source/orders
databricks fs cp data/status/00.json dbfs:/Volumes/$CATALOG/bronze/source/status
databricks fs cp data/customers/00.json dbfs:/Volumes/$CATALOG/bronze/source/customers
```

5. Initial load:

```bash
databricks bundle run full_load_job -t dev
```

6. Upload rest of synthetic data:

```bash
CATALOG=sdp_course_project
databricks fs cp -r data/orders/ dbfs:/Volumes/$CATALOG/bronze/source/orders
databricks fs cp -r data/status/ dbfs:/Volumes/$CATALOG/bronze/source/status
databricks fs cp -r data/customers/ dbfs:/Volumes/$CATALOG/bronze/source/customers
```

7. Incremental update:

```bash
databricks bundle run full_load_job -t dev
```

## Generate synthetic data

```bash
uv run python src/generate_data.py --batches 5 --orders 10000
```

Check [generate_data.py](src/generate_data.py) for more details.

## Credits

- [Build Data Pipelines with Apache Spark Declarative Pipelines](https://partner-academy.databricks.com/learn/courses/2971/build-data-pipelines-with-apache-spark-declarative-pipelines)

## License

- This project is distributed under the [MIT license](LICENSE).
