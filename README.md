# AWS Serverless ETL Pipeline

A portfolio-ready serverless pipeline that ingests messy e-commerce order files, validates and quarantines bad records, writes partitioned Parquet, and registers partitions in AWS Glue for Athena queries.

## Architecture

```mermaid
flowchart LR
    CSV[CSV or JSON upload] -->|ObjectCreated raw/| L[Python Lambda]
    L -->|Rejected rows| Q[(S3 quarantine)]
    L -->|Snappy Parquet| P[(S3 processed)]
    L -->|Create/Update partition| G[(AWS Glue Data Catalog)]
    G --> A[Amazon Athena]
    P --> A
```

## Repository layout

- `template.yaml` — SAM infrastructure
- `src/handler.py` — S3 event, validation, transformation, and catalog updates
- `src/schema.py` — shared validation contract
- `scripts/generate_dirty_data.py` — realistic test-data generator
- `sql/benchmark_queries.sql` — CSV versus Parquet Athena checks

## Generate test data

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
python scripts/generate_dirty_data.py --rows 1000000
```

The script writes `raw/year=2026/month=11/orders.csv` and a baseline copy under `raw_benchmark/year=2026/month=11/orders.csv`.

## Deploy

1. Find the current `AWSSDKPandas-Python312` layer ARN for your AWS region: https://aws-sdk-pandas.readthedocs.io/en/stable/layers.html
2. Build and deploy:

```bash
sam build
sam deploy --guided \
  --parameter-overrides AwsSdkPandasLayerArn=ARN_OF_AWS_SDK_PANDAS_LAYER
```

3. Upload raw data:

```bash
aws s3 cp raw/ s3://YOUR-DATA-BUCKET/raw/ --recursive
aws s3 cp raw_benchmark/ s3://YOUR-DATA-BUCKET/raw_benchmark/ --recursive
```

4. Use Athena with database `etl_portfolio_db` and run `sql/benchmark_queries.sql`. Set Athena's result location to `s3://YOUR-DATA-BUCKET/athena-results/`.

## Data quality rules

- `order_id` and `amount` are required.
- Negative amounts are quarantined.
- Missing quantities are accepted; quantities below 1 are quarantined.
- Dates are normalized to UTC ISO-8601 values.
- Status values are trimmed and lowercased.
- Duplicate order IDs are removed while keeping the final row.
- Rejected records are written as Parquet with an `error_reason` column.

## Benchmark

Create or update the raw table in Athena, partition it with `MSCK REPAIR TABLE`, then compare bytes scanned, execution time, and aggregation output for raw CSV and cleaned Parquet. Document measured values in this README after running the benchmark in your AWS account.
