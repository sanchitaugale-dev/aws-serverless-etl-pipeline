"""S3-to-Glue serverless ETL Lambda for dirty e-commerce order files."""

import json
import os
import re
from datetime import timezone
from pathlib import Path
from urllib.parse import unquote_plus

import awswrangler as wr
import boto3
import pandas as pd

from schema import DATE_FORMATS, REQUIRED_COLUMNS, describe_rejection

DATABASE = os.environ["GLUE_DATABASE"]
TABLE = os.environ["GLUE_TABLE"]


def _parse_dates(series: pd.Series) -> pd.Series:
    parsed = pd.Series(pd.NaT, index=series.index, dtype="datetime64[ns, UTC]")
    remaining = series
    for fmt in DATE_FORMATS:
        mask = remaining.notna() & parsed.isna()
        if not mask.any():
            break
        converted = pd.to_datetime(remaining.loc[mask], format=fmt, errors="coerce", utc=True)
        parsed.loc[mask] = converted
    return parsed


def _partition_from_key(key: str, frame: pd.DataFrame) -> tuple[str, str]:
    match = re.search(r"raw/year=(\d{4})/month=(\d{1,2})/", key)
    if match:
        return match.group(1), match.group(2).zfill(2)

    dates = frame["order_date"].dropna()
    if not dates.empty:
        date = dates.iloc[0]
        return str(date.year), f"{date.month:02d}"
    return "unknown", "unknown"


def _read_object(bucket: str, key: str) -> pd.DataFrame:
    s3_uri = f"s3://{bucket}/{key}"
    if key.lower().endswith(".json"):
        return wr.s3.read_json(s3_uri)
    return wr.s3.read_csv(s3_uri)


def lambda_handler(event, context):
    processed = 0
    quarantined = 0

    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])

        if not (key.lower().endswith(".csv") or key.lower().endswith(".json")):
            continue

        frame = _read_object(bucket, key)
        frame.columns = [str(column).strip().lower() for column in frame.columns]

        missing_columns = [column for column in REQUIRED_COLUMNS if column not in frame.columns]
        if missing_columns:
            reasons = pd.Series(
                f"missing required column(s): {', '.join(missing_columns)}",
                index=frame.index,
            )
            rejected = frame.copy()
            rejected["error_reason"] = reasons
        else:
            rejected = pd.DataFrame(columns=[*frame.columns, "error_reason"])

            for column in REQUIRED_COLUMNS:
                frame[column] = frame[column].astype("string").str.strip()

            frame["amount"] = pd.to_numeric(frame["amount"], errors="coerce")
            if "quantity" in frame:
                frame["quantity"] = pd.to_numeric(frame["quantity"], errors="coerce").astype("Int64")
            if "status" in frame:
                frame["status"] = frame["status"].astype("string").str.strip().str.lower()

            if "order_date" in frame:
                frame["order_date"] = _parse_dates(frame["order_date"])

            reasons = pd.DataFrame(index=frame.index)
            reasons["missing_primary_key"] = frame["order_id"].isna() | frame["order_id"].eq("")
            reasons["missing_amount"] = frame["amount"].isna()
            reasons["negative_amount"] = frame["amount"] < 0
            reasons["invalid_quantity"] = False
            if "quantity" in frame:
                reasons["invalid_quantity"] = frame["quantity"].notna() & (frame["quantity"] < 1)

            reasons = reasons.fillna(False).astype(bool)

            bad_mask = reasons.any(axis=1)
            rejected_rows = frame.loc[bad_mask].copy()
            if not rejected_rows.empty:
                rejected_rows["error_reason"] = reasons.loc[bad_mask].apply(
                    lambda row: describe_rejection([name for name, bad in row.items() if bad]),
                    axis=1,
                )
                rejected = pd.concat([rejected, rejected_rows], ignore_index=True)

            clean = frame.loc[~bad_mask].copy()
            clean = clean.drop_duplicates(subset=["order_id", "order_date"], keep="last")

            year, month = _partition_from_key(key, clean)
            clean["year"] = year
            clean["month"] = month

            if not clean.empty:
                wr.s3.to_parquet(
                    df=clean,
                    path=f"s3://{bucket}/processed/",
                    dataset=True,
                    database=DATABASE,
                    table=TABLE,
                    partition_cols=["year", "month"],
                    compression="snappy",
                    mode="overwrite_partitions",
                )
                processed += len(clean)

        if not rejected.empty:
            safe_key = re.sub(r"[^A-Za-z0-9._/-]", "_", key)
            quarantine_uri = f"s3://{bucket}/quarantine/{safe_key}.rejected.parquet"
            wr.s3.to_parquet(df=rejected, path=quarantine_uri)
            quarantined += len(rejected)

    return {
        "statusCode": 200,
        "processed_rows": processed,
        "quarantined_rows": quarantined,
    }
