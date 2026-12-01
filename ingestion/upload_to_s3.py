"""
Upload CreditFlow data files to the S3 data lake.

Local layout                                   S3 layout
data/raw/<ds>/<ds>_YYYYMMDD.csv           ->   raw/<ds>/load_date=YYYY-MM-DD/<ds>_YYYYMMDD.csv
data/processed/<ds>/<ds>_YYYYMMDD.parquet ->   processed/<ds>/load_date=YYYY-MM-DD/<ds>_YYYYMMDD.parquet

The `load_date=` folders are Hive-style partitions: Snowflake, Spark and
Athena can all filter on them, so a daily load only touches one folder.

Idempotent: before uploading, it compares the local file's MD5 with the
object already in S3. Same content -> skipped. Running it twice never
duplicates or re-uploads data.

Usage:
    python ingestion/upload_to_s3.py --dry-run     # show the plan, no AWS calls
    python ingestion/upload_to_s3.py               # upload for real (needs .env)
    python ingestion/upload_to_s3.py --dry-run-if-no-credentials   # what Airflow runs
"""

import argparse
import hashlib
import logging
import os
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
LAYERS = {"raw": "*.csv", "processed": "*.parquet"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger("upload_to_s3")


def s3_key_for(path: Path, layer: str) -> str:
    """data/raw/customers/customers_20261126.csv -> raw/customers/load_date=2026-11-26/customers_20261126.csv"""
    dataset = path.parent.name
    stamp = path.stem.split("_")[-1]
    load_date = datetime.strptime(stamp, "%Y%m%d").strftime("%Y-%m-%d")
    return f"{layer}/{dataset}/load_date={load_date}/{path.name}"


def local_md5(path: Path) -> str:
    digest = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def find_files() -> list[tuple[Path, str]]:
    """Every data file to upload, paired with its S3 key."""
    files = []
    for layer, pattern in LAYERS.items():
        for path in sorted((DATA_DIR / layer).glob(f"*/{pattern}")):
            files.append((path, s3_key_for(path, layer)))
    return files


def already_uploaded(s3, bucket: str, key: str, md5: str) -> bool:
    """True if S3 already holds this exact file (ETag = MD5 for single-part uploads)."""
    from botocore.exceptions import ClientError

    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as err:
        if err.response["Error"]["Code"] in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    return head["ETag"].strip('"') == md5


def main() -> None:
    parser = argparse.ArgumentParser(description="Upload CreditFlow data to S3.")
    parser.add_argument("--dry-run", action="store_true", help="List what would be uploaded; no AWS calls.")
    parser.add_argument(
        "--dry-run-if-no-credentials",
        action="store_true",
        help="Fall back to a dry run (with a warning) when no AWS keys are configured.",
    )
    args = parser.parse_args()

    load_dotenv(PROJECT_ROOT / ".env")
    if args.dry_run_if_no_credentials and not os.getenv("AWS_ACCESS_KEY_ID"):
        logger.warning("No AWS credentials found in .env - running as DRY RUN. Nothing will be uploaded.")
        args.dry_run = True
    bucket = os.getenv("S3_BUCKET", "creditflow-raw-abdullah")
    region = os.getenv("AWS_REGION", "eu-north-1")

    files = find_files()
    if not files:
        logger.warning("No data files found. Run generate_data.py and validate_data.py first.")
        return

    if args.dry_run:
        logger.info("DRY RUN - %d files would go to s3://%s (%s):", len(files), bucket, region)
        for path, key in files:
            logger.info("  %-45s -> %s (%.1f KB)", path.relative_to(PROJECT_ROOT), key, path.stat().st_size / 1024)
        return

    import boto3  # imported here so --dry-run works without AWS set up

    s3 = boto3.client("s3", region_name=region)  # reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY from env
    uploaded = skipped = 0
    for path, key in files:
        md5 = local_md5(path)
        if already_uploaded(s3, bucket, key, md5):
            logger.info("SKIP   %s (unchanged)", key)
            skipped += 1
            continue
        s3.upload_file(str(path), bucket, key)
        logger.info("UPLOAD %s", key)
        uploaded += 1

    logger.info("Done: %d uploaded, %d skipped (already in S3).", uploaded, skipped)


if __name__ == "__main__":
    main()
