"""Examples for Object Lock with tigris-boto3-ext.

Object Lock keeps object versions from being deleted while they have a legal
hold or an unexpired retention. Creating a bucket with ObjectLockEnabledForBucket
also enables snapshots. The helpers here cover the bucket configuration and
reading a version's lock; locking and deleting versions is plain boto3.

This example uses GOVERNANCE retention only, so it can clean up after itself
with BypassGovernanceRetention. COMPLIANCE retention cannot be removed by
anyone before its date.
See https://www.tigrisdata.com/docs/buckets/object-lock/
"""

import time
from datetime import datetime, timedelta, timezone

import boto3
from botocore.exceptions import ClientError

from tigris_boto3_ext import (
    create_bucket,
    enable_bucket_object_lock,
    get_bucket_object_lock,
    get_object_lock,
    set_bucket_default_retention,
)

s3 = boto3.client(
    "s3",
    endpoint_url="https://t3.storage.dev",
    aws_access_key_id="your-access-key",
    aws_secret_access_key="your-secret-key",
)

BUCKET = "object-lock-demo"


STABLE_READS = 3


def wait_for_lock_config(expected: dict, timeout: float = 30) -> None:
    """Lock configuration reads lag a change by a few seconds; wait for stable reads."""
    deadline = time.time() + timeout
    streak = 0
    while streak < STABLE_READS:
        if time.time() >= deadline:
            raise TimeoutError(f"lock configuration did not settle on {expected}")
        streak = streak + 1 if get_bucket_object_lock(s3, BUCKET) == expected else 0
        time.sleep(1)


def example_bucket_configuration():
    """Read the configuration, set a default retention, then remove it."""
    print("\n=== Bucket configuration ===")

    print("configuration:", get_bucket_object_lock(s3, BUCKET))
    print("enable again:", enable_bucket_object_lock(s3, BUCKET))

    set_bucket_default_retention(s3, BUCKET, "GOVERNANCE", days=1)
    wait_for_lock_config(
        {"enabled": True, "default_retention": {"mode": "GOVERNANCE", "days": 1}}
    )
    print("with a default:", get_bucket_object_lock(s3, BUCKET))

    set_bucket_default_retention(s3, BUCKET, None)
    wait_for_lock_config({"enabled": True, "default_retention": None})
    print("default removed:", get_bucket_object_lock(s3, BUCKET))


def example_lock_a_version():
    """Lock a version as it is written, read the lock, then delete it with the bypass."""
    print("\n=== Lock a version ===")

    version_id = s3.put_object(
        Bucket=BUCKET,
        Key="report.txt",
        Body=b"quarterly numbers",
        ObjectLockMode="GOVERNANCE",
        ObjectLockRetainUntilDate=datetime.now(timezone.utc) + timedelta(minutes=10),
        ObjectLockLegalHoldStatus="ON",
    )["VersionId"]
    print("lock:", get_object_lock(s3, BUCKET, "report.txt", version_id=version_id))

    try:
        s3.delete_object(Bucket=BUCKET, Key="report.txt", VersionId=version_id)
    except ClientError as e:
        print("versioned delete:", e.response["Error"]["Code"])

    s3.put_object_legal_hold(
        Bucket=BUCKET,
        Key="report.txt",
        VersionId=version_id,
        LegalHold={"Status": "OFF"},
    )
    s3.delete_object(
        Bucket=BUCKET,
        Key="report.txt",
        VersionId=version_id,
        BypassGovernanceRetention=True,
    )
    print("deleted with the hold off and the governance bypass")


def example_validation():
    """Bad arguments are rejected before any request is sent."""
    print("\n=== Validation ===")

    for mode, kwargs in (
        ("GOVERNANCE", {}),
        ("GOVERNANCE", {"days": 1, "years": 1}),
        ("GOVERNANCE", {"days": 40000}),
        ("LEGAL", {"days": 1}),
    ):
        try:
            set_bucket_default_retention(s3, BUCKET, mode, **kwargs)
        except ValueError as e:
            print(f"Rejected {mode} {kwargs}: {e}")


def delete_locked_bucket():
    """Every version and delete marker must go before the bucket can."""
    for page in s3.get_paginator("list_object_versions").paginate(Bucket=BUCKET):
        for version in page.get("Versions", []):
            if get_object_lock(
                s3, BUCKET, version["Key"], version_id=version["VersionId"]
            )["legal_hold"]:
                s3.put_object_legal_hold(
                    Bucket=BUCKET,
                    Key=version["Key"],
                    VersionId=version["VersionId"],
                    LegalHold={"Status": "OFF"},
                )
        for entry in page.get("Versions", []) + page.get("DeleteMarkers", []):
            s3.delete_object(
                Bucket=BUCKET,
                Key=entry["Key"],
                VersionId=entry["VersionId"],
                BypassGovernanceRetention=True,
            )
    # The bucket refuses deletion for a couple of seconds after the last version goes.
    for _ in range(10):
        try:
            s3.delete_bucket(Bucket=BUCKET)
        except ClientError as e:
            if e.response["Error"]["Code"] != "BucketNotEmpty":
                raise
            time.sleep(1)
        else:
            return
    s3.delete_bucket(Bucket=BUCKET)


if __name__ == "__main__":
    print("Tigris boto3 Extensions - Object Lock Usage Examples")
    print("=" * 50)

    create_bucket(s3, BUCKET, ObjectLockEnabledForBucket=True)
    try:
        wait_for_lock_config({"enabled": True, "default_retention": None})
        example_bucket_configuration()
        example_lock_a_version()
        example_validation()
    finally:
        delete_locked_bucket()
