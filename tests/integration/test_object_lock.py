"""Integration tests for Object Lock.

Only GOVERNANCE retention is used, with short periods, so the teardown can remove
every version with BypassGovernanceRetention. Never use COMPLIANCE here: nobody
can remove a COMPLIANCE version before its date, so the bucket would outlive the
test. Lock configuration reads are eventually consistent and not monotonic for a
few seconds after a change, so assertions on them wait until the reads settle.
"""

import contextlib
import time
from datetime import datetime, timedelta, timezone

import pytest
from botocore.exceptions import ClientError

from tigris_boto3_ext import (
    TigrisAPIError,
    create_bucket,
    create_fork,
    create_snapshot_bucket,
    enable_bucket_object_lock,
    get_bucket_object_lock,
    get_object_lock,
    has_snapshot_enabled,
    set_bucket_default_retention,
    update_bucket,
)

from .conftest import generate_bucket_name

# A bucket with Object Lock refuses deletion for a couple of seconds after its
# last version is deleted.
BUCKET_DELETE_TIMEOUT = 30


def _code(exc_info):
    return exc_info.value.response["Error"]["Code"]


def _in_minutes(minutes):
    return datetime.now(timezone.utc) + timedelta(minutes=minutes)


def _settled(read, expected, timeout=30, stable_reads=3):
    """Wait until ``read()`` returns ``expected`` several times in a row.

    One matching read is not enough: right after a change a later read can
    still return the old state.
    """
    deadline = time.time() + timeout
    streak = 0
    last = None
    while time.time() < deadline:
        last = read()
        streak = streak + 1 if last == expected else 0
        if streak >= stable_reads:
            return
        time.sleep(1)
    pytest.fail(f"read did not settle on {expected!r}; last read {last!r}")


def _retry_client_error(call, codes, timeout=30):
    """Retry ``call`` while it raises a ClientError with one of ``codes``."""
    deadline = time.time() + timeout
    while True:
        try:
            return call()
        except ClientError as e:
            if e.response["Error"]["Code"] not in codes or time.time() > deadline:
                raise
            time.sleep(2)


def _versions(s3_client, bucket_name):
    entries = []
    paginator = s3_client.get_paginator("list_object_versions")
    for page in paginator.paginate(Bucket=bucket_name):
        entries.extend(page.get("Versions", []))
        entries.extend(page.get("DeleteMarkers", []))
    return entries


def _remove_locked_bucket(s3_client, bucket_name):
    """Delete every version of a GOVERNANCE-locked bucket, then the bucket.

    Returns None once the bucket is gone, or a description of what is left.
    """
    try:
        s3_client.head_bucket(Bucket=bucket_name)
    except ClientError as e:
        if e.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return None
        raise

    deadline = time.time() + BUCKET_DELETE_TIMEOUT
    while True:
        for entry in _versions(s3_client, bucket_name):
            key, version_id = entry["Key"], entry["VersionId"]
            # Delete markers have no hold, and a version may already be gone.
            with contextlib.suppress(ClientError):
                s3_client.put_object_legal_hold(
                    Bucket=bucket_name,
                    Key=key,
                    VersionId=version_id,
                    LegalHold={"Status": "OFF"},
                )
            with contextlib.suppress(ClientError):
                s3_client.delete_object(
                    Bucket=bucket_name,
                    Key=key,
                    VersionId=version_id,
                    BypassGovernanceRetention=True,
                )
        try:
            s3_client.delete_bucket(Bucket=bucket_name)
        except ClientError as e:
            if e.response["Error"]["Code"] == "NoSuchBucket":
                return None
            if time.time() > deadline:
                left = [
                    (v["Key"], v["VersionId"])
                    for v in _versions(s3_client, bucket_name)
                ]
                return f"{e.response['Error']['Code']}, versions left: {left}"
        else:
            return None
        time.sleep(1)


@pytest.fixture
def lock_buckets(s3_client):
    """Bucket names to remove after the test, versions and all; fails if any remain."""
    names = []
    yield names

    leftovers = {}
    # Reverse order: a fork goes before its source.
    for bucket_name in reversed(names):
        try:
            problem = _remove_locked_bucket(s3_client, bucket_name)
        except ClientError as e:
            problem = str(e)
        if problem is not None:
            leftovers[bucket_name] = problem
    if leftovers:
        pytest.fail(f"Object Lock test buckets were not deleted: {leftovers}")


def _new_bucket(lock_buckets, test_bucket_prefix, suffix):
    bucket_name = generate_bucket_name(test_bucket_prefix, suffix)
    lock_buckets.append(bucket_name)
    return bucket_name


class TestBucketObjectLock:
    def test_create_with_object_lock(self, s3_client, test_bucket_prefix, lock_buckets):
        """boto3's ObjectLockEnabledForBucket works on Tigris and enables snapshots with it."""
        bucket_name = _new_bucket(lock_buckets, test_bucket_prefix, "lock-create-")

        create_bucket(s3_client, bucket_name, ObjectLockEnabledForBucket=True)

        assert has_snapshot_enabled(s3_client, bucket_name) is True
        _settled(
            lambda: get_bucket_object_lock(s3_client, bucket_name),
            {"enabled": True, "default_retention": None},
        )
        assert enable_bucket_object_lock(s3_client, bucket_name) == {
            "name": bucket_name,
            "already_enabled": True,
        }

        # Snapshots cannot be turned off under Object Lock.
        with pytest.raises(TigrisAPIError) as exc_info:
            update_bucket(s3_client, bucket_name, snapshot_enabled=False)
        assert exc_info.value.status_code == 400

    def test_enable_needs_snapshots(self, s3_client, test_bucket_prefix, lock_buckets):
        """A regular bucket is refused, and set_bucket_default_retention won't enable it."""
        bucket_name = _new_bucket(lock_buckets, test_bucket_prefix, "lock-enable-")
        create_bucket(s3_client, bucket_name)

        assert get_bucket_object_lock(s3_client, bucket_name) == {
            "enabled": False,
            "default_retention": None,
        }
        with pytest.raises(ClientError) as exc_info:
            enable_bucket_object_lock(s3_client, bucket_name)
        assert _code(exc_info) == "InvalidBucketState"
        with pytest.raises(ValueError, match="Object Lock is not enabled"):
            set_bucket_default_retention(s3_client, bucket_name, "GOVERNANCE", days=1)
        assert get_bucket_object_lock(s3_client, bucket_name)["enabled"] is False

        update_bucket(s3_client, bucket_name, snapshot_enabled=True)
        result = _retry_client_error(
            lambda: enable_bucket_object_lock(s3_client, bucket_name),
            {"InvalidBucketState"},
        )

        assert result == {"name": bucket_name, "already_enabled": False}
        _settled(
            lambda: get_bucket_object_lock(s3_client, bucket_name),
            {"enabled": True, "default_retention": None},
        )

    def test_enable_refused_on_a_fork(
        self, s3_client, test_bucket_prefix, lock_buckets
    ):
        source = _new_bucket(lock_buckets, test_bucket_prefix, "lock-src-")
        fork = _new_bucket(lock_buckets, test_bucket_prefix, "lock-fork-")
        create_snapshot_bucket(s3_client, source)
        create_fork(s3_client, fork, source)

        with pytest.raises(ClientError) as exc_info:
            enable_bucket_object_lock(s3_client, fork)
        assert _code(exc_info) == "InvalidArgument"

    def test_default_retention(self, s3_client, test_bucket_prefix, lock_buckets):
        """Set, keep across enable, apply to new versions, remove."""
        bucket_name = _new_bucket(lock_buckets, test_bucket_prefix, "lock-default-")
        create_bucket(s3_client, bucket_name, ObjectLockEnabledForBucket=True)
        _settled(
            lambda: get_bucket_object_lock(s3_client, bucket_name)["enabled"], True
        )

        result = set_bucket_default_retention(
            s3_client, bucket_name, "GOVERNANCE", days=1
        )

        assert result == {
            "name": bucket_name,
            "default_retention": {"mode": "GOVERNANCE", "days": 1},
        }
        with_default = {
            "enabled": True,
            "default_retention": {"mode": "GOVERNANCE", "days": 1},
        }
        _settled(lambda: get_bucket_object_lock(s3_client, bucket_name), with_default)

        # Enabling again sends nothing, so the default survives.
        assert enable_bucket_object_lock(s3_client, bucket_name)["already_enabled"]
        _settled(lambda: get_bucket_object_lock(s3_client, bucket_name), with_default)

        # The default reaches the data plane a few seconds after the config reads it.
        deadline = time.time() + 30
        while True:
            version_id = s3_client.put_object(
                Bucket=bucket_name, Key="default.txt", Body=b"x"
            )["VersionId"]
            lock = get_object_lock(
                s3_client, bucket_name, "default.txt", version_id=version_id
            )
            if lock["mode"] is not None or time.time() > deadline:
                break
            time.sleep(2)
        assert lock["mode"] == "GOVERNANCE"
        assert lock["retain_until"] > _in_minutes(23 * 60)
        assert lock["legal_hold"] is False

        set_bucket_default_retention(s3_client, bucket_name, "GOVERNANCE", years=1)
        _settled(
            lambda: get_bucket_object_lock(s3_client, bucket_name)["default_retention"],
            {"mode": "GOVERNANCE", "years": 1},
        )

        assert set_bucket_default_retention(s3_client, bucket_name, None) == {
            "name": bucket_name,
            "default_retention": None,
        }
        _settled(
            lambda: get_bucket_object_lock(s3_client, bucket_name),
            {"enabled": True, "default_retention": None},
        )


class TestObjectLock:
    def test_retention_and_legal_hold(
        self, s3_client, test_bucket_prefix, lock_buckets
    ):
        """A locked version reads back, refuses deletion, and goes with the bypass."""
        bucket_name = _new_bucket(lock_buckets, test_bucket_prefix, "lock-object-")
        create_bucket(s3_client, bucket_name, ObjectLockEnabledForBucket=True)
        key = "nested dir/report v1.txt"

        plain = s3_client.put_object(Bucket=bucket_name, Key="plain.txt", Body=b"p")
        assert get_object_lock(
            s3_client, bucket_name, "plain.txt", version_id=plain["VersionId"]
        ) == {"mode": None, "retain_until": None, "legal_hold": False}

        until = _in_minutes(10).replace(microsecond=0)
        version_id = s3_client.put_object(
            Bucket=bucket_name,
            Key=key,
            Body=b"locked",
            ObjectLockMode="GOVERNANCE",
            ObjectLockRetainUntilDate=until,
            ObjectLockLegalHoldStatus="ON",
        )["VersionId"]

        lock = get_object_lock(s3_client, bucket_name, key, version_id=version_id)
        assert lock["mode"] == "GOVERNANCE"
        assert abs((lock["retain_until"] - until).total_seconds()) < 1
        assert lock["legal_hold"] is True
        assert get_object_lock(s3_client, bucket_name, key) == lock

        # A delete without a version only adds a delete marker; the version stays.
        marker = s3_client.delete_object(Bucket=bucket_name, Key=key)
        assert marker["DeleteMarker"] is True
        assert get_object_lock(s3_client, bucket_name, key, version_id=version_id)[
            "legal_hold"
        ]

        with pytest.raises(ClientError) as exc_info:
            s3_client.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert _code(exc_info) == "AccessDenied"

        s3_client.put_object_legal_hold(
            Bucket=bucket_name,
            Key=key,
            VersionId=version_id,
            LegalHold={"Status": "OFF"},
        )
        assert (
            get_object_lock(s3_client, bucket_name, key, version_id=version_id)[
                "legal_hold"
            ]
            is False
        )

        # The retention still protects it without the bypass.
        with pytest.raises(ClientError) as exc_info:
            s3_client.delete_object(Bucket=bucket_name, Key=key, VersionId=version_id)
        assert _code(exc_info) == "AccessDenied"

        s3_client.delete_object(
            Bucket=bucket_name,
            Key=key,
            VersionId=version_id,
            BypassGovernanceRetention=True,
        )
        remaining = {v["VersionId"] for v in _versions(s3_client, bucket_name)}
        assert version_id not in remaining
