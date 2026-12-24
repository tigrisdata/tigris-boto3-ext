"""Bucket Object Lock: read the configuration, enable it, set the default retention."""

from typing import TYPE_CHECKING, Any, Optional, cast

from botocore.exceptions import ClientError

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client
else:
    S3Client = object

LOCK_MODES = ("GOVERNANCE", "COMPLIANCE")
MAX_DEFAULT_RETENTION_DAYS = 36_500
MAX_DEFAULT_RETENTION_YEARS = 100

_NOT_FOUND = "ObjectLockConfigurationNotFoundError"


def get_bucket_object_lock(s3_client: S3Client, bucket_name: str) -> dict[str, Any]:
    """
    Read a bucket's Object Lock configuration.

    A bucket without Object Lock reads as ``{'enabled': False, ...}`` instead of
    raising the ``ObjectLockConfigurationNotFoundError`` that
    ``get_object_lock_configuration`` returns for it.

    Reads are eventually consistent: for a few seconds after a change, a read
    can return the old configuration, even after another read has already
    returned the new one. Don't base a decision on a single read made right
    after a write.

    Args:
        s3_client: boto3 S3 client instance
        bucket_name: Name of the bucket

    Returns:
        {'enabled': bool, 'default_retention': None or
        {'mode': 'GOVERNANCE' | 'COMPLIANCE', 'days': int} or
        {'mode': 'GOVERNANCE' | 'COMPLIANCE', 'years': int}}

    Raises:
        ValueError: If ``bucket_name`` is empty
        botocore.exceptions.ClientError: From the gateway, for example
            ``NoSuchBucket`` (404)

    Usage:
        lock = get_bucket_object_lock(s3_client, 'my-bucket')
        # {'enabled': True, 'default_retention': {'mode': 'GOVERNANCE', 'days': 30}}
    """
    _require_bucket(bucket_name)
    try:
        response = cast(
            "dict[str, Any]",
            s3_client.get_object_lock_configuration(Bucket=bucket_name),
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == _NOT_FOUND:
            return {"enabled": False, "default_retention": None}
        raise

    config = response.get("ObjectLockConfiguration", {})
    retention = config.get("Rule", {}).get("DefaultRetention", {})
    mode = retention.get("Mode")
    default_retention: Optional[dict[str, Any]] = None
    if mode and retention.get("Days") is not None:
        default_retention = {"mode": mode, "days": retention["Days"]}
    elif mode and retention.get("Years") is not None:
        default_retention = {"mode": mode, "years": retention["Years"]}

    return {
        "enabled": config.get("ObjectLockEnabled") == "Enabled",
        "default_retention": default_retention,
    }


def enable_bucket_object_lock(s3_client: S3Client, bucket_name: str) -> dict[str, Any]:
    """
    Enable Object Lock on an existing bucket. **This cannot be undone.**

    The bucket must already have snapshots (``update_bucket(...,
    snapshot_enabled=True)``), or the gateway answers ``InvalidBucketState``
    (409). Object Lock cannot be enabled on a fork, a bucket with merge sources
    or a shadow (migration) bucket. To start fresh, create the bucket with
    ``create_bucket(..., ObjectLockEnabledForBucket=True)``, which enables
    snapshots with it.

    ``put_object_lock_configuration`` replaces the whole configuration, so
    sending it to a bucket that already has Object Lock would remove its
    default retention. This helper reads the configuration first and sends
    nothing when the lock is already on. The read and the write are separate
    requests and the write cannot be made conditional, and a read in the few
    seconds after a change can be stale: if another caller enables the lock
    and sets a default in that window, this call can remove the default. Don't
    run it alongside ``set_bucket_default_retention`` on the same bucket, and
    after enabling, wait until ``get_bucket_object_lock`` reports it enabled
    before calling this again.

    Args:
        s3_client: boto3 S3 client instance
        bucket_name: Name of the bucket

    Returns:
        {'name': bucket_name, 'already_enabled': bool}. ``already_enabled`` is
        True when the bucket had Object Lock and nothing was sent.

    Raises:
        ValueError: If ``bucket_name`` is empty
        botocore.exceptions.ClientError: From the gateway, for example
            ``InvalidBucketState`` (409) on a bucket without snapshots,
            ``InvalidArgument`` (400) on a fork, or ``NoSuchBucket`` (404)

    Usage:
        update_bucket(s3_client, 'my-bucket', snapshot_enabled=True)
        enable_bucket_object_lock(s3_client, 'my-bucket')
    """
    if get_bucket_object_lock(s3_client, bucket_name)["enabled"]:
        return {"name": bucket_name, "already_enabled": True}

    s3_client.put_object_lock_configuration(
        Bucket=bucket_name,
        ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"},
    )
    return {"name": bucket_name, "already_enabled": False}


def set_bucket_default_retention(
    s3_client: S3Client,
    bucket_name: str,
    mode: Optional[str],
    *,
    days: Optional[int] = None,
    years: Optional[int] = None,
) -> dict[str, Any]:
    """
    Set the retention every new object version in the bucket gets, or remove it.

    Pass a mode with exactly one of ``days`` (1-36500) or ``years`` (1-100), or
    ``None`` as the mode to remove the default. Versions already written keep
    their retention, and a write that sets its own retention overrides the
    default. A change takes a few seconds to apply; writes in that window get
    the previous default.

    The bucket must already have Object Lock. Writing a configuration with a
    rule would also enable the lock, which cannot be undone, so this helper
    raises instead of doing that as a side effect; enable it with
    ``enable_bucket_object_lock`` first. Like that helper, it reads before it
    writes, and a read just after enabling can be stale and make it refuse;
    retry once ``get_bucket_object_lock`` reports the lock enabled.

    A ``COMPLIANCE`` default locks every new version so that nobody can shorten
    or remove its retention, or delete it, until the date passes.

    Args:
        s3_client: boto3 S3 client instance
        bucket_name: Name of the bucket
        mode: ``"GOVERNANCE"`` or ``"COMPLIANCE"``, or None to remove the default
        days: Retention in days, 1-36500
        years: Retention in years, 1-100

    Returns:
        {'name': bucket_name, 'default_retention': None or
        {'mode': str, 'days': int} or {'mode': str, 'years': int}}

    Raises:
        ValueError: If ``bucket_name`` is empty, ``mode`` is unknown, a mode
            does not come with exactly one of ``days`` or ``years``, a period
            is out of range, a period is passed without a mode, or the bucket
            does not have Object Lock
        TypeError: If ``days`` or ``years`` is not an integer
        botocore.exceptions.ClientError: From the gateway, for example
            ``NoSuchBucket`` (404)

    Usage:
        set_bucket_default_retention(s3_client, 'my-bucket', 'GOVERNANCE', days=30)
        set_bucket_default_retention(s3_client, 'my-bucket', None)
    """
    _require_bucket(bucket_name)
    default_retention = _default_retention(mode, days, years)

    if not get_bucket_object_lock(s3_client, bucket_name)["enabled"]:
        msg = (
            f"Object Lock is not enabled on bucket {bucket_name!r}; "
            "enable it first with enable_bucket_object_lock"
        )
        raise ValueError(msg)

    config: dict[str, Any] = {"ObjectLockEnabled": "Enabled"}
    if default_retention is not None:
        rule: dict[str, Any] = {"Mode": default_retention["mode"]}
        if "days" in default_retention:
            rule["Days"] = default_retention["days"]
        else:
            rule["Years"] = default_retention["years"]
        config["Rule"] = {"DefaultRetention": rule}

    s3_client.put_object_lock_configuration(
        Bucket=bucket_name,
        ObjectLockConfiguration=cast("Any", config),
    )
    return {"name": bucket_name, "default_retention": default_retention}


def _default_retention(
    mode: Optional[str],
    days: Optional[int],
    years: Optional[int],
) -> Optional[dict[str, Any]]:
    """Validate the arguments of set_bucket_default_retention, None to remove."""
    if mode is None:
        if days is not None or years is not None:
            msg = "pass a mode with days or years, or None alone to remove the default"
            raise ValueError(msg)
        return None
    if mode not in LOCK_MODES:
        msg = f"mode must be one of {', '.join(LOCK_MODES)}, got {mode!r}"
        raise ValueError(msg)
    if (days is None) == (years is None):
        msg = "pass exactly one of days or years"
        raise ValueError(msg)

    unit, value, limit = (
        ("days", days, MAX_DEFAULT_RETENTION_DAYS)
        if days is not None
        else ("years", years, MAX_DEFAULT_RETENTION_YEARS)
    )
    if isinstance(value, bool) or not isinstance(value, int):
        msg = f"{unit} must be a whole number"
        raise TypeError(msg)
    if not 1 <= value <= limit:
        msg = f"{unit} must be between 1 and {limit}, got {value}"
        raise ValueError(msg)
    return {"mode": mode, unit: value}


def _require_bucket(bucket_name: str) -> None:
    if not bucket_name:
        msg = "bucket_name is required"
        raise ValueError(msg)
