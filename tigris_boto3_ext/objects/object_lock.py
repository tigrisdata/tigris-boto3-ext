"""Object Lock state of an object version: retention and legal hold in one read."""

from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional

if TYPE_CHECKING:
    from mypy_boto3_s3.client import S3Client
else:
    S3Client = object


def get_object_lock(
    s3_client: S3Client,
    bucket_name: str,
    key: str,
    *,
    version_id: Optional[str] = None,
) -> dict[str, Any]:
    """
    Read an object version's retention and legal hold with one ``head_object``.

    ``get_object_retention`` raises ``NoSuchObjectLockConfiguration`` for a
    version without retention, and ``get_object_legal_hold`` answers ``OFF`` on
    Tigris but raises the same error on S3 for a version that never had a hold.
    This reads both from the ``HeadObject`` response instead, where a missing
    header means none. On an Object Lock bucket Tigris sends the legal hold
    header as ``OFF`` when there is no hold, S3 omits it; both read as False.

    The result describes the lock, not whether a delete will succeed right now:
    a ``retain_until`` in the past no longer protects the version. Without
    ``version_id`` it reads the current version; locks are per version, so pass
    the version you mean to delete or protect.

    S3 also leaves the lock headers out when the caller lacks
    ``s3:GetObjectRetention`` or ``s3:GetObjectLegalHold``, so without those
    permissions a locked version reads as unlocked.

    Args:
        s3_client: boto3 S3 client instance
        bucket_name: Name of the bucket
        key: Object key
        version_id: Read this version instead of the current one

    Returns:
        {'mode': 'GOVERNANCE' | 'COMPLIANCE' | None,
        'retain_until': datetime (UTC) or None, 'legal_hold': bool}

    Raises:
        ValueError: If ``bucket_name`` or ``key`` is empty
        botocore.exceptions.ClientError: From the gateway, for example a 404
            for a missing key

    Usage:
        lock = get_object_lock(s3_client, 'my-bucket', 'report.pdf', version_id=vid)
        # {'mode': 'GOVERNANCE', 'retain_until': datetime(...), 'legal_hold': False}
    """
    if not bucket_name:
        msg = "bucket_name is required"
        raise ValueError(msg)
    if not key:
        msg = "key is required"
        raise ValueError(msg)

    kwargs: dict[str, Any] = {}
    if version_id is not None:
        kwargs["VersionId"] = version_id
    response = s3_client.head_object(Bucket=bucket_name, Key=key, **kwargs)

    retain_until = response.get("ObjectLockRetainUntilDate")
    if isinstance(retain_until, datetime):
        retain_until = (
            retain_until.replace(tzinfo=timezone.utc)
            if retain_until.tzinfo is None
            else retain_until.astimezone(timezone.utc)
        )
    else:
        retain_until = None

    return {
        "mode": response.get("ObjectLockMode") or None,
        "retain_until": retain_until,
        "legal_hold": response.get("ObjectLockLegalHoldStatus") == "ON",
    }
