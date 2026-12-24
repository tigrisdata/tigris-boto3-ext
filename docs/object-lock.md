# Object Lock

Object Lock protects object **versions** from deletion. A version is protected while it has a legal hold, or while its retention date is in the future. Overwriting a key, or deleting it without a `VersionId`, still works: it adds a new version or a delete marker, and the locked version stays readable by its version id.

Tigris docs: [Object Lock](https://www.tigrisdata.com/docs/buckets/object-lock/), including the IAM permissions each operation needs.
Runnable example: [`examples/object_lock_usage.py`](../examples/object_lock_usage.py).

Tigris implements the S3 Object Lock API, so most of it is plain boto3: `ObjectLockEnabledForBucket` on `create_bucket`, the `ObjectLock*` parameters on `put_object` and `copy_object`, `put_object_retention`, `put_object_legal_hold`, and `BypassGovernanceRetention` on `delete_object`. This library adds helpers only where the raw calls are easy to get wrong: the bucket configuration, which `put_object_lock_configuration` replaces as a whole, and reading a version's lock, where Tigris and S3 answer differently. They are plain S3 operations, so gateway errors are boto3's `ClientError`. All names are imported from `tigris_boto3_ext`.

There are two retention modes:

- `GOVERNANCE`: callers with `s3:BypassGovernanceRetention` can delete the version or shorten its retention early, by sending `BypassGovernanceRetention=True`.
- `COMPLIANCE`: nobody can, not the bucket owner, an admin or Tigris support. The retention can only be extended, so check the date before you set one.

A legal hold has no date and no bypass; turn it off before deleting the version.

## Enable Object Lock

Object Lock needs snapshots. Create the bucket with boto3's own parameter, which enables snapshots with it:

```python
from tigris_boto3_ext import create_bucket

create_bucket(s3, "my-locked-bucket", ObjectLockEnabledForBucket=True)
# or: s3.create_bucket(Bucket="my-locked-bucket", ObjectLockEnabledForBucket=True)
```

Or enable it on an existing bucket that already has snapshots:

```python
from tigris_boto3_ext import enable_bucket_object_lock, update_bucket

update_bucket(s3, "my-bucket", snapshot_enabled=True)
enable_bucket_object_lock(s3, "my-bucket")
# {'name': 'my-bucket', 'already_enabled': False}
```

Once enabled, Object Lock cannot be disabled, and snapshots cannot be turned off on the bucket. The gateway refuses to enable it on:

| Bucket | Error |
|---|---|
| Without snapshots | `InvalidBucketState` (409) |
| A fork | `InvalidArgument` (400) |
| With merge sources, or a shadow (migration) bucket | refused |

`enable_bucket_object_lock` reads the configuration first and sends nothing when the lock is already on (`already_enabled: True`), because `put_object_lock_configuration` with `{"ObjectLockEnabled": "Enabled"}` and no rule removes the bucket's default retention. The read and the write are separate requests, and the write cannot be made conditional. If another caller enables the lock and sets a default in between, this call removes that default, so don't run it alongside `set_bucket_default_retention` on the same bucket.

## Read the configuration

```python
from tigris_boto3_ext import get_bucket_object_lock

get_bucket_object_lock(s3, "my-bucket")
# {'enabled': True, 'default_retention': {'mode': 'GOVERNANCE', 'days': 30}}

get_bucket_object_lock(s3, "regular-bucket")
# {'enabled': False, 'default_retention': None}
```

A bucket without Object Lock reads as disabled rather than raising `ObjectLockConfigurationNotFoundError`.

**Reads are eventually consistent and not monotonic.** For a few seconds after a change, a read can return the old configuration, even after an earlier read already returned the new one. Don't act on a single read made right after a write. After enabling, wait until several reads in a row report `enabled: True` before calling `enable_bucket_object_lock` again; a stale read in that window looks like a bucket without the lock, and the write it triggers removes a default set since.

## Default retention

`set_bucket_default_retention` gives every new version written to the bucket a retention, unless the write sets its own. Pass a mode with exactly one of `days` (1–36500) or `years` (1–100), or `None` as the mode to remove the default:

```python
from tigris_boto3_ext import set_bucket_default_retention

set_bucket_default_retention(s3, "my-bucket", "GOVERNANCE", days=30)
set_bucket_default_retention(s3, "my-bucket", "GOVERNANCE", years=1)

# Remove the default; the bucket keeps Object Lock
set_bucket_default_retention(s3, "my-bucket", None)

# The read shape goes back in as keyword arguments
current = get_bucket_object_lock(s3, "my-bucket")["default_retention"]
set_bucket_default_retention(s3, "other-bucket", **current)
```

- It raises `ValueError` on a bucket without Object Lock instead of enabling it: a configuration with a rule would turn the lock on for good. Enable it first with `enable_bucket_object_lock`. A stale read just after enabling can make it refuse; retry once the lock reads as enabled.
- Versions written before the change keep their retention. A change takes a few seconds to reach writes; writes in that window get the previous default.
- A `COMPLIANCE` default locks every new version so that nobody can delete it or shorten its retention until the date passes.
- Arguments are checked before any request is sent.

## Lock a version

Use boto3 directly. A version can be locked as it is written, or later. `copy_object` never inherits the source's lock; pass the `ObjectLock*` parameters on the copy to lock it.

```python
from datetime import datetime, timedelta, timezone

until = datetime.now(timezone.utc) + timedelta(days=30)
version_id = s3.put_object(
    Bucket="my-bucket",
    Key="report.pdf",
    Body=data,
    ObjectLockMode="GOVERNANCE",
    ObjectLockRetainUntilDate=until,
)["VersionId"]

# Extend it (same mode, later date): no bypass needed
s3.put_object_retention(
    Bucket="my-bucket",
    Key="report.pdf",
    VersionId=version_id,
    Retention={"Mode": "GOVERNANCE", "RetainUntilDate": until + timedelta(days=30)},
)

# Shorten a GOVERNANCE retention: needs the bypass
s3.put_object_retention(
    Bucket="my-bucket",
    Key="report.pdf",
    VersionId=version_id,
    Retention={"Mode": "GOVERNANCE", "RetainUntilDate": until - timedelta(days=20)},
    BypassGovernanceRetention=True,
)

s3.put_object_legal_hold(
    Bucket="my-bucket", Key="report.pdf", VersionId=version_id, LegalHold={"Status": "ON"}
)
```

Without `VersionId` these act on the current version. Locks belong to versions, so pass the version you mean.

## Read a version's lock

```python
from tigris_boto3_ext import get_object_lock

get_object_lock(s3, "my-bucket", "report.pdf", version_id=version_id)
# {'mode': 'GOVERNANCE', 'retain_until': datetime(2027, 1, 20, ..., tzinfo=timezone.utc), 'legal_hold': True}

get_object_lock(s3, "my-bucket", "unlocked.txt")
# {'mode': None, 'retain_until': None, 'legal_hold': False}
```

`get_object_lock` makes one `head_object` request. The raw per-field calls answer differently for a version without a lock: `get_object_retention` raises `NoSuchObjectLockConfiguration`; `get_object_legal_hold` returns `OFF` on Tigris but raises the same error on S3. In the `head_object` response, Tigris sends the legal hold as `OFF` and S3 leaves it out; both read as `False` here. A `retain_until` in the past no longer protects the version; the result describes the lock, not whether a delete will succeed. S3 also leaves the lock headers out when the caller lacks `s3:GetObjectRetention` or `s3:GetObjectLegalHold`, so without those permissions a locked version reads as unlocked.

## Delete a locked version

A versioned delete of a protected version fails with `AccessDenied` (403), the same code as missing permissions. With a `GOVERNANCE` retention and no legal hold, a caller with `s3:BypassGovernanceRetention` can delete it:

```python
s3.delete_object(
    Bucket="my-bucket", Key="report.pdf", VersionId=version_id, BypassGovernanceRetention=True
)
```

Turn a legal hold off first with `put_object_legal_hold(..., LegalHold={"Status": "OFF"})`; the bypass does not lift it.

## Deleting the bucket

A bucket with Object Lock refuses deletion, `force_delete_bucket` included, with `BucketNotEmpty` (409) until every version and delete marker is gone. List them with `list_object_versions`, turn legal holds off, delete each with its `VersionId` (and the bypass for `GOVERNANCE` retention), then delete the bucket. For about two seconds after the last version is deleted the bucket still refuses, so retry. A bucket holding a `COMPLIANCE` version cannot be deleted until that retention ends.

## Headers

| Operation | Field | Meaning |
|---|---|---|
| `CreateBucket` | `x-amz-bucket-object-lock-enabled: true` (`ObjectLockEnabledForBucket=True`) | Create with Object Lock; also enables snapshots |
| `PutObjectLockConfiguration` | `ObjectLockEnabled`, `Rule.DefaultRetention` (`Mode`, `Days` or `Years`) | Replaces the whole configuration |
| `PutObject`, `CopyObject` | `x-amz-object-lock-mode`, `x-amz-object-lock-retain-until-date`, `x-amz-object-lock-legal-hold` | Lock the new version |
| `PutObjectRetention`, `DeleteObject` | `x-amz-bypass-governance-retention: true` | Shorten or delete under `GOVERNANCE` |
| `HeadObject` response | `x-amz-object-lock-mode`, `x-amz-object-lock-retain-until-date`, `x-amz-object-lock-legal-hold` | Read by `get_object_lock` |

## See also

- [Snapshots](snapshots.md): Object Lock requires them.
- [Bucket settings](settings.md): `update_bucket(snapshot_enabled=True)` before enabling the lock on an existing bucket.
- [Force delete](force-delete.md): refused on an Object Lock bucket that still holds versions.
