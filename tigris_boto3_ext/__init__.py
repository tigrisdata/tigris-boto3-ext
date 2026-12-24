"""
Tigris boto3 Extensions - Extend boto3 S3 client with Tigris-specific features.

This library provides context managers, decorators, and helper functions to enable
Tigris-specific features like snapshots and bucket forking while maintaining full
boto3 compatibility.
"""

from ._transport import TigrisAPIError
from .buckets.create import TigrisBucketOptions, create_bucket, with_bucket_options
from .buckets.delete import (
    TigrisSoftDeleteEnabled,
    create_soft_delete_bucket,
    force_delete_bucket,
    list_deleted_buckets,
    restore_bucket,
    set_bucket_soft_delete,
    soft_delete_enabled,
)
from .buckets.forks import TigrisFork, create_fork, forked_from, list_forks
from .buckets.info import get_bucket_info, get_bucket_metadata, has_snapshot_enabled
from .buckets.listing import list_buckets
from .buckets.migration import set_bucket_migration
from .buckets.notifications import set_bucket_notifications
from .buckets.object_lock import (
    enable_bucket_object_lock,
    get_bucket_object_lock,
    set_bucket_default_retention,
)
from .buckets.settings import update_bucket
from .buckets.snapshots import (
    TigrisSnapshot,
    TigrisSnapshotEnabled,
    create_snapshot,
    create_snapshot_bucket,
    delete_snapshot,
    get_snapshot_version,
    list_snapshots,
    snapshot_enabled,
    with_snapshot,
)
from .buckets.stats import get_stats
from .iam.access_keys import (
    TigrisAccessKeyScope,
    create_access_key,
    with_access_key_scope,
)
from .objects.bundle import (
    BUNDLE_COMPRESSION_GZIP,
    BUNDLE_COMPRESSION_NONE,
    BUNDLE_COMPRESSION_ZSTD,
    BUNDLE_ON_ERROR_FAIL,
    BUNDLE_ON_ERROR_SKIP,
    MAX_BUNDLE_KEYS,
    BundleError,
    BundleResponse,
    bundle_objects,
)
from .objects.delete import (
    TigrisSoftDeleteView,
    list_deleted_object_versions,
    list_deleted_objects,
    purge_deleted_object,
    restore_deleted_object,
    with_soft_delete_view,
)
from .objects.migration import (
    TigrisListSource,
    is_object_migrated,
    list_objects_from_source,
    migrate_object,
    with_list_source,
)
from .objects.object_lock import get_object_lock
from .objects.presign import presign
from .objects.rename import TigrisRename, rename_object, with_rename
from .objects.restore import get_restore_info, restore_object
from .objects.snapshots import (
    get_object_from_snapshot,
    head_object_from_snapshot,
    list_objects_from_snapshot,
)

__version__ = "0.10.0"

__all__ = [
    # Bucket info
    "get_bucket_info",
    "get_bucket_metadata",
    "has_snapshot_enabled",
    # Errors from Tigris endpoints outside the S3 API
    "TigrisAPIError",
    # Bucket creation
    "TigrisBucketOptions",
    "with_bucket_options",
    "create_bucket",
    # Bucket deletion
    "TigrisSoftDeleteEnabled",
    "soft_delete_enabled",
    "create_soft_delete_bucket",
    "force_delete_bucket",
    "list_deleted_buckets",
    "restore_bucket",
    "set_bucket_soft_delete",
    # Bucket snapshots
    "TigrisSnapshotEnabled",
    "TigrisSnapshot",
    "snapshot_enabled",
    "with_snapshot",
    "create_snapshot_bucket",
    "create_snapshot",
    "get_snapshot_version",
    "list_snapshots",
    "delete_snapshot",
    # Bucket forks
    "TigrisFork",
    "forked_from",
    "create_fork",
    "list_forks",
    # Bucket listing
    "list_buckets",
    # Bucket settings
    "update_bucket",
    # Object notifications
    "set_bucket_notifications",
    # Object Lock
    "get_bucket_object_lock",
    "enable_bucket_object_lock",
    "set_bucket_default_retention",
    "get_object_lock",
    # Access key scope
    "TigrisAccessKeyScope",
    "with_access_key_scope",
    "create_access_key",
    # Archive restore
    "restore_object",
    "get_restore_info",
    # Presigned URLs
    "presign",
    # Migration
    "set_bucket_migration",
    "TigrisListSource",
    "with_list_source",
    "migrate_object",
    "is_object_migrated",
    "list_objects_from_source",
    # Storage stats
    "get_stats",
    # Object rename
    "TigrisRename",
    "with_rename",
    "rename_object",
    # Object snapshots
    "get_object_from_snapshot",
    "list_objects_from_snapshot",
    "head_object_from_snapshot",
    # Object deletion
    "TigrisSoftDeleteView",
    "with_soft_delete_view",
    "list_deleted_objects",
    "list_deleted_object_versions",
    "purge_deleted_object",
    "restore_deleted_object",
    # Bundle API
    "bundle_objects",
    "BundleError",
    "BundleResponse",
    "MAX_BUNDLE_KEYS",
    "BUNDLE_COMPRESSION_NONE",
    "BUNDLE_COMPRESSION_GZIP",
    "BUNDLE_COMPRESSION_ZSTD",
    "BUNDLE_ON_ERROR_SKIP",
    "BUNDLE_ON_ERROR_FAIL",
]
