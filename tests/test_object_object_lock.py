"""Unit tests for reading an object version's Object Lock state."""

from datetime import datetime, timedelta, timezone

import pytest
from dateutil.tz import tzutc

from tigris_boto3_ext import get_object_lock


class TestGetObjectLock:
    def test_retention_and_hold(self, mock_s3_client):
        mock_s3_client.head_object.return_value = {
            "ObjectLockMode": "GOVERNANCE",
            "ObjectLockRetainUntilDate": datetime(2030, 1, 1, tzinfo=tzutc()),
            "ObjectLockLegalHoldStatus": "ON",
        }

        result = get_object_lock(mock_s3_client, "b", "report.pdf", version_id="v1")

        assert result == {
            "mode": "GOVERNANCE",
            "retain_until": datetime(2030, 1, 1, tzinfo=timezone.utc),
            "legal_hold": True,
        }
        assert result["retain_until"].tzinfo is timezone.utc
        mock_s3_client.head_object.assert_called_once_with(
            Bucket="b", Key="report.pdf", VersionId="v1"
        )

    @pytest.mark.parametrize(
        "response",
        [
            {"ObjectLockLegalHoldStatus": "OFF"},  # Tigris
            {},  # S3, or a bucket without Object Lock
        ],
    )
    def test_no_lock(self, mock_s3_client, response):
        mock_s3_client.head_object.return_value = response

        assert get_object_lock(mock_s3_client, "b", "k") == {
            "mode": None,
            "retain_until": None,
            "legal_hold": False,
        }
        mock_s3_client.head_object.assert_called_once_with(Bucket="b", Key="k")

    def test_converts_the_date_to_utc(self, mock_s3_client):
        plus_two = timezone(timedelta(hours=2))
        mock_s3_client.head_object.return_value = {
            "ObjectLockMode": "COMPLIANCE",
            "ObjectLockRetainUntilDate": datetime(2030, 1, 1, 2, tzinfo=plus_two),
        }

        result = get_object_lock(mock_s3_client, "b", "k")

        assert result["retain_until"] == datetime(2030, 1, 1, tzinfo=timezone.utc)
        assert result["retain_until"].tzinfo is timezone.utc

    @pytest.mark.parametrize(
        ("bucket", "key", "message"),
        [("", "k", "bucket_name is required"), ("b", "", "key is required")],
    )
    def test_rejects_bad_arguments(self, mock_s3_client, bucket, key, message):
        with pytest.raises(ValueError, match=message):
            get_object_lock(mock_s3_client, bucket, key)
        mock_s3_client.head_object.assert_not_called()
