"""Unit tests for bucket Object Lock: read, enable, default retention."""

import pytest
from botocore.exceptions import ClientError

from tigris_boto3_ext import (
    enable_bucket_object_lock,
    get_bucket_object_lock,
    set_bucket_default_retention,
)


def _client_error(code, status=404):
    return ClientError(
        {
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        },
        "GetObjectLockConfiguration",
    )


def _config(rule=None):
    config = {"ObjectLockEnabled": "Enabled"}
    if rule is not None:
        config["Rule"] = {"DefaultRetention": rule}
    return {"ObjectLockConfiguration": config, "ResponseMetadata": {}}


NOT_FOUND = _client_error("ObjectLockConfigurationNotFoundError")


class TestGetBucketObjectLock:
    def test_bucket_without_object_lock(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.side_effect = NOT_FOUND

        assert get_bucket_object_lock(mock_s3_client, "plain") == {
            "enabled": False,
            "default_retention": None,
        }
        mock_s3_client.get_object_lock_configuration.assert_called_once_with(
            Bucket="plain"
        )

    def test_enabled_without_default(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.return_value = _config()

        assert get_bucket_object_lock(mock_s3_client, "locked") == {
            "enabled": True,
            "default_retention": None,
        }

    @pytest.mark.parametrize(
        ("rule", "expected"),
        [
            ({"Mode": "GOVERNANCE", "Days": 30}, {"mode": "GOVERNANCE", "days": 30}),
            ({"Mode": "COMPLIANCE", "Years": 2}, {"mode": "COMPLIANCE", "years": 2}),
        ],
    )
    def test_default_retention(self, mock_s3_client, rule, expected):
        mock_s3_client.get_object_lock_configuration.return_value = _config(rule)

        result = get_bucket_object_lock(mock_s3_client, "locked")

        assert result == {"enabled": True, "default_retention": expected}

    def test_other_errors_propagate(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.side_effect = _client_error(
            "NoSuchBucket"
        )

        with pytest.raises(ClientError, match="NoSuchBucket"):
            get_bucket_object_lock(mock_s3_client, "missing")

    def test_requires_bucket(self, mock_s3_client):
        with pytest.raises(ValueError, match="bucket_name is required"):
            get_bucket_object_lock(mock_s3_client, "")
        mock_s3_client.get_object_lock_configuration.assert_not_called()


class TestEnableBucketObjectLock:
    def test_enables_when_off(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.side_effect = NOT_FOUND

        result = enable_bucket_object_lock(mock_s3_client, "my-bucket")

        assert result == {"name": "my-bucket", "already_enabled": False}
        mock_s3_client.put_object_lock_configuration.assert_called_once_with(
            Bucket="my-bucket",
            ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"},
        )

    def test_leaves_an_enabled_bucket_alone(self, mock_s3_client):
        """Writing again would drop the default retention, so nothing is sent."""
        mock_s3_client.get_object_lock_configuration.return_value = _config(
            {"Mode": "GOVERNANCE", "Days": 30}
        )

        result = enable_bucket_object_lock(mock_s3_client, "my-bucket")

        assert result == {"name": "my-bucket", "already_enabled": True}
        mock_s3_client.put_object_lock_configuration.assert_not_called()

    def test_gateway_refusal_propagates(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.side_effect = NOT_FOUND
        mock_s3_client.put_object_lock_configuration.side_effect = _client_error(
            "InvalidBucketState", 409
        )

        with pytest.raises(ClientError, match="InvalidBucketState"):
            enable_bucket_object_lock(mock_s3_client, "no-snapshots")

    def test_requires_bucket(self, mock_s3_client):
        with pytest.raises(ValueError, match="bucket_name is required"):
            enable_bucket_object_lock(mock_s3_client, "")
        mock_s3_client.put_object_lock_configuration.assert_not_called()


class TestSetBucketDefaultRetention:
    @pytest.mark.parametrize(
        ("kwargs", "rule", "expected"),
        [
            (
                {"days": 30},
                {"Mode": "GOVERNANCE", "Days": 30},
                {"mode": "GOVERNANCE", "days": 30},
            ),
            (
                {"years": 100},
                {"Mode": "GOVERNANCE", "Years": 100},
                {"mode": "GOVERNANCE", "years": 100},
            ),
        ],
    )
    def test_sets_the_default(self, mock_s3_client, kwargs, rule, expected):
        mock_s3_client.get_object_lock_configuration.return_value = _config()

        result = set_bucket_default_retention(
            mock_s3_client, "my-bucket", "GOVERNANCE", **kwargs
        )

        assert result == {"name": "my-bucket", "default_retention": expected}
        mock_s3_client.put_object_lock_configuration.assert_called_once_with(
            Bucket="my-bucket",
            ObjectLockConfiguration={
                "ObjectLockEnabled": "Enabled",
                "Rule": {"DefaultRetention": rule},
            },
        )

    def test_none_removes_the_default(self, mock_s3_client):
        mock_s3_client.get_object_lock_configuration.return_value = _config(
            {"Mode": "GOVERNANCE", "Days": 30}
        )

        result = set_bucket_default_retention(mock_s3_client, "my-bucket", None)

        assert result == {"name": "my-bucket", "default_retention": None}
        mock_s3_client.put_object_lock_configuration.assert_called_once_with(
            Bucket="my-bucket",
            ObjectLockConfiguration={"ObjectLockEnabled": "Enabled"},
        )

    def test_round_trips_a_read_default(self, mock_s3_client):
        """The read shape can be passed back as keyword arguments."""
        mock_s3_client.get_object_lock_configuration.return_value = _config(
            {"Mode": "COMPLIANCE", "Years": 1}
        )
        current = get_bucket_object_lock(mock_s3_client, "a")["default_retention"]

        result = set_bucket_default_retention(mock_s3_client, "b", **current)

        assert result["default_retention"] == current

    @pytest.mark.parametrize("mode", ["GOVERNANCE", None])
    def test_refuses_a_bucket_without_object_lock(self, mock_s3_client, mode):
        """Writing a rule would enable the lock for good; refuse instead."""
        mock_s3_client.get_object_lock_configuration.side_effect = NOT_FOUND
        kwargs = {"days": 1} if mode else {}

        with pytest.raises(ValueError, match="Object Lock is not enabled"):
            set_bucket_default_retention(mock_s3_client, "plain", mode, **kwargs)

        mock_s3_client.put_object_lock_configuration.assert_not_called()

    @pytest.mark.parametrize(
        ("bucket", "mode", "kwargs", "error", "message"),
        [
            ("", "GOVERNANCE", {"days": 1}, ValueError, "bucket_name is required"),
            ("b", "governance", {"days": 1}, ValueError, "mode must be one of"),
            ("b", "LEGAL", {"days": 1}, ValueError, "mode must be one of"),
            ("b", "GOVERNANCE", {}, ValueError, "exactly one of days or years"),
            (
                "b",
                "GOVERNANCE",
                {"days": 1, "years": 1},
                ValueError,
                "exactly one of days or years",
            ),
            ("b", None, {"days": 1}, ValueError, "None alone"),
            ("b", "GOVERNANCE", {"days": 0}, ValueError, "between 1 and 36500"),
            ("b", "GOVERNANCE", {"days": 36501}, ValueError, "between 1 and 36500"),
            ("b", "GOVERNANCE", {"years": 0}, ValueError, "between 1 and 100"),
            ("b", "GOVERNANCE", {"years": 101}, ValueError, "between 1 and 100"),
            ("b", "GOVERNANCE", {"days": 1.5}, TypeError, "whole number"),
            ("b", "GOVERNANCE", {"days": "30"}, TypeError, "whole number"),
            ("b", "GOVERNANCE", {"years": True}, TypeError, "whole number"),
        ],
    )
    def test_rejects_bad_arguments(
        self, mock_s3_client, bucket, mode, kwargs, error, message
    ):
        with pytest.raises(error, match=message):
            set_bucket_default_retention(mock_s3_client, bucket, mode, **kwargs)

        mock_s3_client.get_object_lock_configuration.assert_not_called()
        mock_s3_client.put_object_lock_configuration.assert_not_called()
