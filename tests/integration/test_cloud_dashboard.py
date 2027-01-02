"""Validate the self-contained cloud entrypoint."""

from deployment.validate_cloud import validate_pages


def test_cloud_dashboard():
    assert len(validate_pages()) == 6
