from unittest import mock

import pytest
import requests

import tap_augment


def response(status_code, payload=None, headers=None):
    fake = requests.Response()
    fake.status_code = status_code
    fake.headers.update(headers or {})
    fake.url = "https://api.augmentcode.com/analytics/v0/credit-usage-by-user"
    fake.json = lambda: payload
    return fake


@pytest.fixture
def mock_get():
    with mock.patch.object(tap_augment.session, "get") as patched:
        yield patched


@pytest.fixture
def mock_sleep():
    with mock.patch("tap_augment.time.sleep") as patched:
        yield patched


def request_page():
    return tap_augment._request_analytics_page(
        stream_name=tap_augment.CREDIT_USAGE_BY_USER_STREAM,
        endpoint_path="/analytics/v0/credit-usage-by-user",
        api_key="key-1",
        params={"start_date": "2026-12-08", "end_date": "2026-12-08"},
    )


def test_rate_limited_request_is_retried(mock_get, mock_sleep):
    mock_get.side_effect = [response(429), response(200, {"records": []})]

    assert request_page() == {"records": []}
    assert mock_get.call_count == 2
    mock_sleep.assert_called_once_with(2)


def test_retry_after_header_sets_the_wait(mock_get, mock_sleep):
    mock_get.side_effect = [
        response(429, headers={"Retry-After": "7"}),
        response(200, {"records": []}),
    ]

    request_page()

    mock_sleep.assert_called_once_with(7.0)


def test_server_error_is_retried(mock_get, mock_sleep):
    mock_get.side_effect = [response(503), response(200, {"records": []})]

    assert request_page() == {"records": []}
    assert mock_get.call_count == 2


def test_rate_limit_raises_after_max_attempts(mock_get, mock_sleep):
    mock_get.return_value = response(429)

    with pytest.raises(requests.HTTPError):
        request_page()

    assert mock_get.call_count == tap_augment.MAX_REQUEST_ATTEMPTS
    assert mock_sleep.call_count == tap_augment.MAX_REQUEST_ATTEMPTS - 1


def test_other_client_errors_are_not_retried(mock_get, mock_sleep):
    mock_get.return_value = response(401)

    with pytest.raises(requests.HTTPError):
        request_page()

    assert mock_get.call_count == 1
    mock_sleep.assert_not_called()
