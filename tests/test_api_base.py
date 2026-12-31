import asyncio

import httpx
import pytest

from app.api.base import BaseAPIClient, ExternalServiceError


def _install_fake_client(monkeypatch, result=None, error=None):
    captured: dict[str, object] = {}

    class FakeAsyncClient:
        def __init__(self, *, timeout) -> None:
            captured["timeout"] = timeout

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args) -> bool:
            return False

        async def request(self, *, method, url, params=None, json=None, headers=None):
            captured.update(
                {
                    "method": method,
                    "url": url,
                    "params": params,
                    "json": json,
                    "headers": headers,
                }
            )
            if error is not None:
                raise error
            return result

    monkeypatch.setattr("app.api.base.httpx.AsyncClient", FakeAsyncClient)
    return captured


def test_request_wraps_http_error_and_truncates_body(monkeypatch) -> None:
    request = httpx.Request("GET", "http://service.invalid/broken")
    response = httpx.Response(500, text="x" * 700, request=request)
    captured = _install_fake_client(monkeypatch, result=response)
    client = BaseAPIClient("http://service.invalid", headers={"X-Test": "1"}, timeout=4.0)

    with pytest.raises(ExternalServiceError) as exc_info:
        asyncio.run(client._request("GET", "/broken", params={"page": 2}))

    message = str(exc_info.value)
    assert message == f"external returned HTTP 500: {'x' * 500}"
    assert captured["timeout"] == 4.0
    assert captured["url"] == "http://service.invalid/broken"
    assert captured["params"] == {"page": 2}
    assert captured["headers"]["X-Test"] == "1"


def test_request_wraps_connect_and_timeout_errors(monkeypatch) -> None:
    client = BaseAPIClient("http://service.invalid")
    for error, expected in (
        (httpx.ConnectError("connection refused"), "connection refused"),
        (httpx.ReadTimeout("timed out"), "timed out"),
    ):
        _install_fake_client(monkeypatch, error=error)
        with pytest.raises(ExternalServiceError) as exc_info:
            asyncio.run(client._request("GET", "/thing"))
        assert str(exc_info.value) == f"external request failed: {expected}"


def test_request_returns_empty_dict_for_empty_response_and_text_for_non_json(monkeypatch) -> None:
    empty = httpx.Response(204, request=httpx.Request("DELETE", "http://service.invalid/thing"))
    _install_fake_client(monkeypatch, result=empty)
    client = BaseAPIClient("http://service.invalid")
    assert asyncio.run(client._request("DELETE", "/thing")) == {}

    plain = httpx.Response(
        200,
        text="plain body",
        headers={"content-type": "text/plain"},
        request=httpx.Request("GET", "http://service.invalid/thing"),
    )
    _install_fake_client(monkeypatch, result=plain)
    assert asyncio.run(client._request("GET", "/thing")) == "plain body"
