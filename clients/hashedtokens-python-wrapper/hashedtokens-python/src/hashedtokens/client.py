from __future__ import annotations

import json
import math
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import urlencode, urlsplit, urlunsplit

from .sync_http import HTTPClientError, HTTPRequestTimeout, HTTPResponse, request_json


_STATUS_NAMES = {
    0: "OK",
    -1: "UNKNOWN",
    100: "INVALID_REQUEST",
    101: "MISSING_PARAM",
    102: "UNKNOWN_OP",
    103: "INVALID_PARAM",
    104: "DUPLICATE_QP",
    105: "TEST_FAILED",
    106: "TEST_TIMED_OUT",
    107: "COMPUTE_UNAVAILABLE",
    108: "COMPUTE_STALLED",
    109: "INTERNAL_ERROR",
}
_METHODS = {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
_DEFAULT_EDMS_URL = "http://localhost:3000"
_COLLECTIONS_ROUTE = "/hashedtokens/edms/api/collections/"
_HISTORY_ROUTE = "/hashedtokens/edms/api/history/"
_SENSITIVE_HEADERS = {
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "api-key",
    "x-auth-token",
    "x-access-token",
}


class WrapperError(Exception):
    """Base error for a complete blocking wrapper transaction."""


class TransactionTimeout(WrapperError):
    """EDMS did not return a response before the configured timeout."""

    def __init__(self, message: str, transaction_id: str | None = None):
        super().__init__(message)
        self.transaction_id = transaction_id


class EDMSIntegrationError(WrapperError):
    """The EDMS server could not accept or finish the transaction."""

    def __init__(self, message: str, edms_response: HTTPResponse | None = None):
        super().__init__(message)
        self.edms_response = edms_response


class EDMSProtocolError(EDMSIntegrationError):
    """EDMS returned a response that does not match its API contract."""


@dataclass(frozen=True)
class TargetResponse:
    """The target API response returned by EDMS for a test operation."""

    status_code: int
    headers: dict[str, Any]
    body: Any
    elapsed_ms: int

    @property
    def text(self) -> str:
        if isinstance(self.body, str):
            return self.body
        return json.dumps(self.body, ensure_ascii=False)

    def json(self) -> Any:
        return self.body


@dataclass(frozen=True)
class RequestResult:
    """The optional target response and final EDMS result."""

    response_obj: TargetResponse | None
    ht_response: dict[str, Any]


def request(
    url: str,
    payload: Any = None,
    method: str = "GET",
    *,
    timeout: float = 15,
    headers: Mapping[str, str] | None = None,
    edms_url: str = _DEFAULT_EDMS_URL,
    collection: str = "demo",
    tags: list[str] | None = None,
    collection_tags: list[str] | None = None,
    annotation: str | None = None,
    collection_annotation: str | None = None,
    notes: str | None = None,
    endpoint_id: str | None = None,
    timeout_ms: int | None = None,
    return_response: bool = True,
    allow_sensitive_headers: bool = False,
) -> RequestResult:
    """Test an endpoint through EDMS and return its POST result.

    EDMS calls the target API, stores the result, and returns it. This wrapper
    never calls the target API directly.
    """
    _validate_inputs(
        url,
        payload,
        method,
        timeout,
        headers,
        collection,
        timeout_ms,
        tags,
        collection_tags,
        annotation,
        collection_annotation,
        notes,
        endpoint_id,
        allow_sensitive_headers,
    )
    method_name = method.upper()
    endpoint_url, request_body = _prepare_endpoint(url, payload, method_name)
    post_url = _edms_url(edms_url)

    edms_payload: dict[str, Any] = {
        "ops": "test_and_insert",
        "endpoint_str": endpoint_url,
        "method": method_name,
        "collection": collection,
        "request_body": request_body,
        "return_response": return_response,
    }
    if headers is not None:
        edms_payload["headers"] = dict(headers)
    if timeout_ms is not None:
        edms_payload["timeout_ms"] = timeout_ms
    for name, value in (
        ("tags", tags),
        ("collection_tags", collection_tags),
        ("annotation", annotation),
        ("collection_annotation", collection_annotation),
        ("notes", notes),
        ("endpoint_id", endpoint_id),
    ):
        if value is not None:
            edms_payload[name] = value

    result = _run_transaction(post_url, edms_payload, timeout)
    target_response = _target_response(result.get("response"))
    return RequestResult(target_response, result)


def test_history(
    url: str,
    payload: Any = None,
    method: str = "GET",
    *,
    timeout: float = 15,
    headers: Mapping[str, str] | None = None,
    edms_url: str = _DEFAULT_EDMS_URL,
    annotation: str | None = None,
    timeout_ms: int | None = None,
    allow_sensitive_headers: bool = False,
) -> RequestResult:
    """Test an endpoint through EDMS and save the result to History."""
    _validate_inputs(
        url,
        payload,
        method,
        timeout,
        headers,
        None,
        timeout_ms,
        None,
        None,
        annotation,
        None,
        None,
        None,
        allow_sensitive_headers,
    )
    method_name = method.upper()
    endpoint_url, request_body = _prepare_endpoint(url, payload, method_name)
    post_url = _edms_url(edms_url, _HISTORY_ROUTE)
    edms_payload: dict[str, Any] = {
        "ops": "test",
        "endpoint_str": endpoint_url,
        "method": method_name,
        "body": request_body,
    }
    if headers is not None:
        edms_payload["headers"] = dict(headers)
    if timeout_ms is not None:
        edms_payload["timeout_ms"] = timeout_ms
    if annotation is not None:
        edms_payload["annotation"] = annotation

    result = _run_transaction(post_url, edms_payload, timeout)
    target_response = _target_response(result.get("response"))
    return RequestResult(target_response, result)


def insert(
    endpoint_str: str,
    collection: str,
    request_body: Any,
    response_body: Any,
    method: str = "GET",
    *,
    timeout: float = 15,
    edms_url: str = _DEFAULT_EDMS_URL,
    request_headers: Mapping[str, str] | None = None,
    response_headers: Mapping[str, str] | None = None,
    annotation: str | None = None,
    collection_annotation: str | None = None,
    notes: str | None = None,
    tags: list[str] | None = None,
    collection_tags: list[str] | None = None,
    allow_sensitive_headers: bool = False,
) -> RequestResult:
    """Save a request and response to a collection without calling the endpoint."""
    _validate_inputs(
        endpoint_str,
        request_body,
        method,
        timeout,
        request_headers,
        collection,
        None,
        tags,
        collection_tags,
        annotation,
        collection_annotation,
        notes,
        None,
        allow_sensitive_headers,
    )
    _validate_header_mapping(
        response_headers, "response_headers", allow_sensitive_headers
    )
    try:
        json.dumps(response_body, allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise ValueError("response_body must be JSON serializable") from exc

    edms_payload: dict[str, Any] = {
        "ops": "insert",
        "endpoint_str": endpoint_str,
        "collection": collection,
        "request_body": request_body,
        "response_body": response_body,
        "method": method.upper(),
    }
    for name, value in (
        ("request_headers", request_headers),
        ("response_headers", response_headers),
        ("annotation", annotation),
        ("collection_annotation", collection_annotation),
        ("notes", notes),
        ("tags", tags),
        ("collection_tags", collection_tags),
    ):
        if value is not None:
            edms_payload[name] = dict(value) if name.endswith("_headers") else value

    post_url = _edms_url(edms_url)
    result = _run_transaction(post_url, edms_payload, timeout)
    return RequestResult(None, result)


def _run_transaction(
    post_url: str,
    edms_payload: dict[str, Any],
    timeout: float,
) -> dict[str, Any]:
    try:
        response = request_json(
            post_url,
            "POST",
            edms_payload,
            headers={"Content-Type": "application/json"},
            timeout=float(timeout),
        )
    except HTTPRequestTimeout as exc:
        raise TransactionTimeout("Timed out waiting for EDMS response") from exc
    except HTTPClientError as exc:
        raise EDMSIntegrationError("Could not get a response from EDMS") from exc

    result = _json_object(response, "EDMS response")
    if response.status_code >= 400:
        if result.get("ok") is False:
            return result
        raise EDMSProtocolError(
            "EDMS returned HTTP {}".format(response.status_code),
            response,
        )
    _validate_status(result.get("status"), response)
    return result


def _validate_inputs(
    url: str,
    payload: Any,
    method: str,
    timeout: float,
    headers: Mapping[str, str] | None,
    collection: str | None,
    timeout_ms: int | None,
    tags: list[str] | None,
    collection_tags: list[str] | None,
    annotation: str | None,
    collection_annotation: str | None,
    notes: str | None,
    endpoint_id: str | None,
    allow_sensitive_headers: bool,
) -> None:
    if not isinstance(url, str) or not url.strip():
        raise ValueError("url must be a non-empty string")
    if not isinstance(method, str) or method.upper() not in _METHODS:
        raise ValueError("method must be one of GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS")
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a positive number")
    if not math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be a positive number")
    if collection is not None and (not isinstance(collection, str) or not collection.strip()):
        raise ValueError("collection must be a non-empty string")
    if not isinstance(allow_sensitive_headers, bool):
        raise ValueError("allow_sensitive_headers must be a boolean")
    if headers is not None:
        if not isinstance(headers, Mapping) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in headers.items()
        ):
            raise ValueError("headers must map strings to strings")
        if not allow_sensitive_headers and any(
            name.lower() in _SENSITIVE_HEADERS for name in headers
        ):
            raise ValueError(
                "headers include sensitive values that EDMS may store; "
                "set allow_sensitive_headers=True only if permitted"
            )
    if timeout_ms is not None and (
        isinstance(timeout_ms, bool)
        or not isinstance(timeout_ms, int)
        or not 1 <= timeout_ms <= 120000
    ):
        raise ValueError("timeout_ms must be an integer from 1 to 120000")
    for tag_list in (tags, collection_tags):
        if tag_list is not None:
            if not isinstance(tag_list, list) or len(tag_list) > 100:
                raise ValueError("tag lists must contain at most 100 strings")
            if any(not isinstance(tag, str) or len(tag) > 100 for tag in tag_list):
                raise ValueError("tags must be strings no longer than 100 characters")
    try:
        json.dumps(
            {
                "payload": payload,
                "headers": headers,
                "tags": tags,
                "collection_tags": collection_tags,
                "annotation": annotation,
                "collection_annotation": collection_annotation,
                "notes": notes,
                "endpoint_id": endpoint_id,
            },
            allow_nan=False,
        )
    except (TypeError, ValueError) as exc:
        raise ValueError("payload must be JSON serializable") from exc


def _validate_header_mapping(
    headers: Mapping[str, str] | None,
    name: str,
    allow_sensitive_headers: bool,
) -> None:
    if headers is not None and (
        not isinstance(headers, Mapping)
        or any(not isinstance(key, str) or not isinstance(value, str) for key, value in headers.items())
    ):
        raise ValueError("{} must map strings to strings".format(name))
    if headers is not None and not allow_sensitive_headers and any(
        header.lower() in _SENSITIVE_HEADERS for header in headers
    ):
        raise ValueError(
            "{} include sensitive values that EDMS may store; "
            "set allow_sensitive_headers=True only if permitted".format(name)
        )


def _prepare_endpoint(url: str, payload: Any, method: str) -> tuple[str, Any]:
    if method != "GET" or payload is None:
        return url, {} if payload is None else payload
    if not isinstance(payload, Mapping):
        raise ValueError("GET payload must be a mapping of query parameters")
    parsed = urlsplit(url)
    extra_query = urlencode(payload, doseq=True)
    query = "&".join(part for part in (parsed.query, extra_query) if part)
    endpoint_url = urlunsplit(
        (parsed.scheme, parsed.netloc, parsed.path, query, parsed.fragment)
    )
    return endpoint_url, {}


def _edms_url(
    edms_url: str, api_route: str = _COLLECTIONS_ROUTE
) -> str:
    if not isinstance(edms_url, str) or not edms_url:
        raise ValueError("edms_url must be a non-empty HTTP base URL")
    try:
        parsed = urlsplit(edms_url)
        port = parsed.port
    except ValueError as exc:
        raise ValueError("edms_url has an invalid host or port") from exc
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("edms_url must be an absolute http:// or https:// URL")
    if parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment:
        raise ValueError("edms_url must not contain credentials, query, or fragment")
    if port == 0:
        raise ValueError("edms_url port must be between 1 and 65535")
    base_path = parsed.path.rstrip("/")
    origin = urlunsplit((parsed.scheme, parsed.netloc, "", "", ""))
    return origin + base_path + api_route


def _target_response(value: Any) -> TargetResponse | None:
    if value is None:
        return None
    if not isinstance(value, dict):
        raise EDMSProtocolError("EDMS target response was not an object")
    status = value.get("status")
    headers = value.get("headers")
    elapsed_ms = value.get("time_ms")
    if isinstance(status, bool) or not isinstance(status, int):
        raise EDMSProtocolError("EDMS target response has an invalid HTTP status")
    if not isinstance(headers, dict):
        raise EDMSProtocolError("EDMS target response has invalid headers")
    if isinstance(elapsed_ms, bool) or not isinstance(elapsed_ms, (int, float)):
        raise EDMSProtocolError("EDMS target response has invalid timing")
    return TargetResponse(status, headers, value.get("body"), int(elapsed_ms))


def _json_object(response: HTTPResponse, context: str) -> dict[str, Any]:
    try:
        value = response.json()
    except (ValueError, UnicodeError) as exc:
        raise EDMSProtocolError("{} was not valid JSON".format(context), response) from exc
    if not isinstance(value, dict):
        raise EDMSProtocolError("{} was not a JSON object".format(context), response)
    return value


def _validate_status(status: Any, response: HTTPResponse) -> None:
    if not isinstance(status, dict):
        raise EDMSProtocolError("EDMS result has no status object", response)
    code = status.get("code")
    if isinstance(code, bool) or not isinstance(code, int) or code not in _STATUS_NAMES:
        raise EDMSProtocolError("EDMS result has an unknown status code", response)
    if status.get("name") != _STATUS_NAMES[code] or not isinstance(status.get("message"), str):
        raise EDMSProtocolError("EDMS result status is malformed", response)


