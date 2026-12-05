from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


class HTTPClientError(Exception):
    """Base error for the blocking standard-library HTTP client."""


class HTTPConnectionError(HTTPClientError):
    """The remote server could not be reached."""


class HTTPRequestTimeout(HTTPClientError):
    """A blocking HTTP request exceeded its timeout."""


@dataclass(frozen=True)
class HTTPResponse:
    status_code: int
    reason: str
    headers: dict[str, str]
    body: bytes

    @property
    def text(self) -> str:
        return self.body.decode("utf-8", errors="replace")

    def json(self) -> Any:
        return json.loads(self.text)


def request_json(
    url: str,
    method: str,
    payload: Any = None,
    *,
    headers: Mapping[str, str] | None = None,
    timeout: float,
) -> HTTPResponse:
    body = None
    request_headers = dict(headers or {})
    if payload is not None:
        try:
            body = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("payload must be JSON serializable") from exc
        request_headers.setdefault("Content-Type", "application/json")
    request_headers.setdefault("Accept", "application/json")
    request = Request(url, data=body, headers=request_headers, method=method.upper())

    try:
        response = urlopen(request, timeout=timeout)
    except HTTPError as exc:
        response = exc
    except TimeoutError as exc:
        raise HTTPRequestTimeout("HTTP request timed out") from exc
    except (URLError, OSError) as exc:
        if isinstance(getattr(exc, "reason", None), TimeoutError):
            raise HTTPRequestTimeout("HTTP request timed out") from exc
        raise HTTPConnectionError("Could not connect to the HTTP server") from exc

    try:
        return HTTPResponse(
            status_code=response.status,
            reason=response.reason or "",
            headers={key: value for key, value in response.headers.items()},
            body=response.read(),
        )
    except TimeoutError as exc:
        raise HTTPRequestTimeout("Timed out reading the HTTP response") from exc
    except OSError as exc:
        raise HTTPConnectionError("Failed while reading the HTTP response") from exc
    finally:
        response.close()
