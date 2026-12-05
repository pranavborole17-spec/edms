# HashedTokens Python wrapper

`hashedtokens` is a blocking Python client for the HashedTokens EDMS API. It
asks EDMS to test an endpoint, save the result to a collection, and returns
the result from that POST.

The wrapper does not call the target API itself. EDMS does that work through
its `test_and_insert` operation.

## Requirements and installation

- Python 3.10 or newer
- No third-party runtime dependencies

Install from this directory:

```powershell
python -m pip install -e .
```

## Usage

```python
import hashedtokens as ht

result = ht.request(
    "https://httpbin.org/get",
    {"page": 1},
    "GET",
    timeout=60,
    edms_url="http://127.0.0.1:3000",
    collection="python-wrapper-test",
    return_response=True,
)

print(result.response_obj.status_code)
print(result.response_obj.json())
print(result.ht_response["status"])
```

`request()` is a normal blocking function. It returns the result from EDMS's
POST, or raises an error/timeout. No `async`, `await`, or event loop is needed.

## Other EDMS operations

Use `test_history()` to call an endpoint and save its result to History:

```python
result = ht.test_history(
    "https://httpbin.org/post",
    {"name": "example"},
    "POST",
    headers={"Content-Type": "application/json"},
)
print(result.ht_response["target_status"])
```

Use `insert()` to save an existing request and response to a collection without
calling the endpoint:

```python
result = ht.insert(
    "https://api.example.com/login",
    "saved-examples",
    {"user": "alice"},
    {"token": "xyz"},
    "POST",
    request_headers={"Content-Type": "application/json"},
)
```

Both functions return the result from EDMS's POST as a `RequestResult`.
`insert()` has no target response to return, so `response_obj` is `None`.

## What happens

1. The wrapper sends one POST to EDMS:
   `POST /hashedtokens/edms/api/collections/` with `ops: "test_and_insert"`.
2. EDMS calls the target API, saves the request and response, and returns the
   final result in the POST response.
3. The wrapper returns the target response as `response_obj` and the EDMS
   result as `ht_response`.

The target API is called by EDMS, not by the wrapper. If the target API is
running on the host while EDMS is in Docker, use `host.docker.internal` in the
target URL instead of `localhost`.

## Supported methods and arguments

The wrapper supports `GET`, `POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, and
`OPTIONS`. A GET mapping payload is encoded into the URL query string. For
other methods, `payload` is sent to EDMS as `request_body`.

Common arguments:

- `timeout`: seconds allowed for the EDMS POST response
- `edms_url`: EDMS base URL; defaults to `http://localhost:3000`
- `collection`: collection name
- `headers`: headers EDMS should send to the target API
- `timeout_ms`: EDMS target-request timeout, separate from the wrapper timeout
- `tags`, `collection_tags`, `annotation`, `collection_annotation`, `notes`,
  and `endpoint_id`: optional EDMS metadata
- `return_response`: request the target API's response in the final result;
  defaults to `True`
- `allow_sensitive_headers`: explicitly permits sending sensitive headers to
  EDMS, which may store them; defaults to `False`

For example:

```python
result = ht.request(
    "https://httpbin.org/post",
    {"name": "example"},
    "POST",
    timeout=60,
    collection="python-wrapper-test",
    headers={"Content-Type": "application/json"},
    tags=["demo"],
)
```

## Results

`result.response_obj` is a `TargetResponse` containing `status_code`, `headers`,
`body`, `elapsed_ms`, `text`, and `json()`. It is `None` if EDMS did not return
a target response (for example, on an immediate EDMS validation error).

`result.ht_response` is EDMS's final result. Check:

```python
result.ht_response["status"]["code"]
```

- `0` means the test and save succeeded.
- `104` (`DUPLICATE_QP`) means EDMS found the same request already saved. It
  still returns the response when requested.
- `105` means EDMS could not reach the target.
- `106` means the target request timed out according to EDMS.
- `108` means EDMS did not receive a compute result in time.

A target API returning HTTP 404 is still a completed test; inspect
`result.response_obj.status_code` or EDMS's `target_status` to see it.

## Timeouts and errors

`timeout` applies to the EDMS POST response. `timeout_ms` is a separate EDMS
setting for the target request. If the POST times out, `TransactionTimeout` is
raised; it is not an EDMS status code.

Invalid inputs raise `ValueError`. EDMS communication and protocol failures
raise `EDMSIntegrationError` or `EDMSProtocolError`.

## Headers and sensitive data

The wrapper sends `headers` to EDMS, and EDMS uses those headers for the target
request. The EDMS API may store them with the saved test data. By default, the
wrapper rejects common credential headers such as `Authorization`, `Cookie`,
and `X-API-Key`. Set `allow_sensitive_headers=True` only if your EDMS storage
policy permits storing those values. The endpoint does not expose a separate
“send this header but do not store it” option.

## Testing

Run the blocking client tests:

```powershell
python -m unittest discover -s tests -v
```

The unit tests mock the EDMS HTTP responses. To test against a live EDMS
server, run `tests/live_test.py` after starting EDMS. The live test may return
104 when it submits a request that EDMS already has.

## Limitations

- EDMS must be running and able to reach the target API.
- The wrapper waits synchronously for the POST response, so the calling Python
  thread is occupied while EDMS handles the request.
