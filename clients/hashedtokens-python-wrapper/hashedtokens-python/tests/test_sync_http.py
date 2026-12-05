import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from io import BytesIO

from hashedtokens.sync_http import HTTPRequestTimeout, request_json


class FakeResponse:
    status = 200
    reason = "OK"
    headers = {"Content-Type": "application/json"}

    def __init__(self, body=b'{"ok":true}'):
        self._body = BytesIO(body)
        self.closed = False

    def read(self):
        return self._body.read()

    def close(self):
        self.closed = True


class BlockingHTTPTests(unittest.TestCase):
    @patch("hashedtokens.sync_http.urlopen")
    def test_sends_json_request_and_returns_parsed_response(self, urlopen_mock):
        fake_response = FakeResponse()
        urlopen_mock.return_value = fake_response

        result = request_json(
            "http://edms.test/api",
            "POST",
            {"ops": "test_and_insert"},
            timeout=3,
        )

        sent_request = urlopen_mock.call_args.args[0]
        self.assertEqual(sent_request.method, "POST")
        self.assertEqual(sent_request.get_header("Content-type"), "application/json")
        self.assertEqual(sent_request.data, b'{"ops":"test_and_insert"}')
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.json(), {"ok": True})
        self.assertTrue(fake_response.closed)

    @patch("hashedtokens.sync_http.urlopen")
    def test_http_error_response_is_returned_for_contract_handling(self, urlopen_mock):
        urlopen_mock.side_effect = HTTPError(
            "http://edms.test/api",
            400,
            "Bad Request",
            {"Content-Type": "application/json"},
            BytesIO(b'{"ok":false}'),
        )

        result = request_json("http://edms.test/api", "POST", {}, timeout=3)

        self.assertEqual(result.status_code, 400)
        self.assertEqual(result.json(), {"ok": False})

    @patch("hashedtokens.sync_http.urlopen", side_effect=TimeoutError)
    def test_transport_timeout_is_reported(self, _urlopen_mock):
        with self.assertRaises(HTTPRequestTimeout):
            request_json("http://edms.test/api", "GET", timeout=0.1)


if __name__ == "__main__":
    unittest.main()
