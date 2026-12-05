import hashedtokens as ht


result = ht.request(
    "https://httpbin.org/get",
    {"source": "wrapper-live-test"},
    "GET",
    timeout=60,
    collection="python-wrapper-live-test",
    return_response=True,
)

print("External API status:", result.response_obj.status_code if result.response_obj else None)
print("External API body:", result.response_obj.json() if result.response_obj else None)
print("EDMS result:", result.ht_response)