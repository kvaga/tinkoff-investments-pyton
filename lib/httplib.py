import requests


def http_get_json(url, verify=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    response = requests.get(url, headers=headers,verify=verify, timeout=15)
    response.raise_for_status()
    data = response.json()
    return data
