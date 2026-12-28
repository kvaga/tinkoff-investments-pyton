import requests
import ssl
import urllib3
from urllib3.exceptions import InsecureRequestWarning, SSLError, MaxRetryError
urllib3.disable_warnings(InsecureRequestWarning)

def http_get_json(url, verify=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    response = requests.get(url, headers=headers,verify=verify, timeout=15)
    response.raise_for_status()
    data = response.json()
    return data

def http_get(url, verify=False):
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
    }
    response = requests.get(url, headers=headers,verify=verify, timeout=15)
    response.raise_for_status()
    return response.text


def http_get2(url, verify):
    headers={
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language": "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7"
    }
    if verify:
        ctx = ssl.create_default_context(cafile=verify)
        ctx.verify_flags &= ~ssl.VERIFY_X509_STRICT
        http = urllib3.PoolManager(ssl_context=ctx)
        try:
            resp = http.request("GET", url, headers=headers, timeout=15)
            return resp.data.decode("utf-8")
        except (SSLError, MaxRetryError):
            pass

    http_insecure = urllib3.PoolManager(cert_reqs="CERT_NONE")
    resp = http_insecure.request("GET", url, headers=headers, timeout=15)
    return resp.data.decode("utf-8")

# from playwright.sync_api import sync_playwright
# def http_get_via_chromium_browser(url):
#     with sync_playwright() as p:
#         browser = p.chromium.launch(headless=True)
#         context = browser.new_context(ignore_https_errors=True)
#         page = context.new_page()
#         page.goto(url, wait_until="networkidle", timeout=30000)
#         html = page.content()
#         browser.close()
#         return html
