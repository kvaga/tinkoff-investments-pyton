from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs
from urllib.parse import quote
from lib.httplib import http_get_json, http_get, http_get2
# http_get_via_chromium_browser
import os
import re
import traceback
import sys

pattern = re.compile(r"\$?(?:SU|RU)[0-9A-Z]{10}")

class GetHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed_url = urlparse(self.path)
        # 2. Получаем словарь параметров: {'param': ['value']}
        params = parse_qs(parsed_url.query)
        bonds_url = params.get("url", [None])[0]
        response_array=[]
        response=""
        try:
            # data=http_get_via_chromium_browser(bonds_url) #, verify=os.environ['REQUESTS_CA_BUNDLE']
            data=http_get2(bonds_url, verify=os.environ['REQUESTS_CA_BUNDLE'])
            
            # secids = list(dict.fromkeys(m.group(0).lstrip("$") for m in pattern.finditer(data)))
            # response="\n".join(secids)

            # print("LEN:", len(data))
            # print("HAS SU:", "SU" in data)
            # print(data[:1000])
            for m in pattern.finditer(data):
                response_array.append(m[0])
            response_array = list(set(response_array))
            response="\n".join(response_array)
        except Exception as e:
            response=traceback.format_exc()
        print(response)
        self.send_response(200)
        self.end_headers()
        self.wfile.write(f"{response}".encode())

port=int(sys.argv[1])
print("Port Listening: {}".format(port))
HTTPServer(("0.0.0.0", port), GetHandler).serve_forever()
