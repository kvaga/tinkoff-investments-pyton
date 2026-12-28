export REQUESTS_CA_BUNDLE="$HOME/projects/certs/moex_certs.pem"
echo "REQUESTS_CA_BUNDLE: $REQUESTS_CA_BUNDLE"
source venv/bin/activate
python3.12 web-server-bonds-search.py
