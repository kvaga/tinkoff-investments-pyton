export REQUESTS_CA_BUNDLE="$HOME/projects/certs/moex_certs.pem"
echo "REQUESTS_CA_BUNDLE: $REQUESTS_CA_BUNDLE"
source venv/bin/activate
port=${1:-8080}
python3.12 web-server-bonds-search.py $port
