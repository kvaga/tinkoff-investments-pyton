export REQUESTS_CA_BUNDLE="$HOME/projects/certs/moex_certs.pem"
echo "REQUESTS_CA_BUNDLE: $REQUESTS_CA_BUNDLE"
python3.12 -m venv venv
source venv/bin/activate
port=${1:-8080}
if row=$(ps -ef | grep -s $port | grep -v grep); then
	echo "Port [$port] is already in use by [$(echo \"$row\" | grep -v grep | awk '{print $2}')] process"
else
	python3.12 web-server-bonds-search.py $port
fi

