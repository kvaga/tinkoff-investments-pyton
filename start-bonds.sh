export REQUESTS_CA_BUNDLE="$HOME/projects/certs/moex_certs.pem"
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$HOME/projects/certs/moex_certs.pem"
source $HOME/projects/creds/tinvest-credentials.sh
source venv/bin/activate
python3.12 tbonds.py
