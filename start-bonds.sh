export REQUESTS_CA_BUNDLE="$HOME/certs/moex_certs.pem"
export GRPC_DEFAULT_SSL_ROOTS_FILE_PATH="$HOME/certs/moex_certs.pem"
source ../../creds/tinvest-credentials..sh
python3.12 tbonds.py
