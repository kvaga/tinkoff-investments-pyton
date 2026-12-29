#!/bin/bash
source lib/bashlib.sh
export REQUESTS_CA_BUNDLE="$HOME/projects/certs/moex_certs.pem"
log "REQUESTS_CA_BUNDLE: $REQUESTS_CA_BUNDLE"

#python3.12 -m venv venv
source venv/bin/activate
port=${1:-8080}

if row=$(netstat -anp | grep "$port" | grep LISTEN); then
	log_warn "Port [$port] is already in use by [$(echo \"$row\" | grep -v grep | awk '{print $6, $7}')] process"
else
	log "Starting web server on [$port] port"
	python3.12 web-server-bonds-search.py $port
fi

