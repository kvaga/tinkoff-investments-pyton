#!/bin/bash

function pip_install(){
	for i in $@; do
		echo -n "Pip Installing [$i]..."
		pip install --upgrade "$i" 1>/dev/null || {
			echo "[ ERROR ]"
			return 1
		}
		echo "[ OK ]"
	done
}

function apt_install(){
	for i in "$@"; do
		echo -n "Apt Installing [$i]..."
		sudo apt-get install -y "$i" 1>/dev/null || {
			echo "[ ERROR ]"
			return 1
		}
		echo "[ OK ]"
	done
}

function download_certificates(){
	lib/download_Russian_certs.sh
}

function create_user(){
	username="invest"
	echo "Creating [$username] user"
	useradd -m $username && passwd $username
}

function install(){
	# download_certificates || { return 1; } 
	# sudo add-apt-repository -y ppa:deadsnakes/ppa || { return 4; }
	# sudo apt update >/dev/null || { return 2; }
	# sudo apt upgrade >/dev/null || { return 3; }
	# apt_install python3.12 python3.12-venv python3.12-dev software-properties-common python3-pip || { return 5; }
	# pip_install google-api-python-client oauth2client gspread google-auth google-api-python-client || { return 6; }
	pip install t-tech-investments --index-url https://opensource.tbank.ru/api/v4/projects/238/packages/pypi/simple || { return 7; }
	create_user
}
install
