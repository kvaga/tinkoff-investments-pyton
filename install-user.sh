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

function download_certificates(){
        lib/download_Russian_certs.sh
}

function install(){
	export REQUESTS_CA_BUNDLE="$HOME/certs/moex_certs.pem"
	download_certificates || { return 1; }
	#python3.12 -m venv venv || { return 2; }
	#source venv/bin/activate || { return 3; }
	pip_install pandas google-api-python-client oauth2client gspread google-auth || { return 4; }
	pip install t-tech-investments --index-url https://opensource.tbank.ru/api/v4/projects/238/packages/pypi/simple || { return 5;}
	#pip install t-tech-investments \
  	#-i https://mirror.yandex.ru/pypi/simple \
  	#--extra-index-url https://opensource.tbank.ru/api/v4/projects/238/packages/pypi/simple \
  	#--trusted-host mirror.yandex.ru \
  	#--trusted-host opensource.tbank.ru \
  	#--default-timeout=100
	
	# pip install playwright
	pip install -i https://tsinghua.edu.cn --default-timeout=100 playwright
	playwright install chromium


}
install
