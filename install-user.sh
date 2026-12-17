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

function install(){
	download_certificates || { return 1; }
	pip_install google-api-python-client oauth2client gspread google-auth google-api-python-client || { return 2; }
	pip install t-tech-investments --index-url https://opensource.tbank.ru/api/v4/projects/238/packages/pypi/simple || { return 3;}
}
