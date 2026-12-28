function check_certificate_site_uses(){
    if [ -z $1 ]; then
        echo "$0 <site-domain>, ex. tbank.ru"
        return 1
    fi
    openssl s_client -showcerts -connect $1:443 </dev/null | grep CN
}
check_certificate_site_uses $@