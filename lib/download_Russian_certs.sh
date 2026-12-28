#/bin/bash
cert_folder="$HOME/certs"
cert_file="$cert_folder/moex_certs.pem"

if [ ! -f "$cert_file" ]; then
	mkdir -p $cert_folder
	root_cert=russian_trusted_root_ca_pem.crt
	sub_cert=russian_trusted_sub_ca_pem.crt
	curl -s -O https://gu-st.ru/content/lending/$root_cert && \
	curl -s -O https://gu-st.ru/content/lending/$sub_cert && \
	cat $root_cert > $cert_file && \
	echo "" >> $cert_file && \
	cat $sub_cert >> $cert_file && \
	cat /etc/ssl/certs/ca-certificates.crt >> $cert_file && \
	echo "Downloaded [$cert_file] certificate" && export REQUESTS_CA_BUNDLE="$cert_file"
	rm "$root_cert" "$sub_cert" > /dev/null
fi
echo "You should make [export REQUESTS_CA_BUNDLE=\"\$HOME/certs/moex_certs.pem\"]"

