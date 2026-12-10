Certificates for `test_tls_offline.py`, valid until 2126:

- `ca.pem`: a certificate authority (CA).
- `server.pem`: a server certificate for `localhost`, signed by the CA.
- `nosan.pem`: a server certificate signed by the CA, with `localhost` only in the common name, without subject alternative names.

Each `.key` file is the private key of the certificate with the same name. They were made with:

```bash
openssl ecparam -name prime256v1 -genkey -noout -out ca.key
openssl req -x509 -new -key ca.key -sha256 -days 36500 -subj "/CN=Mosaico Test CA" \
  -addext "basicConstraints=critical,CA:TRUE" -out ca.pem

for name in server nosan; do
  openssl ecparam -name prime256v1 -genkey -noout -out $name.key
done
openssl req -new -key server.key -subj "/CN=localhost" |
  openssl x509 -req -CA ca.pem -CAkey ca.key -sha256 -days 36500 -out server.pem \
    -extfile <(printf "basicConstraints=CA:FALSE\nsubjectAltName=DNS:localhost")
openssl req -new -key nosan.key -subj "/CN=localhost" |
  openssl x509 -req -CA ca.pem -CAkey ca.key -sha256 -days 36500 -out nosan.pem \
    -extfile <(printf "basicConstraints=CA:FALSE")
```
