# Test certificates

Self-signed RSA keys in PKCS12 stores, valid for 100 years, password `changeit`. They exist only
for tests; never use them anywhere else.

| File             | Contents                                                        |
|------------------|-----------------------------------------------------------------|
| `server.p12`     | key `server`, CN=localhost, SAN `IP:127.0.0.1`, `DNS:localhost` |
| `other.p12`      | key `other`, CN=other.example, SAN `IP:10.9.9.9`, `DNS:other.example` |
| `untrusted.p12`  | key `untrusted`, same names as `server`, not in the trust store |
| `truststore.p12` | the certificates of `server` and `other`                        |

Generated with:

```sh
P=changeit
gen() { keytool -genkeypair -alias $1 -keyalg RSA -keysize 2048 -validity 36500 -dname "CN=$2" \
  -ext "SAN=$3" -keystore $1.p12 -storetype PKCS12 -storepass $P -keypass $P; }
gen server localhost "IP:127.0.0.1,DNS:localhost"
gen other other.example "IP:10.9.9.9,DNS:other.example"
gen untrusted localhost "IP:127.0.0.1,DNS:localhost"
for a in server other; do
  keytool -exportcert -alias $a -keystore $a.p12 -storepass $P -file $a.crt -rfc
  keytool -importcert -noprompt -alias $a -file $a.crt -keystore truststore.p12 \
    -storetype PKCS12 -storepass $P
done
rm *.crt
```
