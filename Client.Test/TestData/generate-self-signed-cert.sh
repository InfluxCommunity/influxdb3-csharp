#!/bin/bash
set -e

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"


CERTS_DIR="${CERTS_DIR:-${SCRIPT_DIR}}"


mkdir -p "$CERTS_DIR/ServerCerts" "$CERTS_DIR/ClientCerts"
CERTS_DIR="$(cd -- "$CERTS_DIR" && pwd)"

PKCS12_PASSWORD="password12"

echo "### Generate root CA key..."
openssl genrsa -out "$CERTS_DIR/ServerCerts/rootCA.key" 2048

echo "### Generate root CA certificate..."
openssl req -x509 -new -nodes -key "$CERTS_DIR/ServerCerts/rootCA.key" -sha256 -days 3650 -out "$CERTS_DIR/ServerCerts/rootCA.pem" -subj "/CN=MyTestRootCA"

echo "### Generate server key..."
openssl genrsa -out "$CERTS_DIR/ServerCerts/server.key" 2048

echo "### Generate server certificate request..."
openssl req -new -nodes -newkey rsa:4096 \
  -keyout "$CERTS_DIR/ServerCerts/server.key" \
  -out "$CERTS_DIR/ServerCerts/server.csr" \
  -subj "/CN=localhost" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1" \
  -addext "extendedKeyUsage=serverAuth"

echo "### Sign the request with the root CA..."
openssl x509 -req -in "$CERTS_DIR/ServerCerts/server.csr" -CA "$CERTS_DIR/ServerCerts/rootCA.pem" -CAkey "$CERTS_DIR/ServerCerts/rootCA.key" -CAcreateserial -out "$CERTS_DIR/ServerCerts/server.pem" -days 365 -sha256 -copy_extensions copy

echo "### Add server certificates into an encrypted PKCS#12 file for WireMock..."
openssl pkcs12 -export -out "$CERTS_DIR/ServerCerts/server.p12" -inkey "$CERTS_DIR/ServerCerts/server.key" -in "$CERTS_DIR/ServerCerts/server.pem" -certfile "$CERTS_DIR/ServerCerts/rootCA.pem" -password pass:${PKCS12_PASSWORD}

echo
echo "### Print rootCA.pem..."
openssl x509 -in "$CERTS_DIR/ServerCerts/rootCA.pem" -text -noout

echo
echo "### Print server.pem..."
openssl x509 -in "$CERTS_DIR/ServerCerts/server.pem" -text -noout

echo "### Generate client root CA..."
openssl genrsa -out "$CERTS_DIR/ClientCerts/rootCA.key" 2048
openssl req -x509 -new -key "$CERTS_DIR/ClientCerts/rootCA.key" -sha256 -days 3650 \
  -out "$CERTS_DIR/ClientCerts/rootCA.pem" -subj "/CN=MyTestClientRootCA"

echo "### Generate client certificate and key..."
openssl req -new -nodes -newkey rsa:2048 \
  -keyout "$CERTS_DIR/ClientCerts/client.key" -out "$CERTS_DIR/ClientCerts/client.csr" \
  -subj "/CN=test-client/O=Development/C=US" \
  -addext "extendedKeyUsage=clientAuth"
openssl x509 -req -in "$CERTS_DIR/ClientCerts/client.csr" -CA "$CERTS_DIR/ClientCerts/rootCA.pem" \
  -CAkey "$CERTS_DIR/ClientCerts/rootCA.key" -CAcreateserial -out "$CERTS_DIR/ClientCerts/client.crt" \
  -days 365 -sha256 -copy_extensions copy

echo "### Add client certificate and key to PKCS#12..."
openssl pkcs12 -export -in "$CERTS_DIR/ClientCerts/client.crt" -inkey "$CERTS_DIR/ClientCerts/client.key" \
  -certfile "$CERTS_DIR/ClientCerts/rootCA.pem" -out "$CERTS_DIR/ClientCerts/client.p12" \
  -name "myalias" -password "pass:$PKCS12_PASSWORD"
rm "$CERTS_DIR/ClientCerts/client.csr" "$CERTS_DIR/ClientCerts/rootCA.srl"

## Check certificate on MacOS:
# security verify-cert -r rootCA.pem -c server.pem -p ssl -v

#echo
#echo "### Cleanup..."
#rm "$CERTS_DIR/ServerCerts/server.csr"
#rm "$CERTS_DIR/ServerCerts/rootCA.srl"
