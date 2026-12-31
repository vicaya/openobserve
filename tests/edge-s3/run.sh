#!/usr/bin/env bash
# Checks that no log is lost when the small server of edge-server/ keeps its records on S3, logs in
# there with tokens of OpenBao, and OpenBao and S3 go away for a while. Takes about two minutes.
# SERVER_BIN is a build with the feature s3. MINIO_BIN is MinIO, which checks the tokens like AWS.
# Needs docker, for OpenBao.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
bao=edge-s3-bao
# keys in the environment would be used instead of the token
unset "${!AWS_@}"
export no_proxy=127.0.0.1 NO_PROXY=127.0.0.1

cleanup() {
    status=$?
    trap - EXIT
    if [ $status != 0 ]; then tail -n 5 "$work"/*.log || true; fi
    kill -CONT "$minio" 2>/dev/null || true
    # shellcheck disable=SC2046
    kill $(jobs -p) 2>/dev/null || true
    docker unpause $bao >/dev/null 2>&1 || true
    docker rm -f $bao $bao-agent >/dev/null 2>&1 || true
    rm -rf "$work"
    exit $status
}
minio=""
trap cleanup EXIT

wait_for() { for ((i = 0; i < 100; i++)); do "$@" >/dev/null 2>&1 && return; sleep .2; done; echo "waited too long for: $*"; return 1; }
vault() { curl -sf -H "X-Vault-Token: root" "http://127.0.0.1:8200/v1/$1" "${@:2}"; }

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=test-ca \
    -addext keyUsage=critical,keyCertSign -keyout "$work/ca.key" -out "$work/ca.crt" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout "$work/private.key" -out "$work/csr" 2>/dev/null
openssl x509 -req -in "$work/csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -days 1 -out "$work/public.crt" \
    -extfile <(echo "subjectAltName=IP:127.0.0.1") 2>/dev/null

# OpenBao is the issuer: a token lasts 20 seconds, and its agent keeps a file with a fresh one
docker run -d --name $bao --network host --cap-add IPC_LOCK openbao/openbao:latest \
    server -dev -dev-root-token-id=root -dev-listen-address=127.0.0.1:8200 >/dev/null
wait_for vault sys/health
vault identity/oidc/config -d '{"issuer":"http://127.0.0.1:8200"}' >/dev/null
vault identity/oidc/key/edge -d '{"allowed_client_ids":["*"],"verification_ttl":"1h"}'
vault identity/oidc/role/edge -d '{"key":"edge","ttl":"20s","client_id":"sts.amazonaws.com"}'
vault sys/policies/acl/edge -d '{"policy":"path \"identity/oidc/token/edge\" { capabilities = [\"read\"] }"}'
vault sys/auth/approle -d '{"type":"approle"}'
vault auth/approle/role/device-1 -d '{"token_policies":"edge","token_type":"batch","token_ttl":"1h"}'
mkdir -p "$work/agent" "$work/certs"
json() { python3 -c "import json,sys; print(json.load(sys.stdin)['data']['$1'])"; }
vault auth/approle/role/device-1/role-id | json role_id >"$work/agent/role_id"
vault auth/approle/role/device-1/secret-id -X POST | json secret_id >"$work/agent/secret_id"
cat >"$work/agent/agent.hcl" <<'HCL'
vault { address = "http://127.0.0.1:8200" }
auto_auth {
  method "approle" {
    config = {
      role_id_file_path = "/agent/role_id"
      secret_id_file_path = "/agent/secret_id"
      remove_secret_id_file_after_reading = false
    }
  }
}
template_config { static_secret_render_interval = "8s" }
template {
  contents = "{{ with secret \"identity/oidc/token/edge\" }}{{ .Data.token }}{{ end }}"
  destination = "/agent/token"
  error_on_missing_key = true
}
HCL
chmod -R a+rwX "$work" && chmod a+rx "$work"
docker run -d --name $bao-agent --network host -v "$work/agent:/agent" openbao/openbao:latest \
    agent -config=/agent/agent.hcl >/dev/null
wait_for test -s "$work/agent/token"

cp "$work/public.crt" "$work/private.key" "$work/certs/"
MINIO_ROOT_USER=root MINIO_ROOT_PASSWORD=password1 \
    MINIO_IDENTITY_OPENID_CONFIG_URL=http://127.0.0.1:8200/v1/identity/oidc/.well-known/openid-configuration \
    MINIO_IDENTITY_OPENID_CLIENT_ID=sts.amazonaws.com MINIO_IDENTITY_OPENID_ROLE_POLICY=readwrite \
    "$MINIO_BIN" server --certs-dir "$work/certs" --address 127.0.0.1:9000 "$work/s3" >"$work/minio.log" 2>&1 &
minio=$!
wait_for curl -sf --cacert "$work/ca.crt" https://127.0.0.1:9000/minio/health/live
curl -sf --cacert "$work/ca.crt" --aws-sigv4 aws:amz:us-east-1:s3 --user root:password1 \
    -X PUT https://127.0.0.1:9000/edge
wait_for grep -q arn:minio "$work/minio.log"
role=$(grep -o 'arn:minio:iam:[^ ]*' "$work/minio.log" | head -1)

python3 "$here/check.py" sts "$work" 2>"$work/sts.log" &

start() {
    AWS_WEB_IDENTITY_TOKEN_FILE=$work/agent/token AWS_ROLE_ARN=$role AWS_REGION=us-east-1 \
        AWS_ENDPOINT_URL_STS=https://127.0.0.1:9443 AWS_ENDPOINT_URL=https://127.0.0.1:9000 \
        SSL_CERT_FILE=$work/ca.crt ZO_S3_URI=s3://edge/device-1 ZO_DATA_DIR=$work/$1 \
        ZO_ROOT_USER_EMAIL=u ZO_ROOT_USER_PASSWORD=p ZO_HTTP_ADDR=127.0.0.1 ZO_HTTP_PORT=5090 \
        ZO_EDGE_MEMORY_MB=1 ZO_MAX_FILE_RETENTION_TIME=3 ZO_EDGE_MAX_DISK_MB=8 \
        "$SERVER_BIN" >>"$work/server.log" 2>&1 &
    server=$!
    wait_for curl -sf http://127.0.0.1:5090/healthz
}
crash() { kill -9 $server; wait $server 2>/dev/null || true; }
uploads() { find "$work/s3/edge/device-1/logs" -path '*/data/*.lance' 2>/dev/null | sort | sha1sum; }
state() { echo "$1: $(python3 "$here/check.py" state "$work") $(du -sm "$work/data" | cut -f1) MB on the disk"; }
stays() {
    local before
    before=$(uploads)
    sleep "$1"
    [ "$before" = "$(uploads)" ] || { echo "uploads went on without a valid token"; exit 1; }
}

start data
python3 "$here/check.py" write "$work" &
writer=$!
sleep 12
state "with S3"
wait_for test -n "$(find "$work/s3/edge/device-1" -name '*.manifest')"

docker pause $bao >/dev/null
sleep 25 # the token and the keys expire
state "OpenBao away"
stays 5
crash
start data
stays 8
state "OpenBao away, after a crash"
docker unpause $bao >/dev/null
sleep 15
state "OpenBao back"

kill -STOP $minio
sleep 25
state "S3 away"
kill -CONT $minio
sleep 10
kill $writer
wait $writer 2>/dev/null || true
for ((i = 0; i < 60; i++)); do python3 "$here/check.py" all-uploaded "$work" && break; sleep 2; done
state "S3 back"
python3 "$here/check.py" check "$work"
crash
start new-disk
echo "a new device with an empty disk:"
python3 "$here/check.py" check "$work"
echo "$(grep -c AssumeRole "$work/sts.log") logins at S3"
echo PASS
