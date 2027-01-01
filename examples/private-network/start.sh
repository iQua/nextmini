#!/usr/bin/env bash
# Builds the network of the page "Your first private network": a controller, a relay, two machines of alice
# and one of bob. Run it in a copy of this folder, because it writes secret keys. A second run in the same
# folder keeps the certificates: machines that run already would not trust new ones.
set -euo pipefail
cd "$(dirname "$0")"

for name in control.lab relay.lab; do
  [ -e "$name.crt" ] && continue
  openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=$name" \
    -addext "subjectAltName=DNS:$name" -keyout "$name.key" -out "$name.crt" 2> openssl.log
done
chmod 600 ./*.key
pin=$(openssl x509 -in relay.lab.crt -outform der | openssl dgst -sha256 | sed 's/.* //')
cat > relays.json <<JSON
{"Regions": {"999": {"RegionID": 999, "RegionCode": "lab", "RegionName": "Lab", "Nodes": [{
  "Name": "999a", "RegionID": 999, "HostName": "relay.lab",
  "DERPPort": 443, "STUNPort": 3478, "CertName": "sha256-raw:$pin"}]}}}
JSON

docker compose up --build --detach --wait --wait-timeout 90

# The key goes from one container to the other and is never stored on this computer.
join() {
  docker compose exec -T controller controller tailnet-key --user "$2" |
    docker compose exec -T "$1" sh -c "umask 077; cat > /tmp/key"
  docker compose exec -T "$1" tailscale up --login-server=https://control.lab:8443 --auth-key=file:/tmp/key
  docker compose exec -T "$1" rm /tmp/key
  echo "$1 has joined as a machine of $2."
}
join laptop alice
join desktop alice
join bobs-laptop bob
