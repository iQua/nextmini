#!/usr/bin/env bash
set -euo pipefail

install -d -m 700 /root/.ssh
install -m 600 /run/secrets/mpi_public /root/.ssh/authorized_keys
if [[ "$1" == 1 ]]; then
  install -m 600 /run/secrets/mpi_private /root/.ssh/id_ed25519
  # Each worker also has a fresh host key. Remember it only for this run.
  printf '%s\n' 'Host 10.0.0.*' '    StrictHostKeyChecking accept-new' > /root/.ssh/config
fi
mkdir -p /run/sshd
ssh-keygen -q -A
/usr/sbin/sshd -o AuthenticationMethods=publickey -o PermitRootLogin=prohibit-password
exec /var/nextmini/nextmini --node-id "$1" "ws://$2:3000"
