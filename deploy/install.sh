#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $EUID -eq 0 ]] || { echo 'Run as root after building the binary'; exit 1; }
BIN=${1:-target/release/hookflow}
test -x "$BIN"
getent group hookflow >/dev/null || groupadd --system hookflow
id hookflow >/dev/null 2>&1 || useradd --system --gid hookflow --home-dir /var/lib/hookflow --shell /usr/sbin/nologin hookflow
install -d -m 0750 -o root -g hookflow /etc/hookflow
install -m 0755 "$BIN" /usr/local/bin/hookflow
if [[ ! -e /etc/hookflow/hookflow.toml ]]; then install -m 0640 -o root -g hookflow hookflow.example.toml /etc/hookflow/hookflow.toml; fi
if [[ ! -e /etc/hookflow/secrets.env ]]; then
  (umask 077; printf 'HOOKFLOW_ADMIN_TOKEN=%s\nHOOKFLOW_PERSONAL_SECRET=%s\n' "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" > /etc/hookflow/secrets.env)
fi
install -m 0644 deploy/hookflow.service /etc/systemd/system/hookflow.service
install -d -m 0755 /usr/local/lib/hookflow
install -m 0644 deploy/backup.py /usr/local/lib/hookflow/backup.py
install -m 0755 deploy/backup-scheduled.sh /usr/local/lib/hookflow/backup-scheduled.sh
install -m 0644 deploy/hookflow-backup.{service,timer} /etc/systemd/system/
if [[ ! -e /etc/hookflow/backup.env ]]; then install -m 0640 -o root -g hookflow deploy/backup.example.env /etc/hookflow/backup.env; fi
systemctl daemon-reload
printf '%s\n' 'Configure /etc/hookflow/hookflow.toml before running systemctl enable --now hookflow.'
