#!/usr/bin/env bash
set -euo pipefail
umask 077
: "${HOOKFLOW_BACKUP_DIR:?configure external backup directory}"
: "${HOOKFLOW_BACKUP_MOUNT:?configure external mount point}"
mountpoint -q -- "$HOOKFLOW_BACKUP_MOUNT" || { echo 'Backup mount unavailable' >&2; exit 1; }
root=$(realpath -e -- "$HOOKFLOW_BACKUP_MOUNT")
dest=$(realpath -e -- "$HOOKFLOW_BACKUP_DIR")
[[ "$root" != / && "$dest" == "$root/"* ]] || { echo 'Backup directory must be below external mount' >&2; exit 1; }
keep=${HOOKFLOW_BACKUP_KEEP:-14}
exec /usr/bin/python3 /usr/local/lib/hookflow/backup.py backup "${HOOKFLOW_BACKUP_DATABASE:-/var/lib/hookflow/hookflow.db}" "$dest/hookflow-$(date -u +%Y%m%dT%H%M%SZ).db" --keep "$keep"
