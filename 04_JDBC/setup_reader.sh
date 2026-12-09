#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
umask 077
mkdir -p "$HOME/.config/air_quality"
SECRET="$HOME/.config/air_quality/jdbc_password"
if [[ ! -s "$SECRET" ]]; then
    openssl rand -hex 24 > "$SECRET"
fi
chmod 600 "$SECRET"
AQ_JDBC_PASSWORD=$(cat "$SECRET")
[[ "$AQ_JDBC_PASSWORD" =~ ^[a-f0-9]{48}$ ]] || { echo 'Invalid local password file'; exit 1; }
sudo mysql <<SQL
CREATE USER IF NOT EXISTS 'tv2_jdbc_reader'@'127.0.0.1' IDENTIFIED BY '$AQ_JDBC_PASSWORD';
ALTER USER 'tv2_jdbc_reader'@'127.0.0.1' IDENTIFIED BY '$AQ_JDBC_PASSWORD';
GRANT SELECT ON air_quality.* TO 'tv2_jdbc_reader'@'127.0.0.1';
SQL
unset AQ_JDBC_PASSWORD
echo "JDBC reader configured"
