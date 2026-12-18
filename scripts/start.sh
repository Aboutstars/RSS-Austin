#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
command -v mvn >/dev/null || { echo "Install Maven 3.9+ and JDK 17+." >&2; exit 1; }
command -v npm >/dev/null || { echo "Install Node.js 22.12+." >&2; exit 1; }
if [ "${1:-}" = "--xxl" ]; then
  test -f .env || { echo "Create .env from .env.example before using --xxl." >&2; exit 1; }
  # dotenv files are data; do not execute them as shell scripts.
  while IFS='=' read -r key val; do
    [[ "$key" =~ ^[A-Z][A-Z0-9_]*$ ]] || continue
    export "$key=${val%$'\r'}"
  done <.env
  for key in MYSQL_ROOT_PASSWORD RSS_MYSQL_PASSWORD XXL_DB_PASSWORD XXL_ADMIN_PASSWORD XXL_ACCESS_TOKEN; do
    val="${!key:-}"; [[ "$val" != CHANGE_ME* && "$val" =~ ^[A-Za-z0-9_-]{12,}$ ]] || { echo "Set a local value for $key (12+ letters/digits/_/-)." >&2; exit 1; }
  done
  export XXL_JOB_ENABLED=true
  export XXL_ADMIN_ADDRESSES="http://127.0.0.1:${XXL_ADMIN_HOST_PORT:-18080}/xxl-job-admin"
  export XXL_EXECUTOR_ADDRESS="${XXL_EXECUTOR_ADDRESS:-http://host.docker.internal:9999/}"
  export RSS_DB_URL="jdbc:mysql://127.0.0.1:${MYSQL_HOST_PORT:-13306}/rss_austin?serverTimezone=Asia/Shanghai"
  export RSS_DB_USER="${RSS_MYSQL_USER:-rss_austin}" RSS_DB_PASSWORD="${RSS_MYSQL_PASSWORD:?set it in .env}"
  docker compose up -d --wait
fi
(cd frontend && npm ci && npm run build)
mvn -B -DskipTests package
exec java -jar austin-web/target/austin-web-0.0.1-SNAPSHOT.jar
