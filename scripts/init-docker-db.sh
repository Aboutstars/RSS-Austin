#!/usr/bin/env bash
# Executed (sourced) inside MySQL's official image, on first database initialization.
# Limit characters before interpolation into SQL and shell arguments.
# On Windows bind mounts may present the script as executable. The entrypoint
# may then fork instead of sourcing it; use the same local socket in that case.
if ! declare -F docker_process_sql >/dev/null; then
  docker_process_sql() { MYSQL_PWD="${MYSQL_ROOT_PASSWORD:?}" mysql --protocol=socket --user=root "$@"; }
fi
rss_init_db() {
  local secret
  for secret in "$XXL_DB_PASSWORD" "$XXL_ADMIN_PASSWORD"; do
    case "$secret" in ''|CHANGE_ME*|*[!A-Za-z0-9_\-]*) echo "Set XXL database/Admin passwords using A-Z/a-z/0-9/_/-" >&2; return 1;; esac
    [ "${#secret}" -ge 12 ] || { echo "XXL passwords need at least 12 characters" >&2; return 1; }
  done
  # Never materialize the stock administrator password, even if setup is interrupted.
  sed '/^INSERT INTO `xxl_job_user`/d' /rss-init/xxl-job.sql | docker_process_sql
  docker_process_sql <<SQL
CREATE USER IF NOT EXISTS 'xxl_job'@'%' IDENTIFIED BY '${XXL_DB_PASSWORD}';
GRANT ALL PRIVILEGES ON xxl_job.* TO 'xxl_job'@'%';
DELETE FROM xxl_job.xxl_job_info WHERE id = 1 AND executor_handler = 'demoJobHandler';
UPDATE xxl_job.xxl_job_group SET app_name = 'rss-austin', title = 'RSS-Austin', address_type = 0, address_list = NULL, update_time = NOW() WHERE id = 1;
INSERT INTO xxl_job.xxl_job_user (username, password, role, permission) VALUES ('admin', MD5('${XXL_ADMIN_PASSWORD}'), 1, NULL);
SQL
}
rss_init_db
