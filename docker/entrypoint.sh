#!/bin/sh
# 保证挂载卷 /data 对非 root 运行用户可写（命名卷首次挂载通常归 root）
set -eu
mkdir -p "$DATA_DIR"
if [ "$(id -u)" = "0" ]; then
  chown -R appuser:appuser "$DATA_DIR" 2>/dev/null || true
  # su -m 保留全部环境变量；显式 cd 到工作目录
  exec su -m appuser -c "cd /srv/app && exec $*"
fi
exec "$@"
