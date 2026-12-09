#!/usr/bin/env bash
set -euo pipefail

log() {
  printf '[entrypoint] %s\n' "$*"
}

export PATH="/usr/lib/postgresql/18/bin:${PATH}"

APP_USER="${APP_USER:-kikoerumanager}"
APP_DB="${APP_DB:-kikoerumanager}"
APP_PASSWORD="${POSTGRES_PASSWORD:-${APP_PASSWORD:-kikoerumanager}}"
PGDATA="${PGDATA:-/app/postgres/data}"
PGHOST_DIR="${PGHOST_DIR:-/app/postgres/run}"
PGPORT="${PGPORT:-5432}"
PGLOG="${PGLOG:-/app/postgres/postgresql.log}"
REDIS_HOST="${REDIS_HOST:-127.0.0.1}"
REDIS_PORT="${REDIS_PORT:-6379}"
REDIS_DIR="${REDIS_DIR:-/app/data/redis}"
REDIS_LOG="${REDIS_LOG:-/app/data/redis/redis.log}"

# 运行应用的 UID / GID / umask。
#
# 历史缺陷：容器以 root 运行，下载与解压产出的文件全部是 ``root:root`` 644/755，
# 而宿主的 SMB / 群晖用户（unraid 上是 ``nobody`` 99:100，群晖是 1000 段）只能读、
# 不能改名或删除，用户在文件管理器里操作直接报权限不足。
# docs/DOCKER.md 早就写了 ``PUID`` / ``PGID``，但代码里从未实现过——文档与行为不一致。
# 现在真正支持：设置 PUID/PGID 后应用进程降权到该身份运行，产出文件属主即宿主用户。
# 默认保持 0:0（root），不改变任何既有部署的行为。
APP_UID="${PUID:-0}"
APP_GID="${PGID:-0}"
# 默认 0002：让同组成员可写（多用户共享库存 / SMB 场景的关键位）。
APP_UMASK="${UMASK:-0002}"

mkdir -p "$PGDATA" "$PGHOST_DIR" "$REDIS_DIR" /app/data /app/config /input /temp /library /existing /processed
chown -R postgres:postgres "$(dirname "$PGDATA")" "$PGHOST_DIR"
chmod 700 "$PGHOST_DIR"

prepare_runtime_identity() {
  if [[ "$APP_UID" == "0" && "$APP_GID" == "0" ]]; then
    log "未设置 PUID/PGID，应用保持 root 运行（产出文件属主为 root）"
    return
  fi
  if [[ "$APP_UID" == "0" || "$APP_GID" == "0" ]]; then
    log "PUID/PGID 必须成对设置，当前为 PUID=${APP_UID} PGID=${APP_GID}，忽略降权"
    APP_UID=0
    APP_GID=0
    return
  fi

  log "应用进程将以 UID=${APP_UID} GID=${APP_GID} 运行，umask=${APP_UMASK}"

  # 复用已存在的组 / 用户，避免镜像里出现重复 gid/uid 造成属主显示成数字。
  if ! getent group "$APP_GID" >/dev/null 2>&1; then
    groupadd -g "$APP_GID" kikoerumanager 2>/dev/null || true
  fi
  if ! getent passwd "$APP_UID" >/dev/null 2>&1; then
    useradd -u "$APP_UID" -g "$APP_GID" -M -s /bin/bash kikoerumanager 2>/dev/null || true
  fi

  # 只有应用自己写的数据目录需要转属主；/app/postgres 必须保持 postgres 属主，
  # 否则内置 PostgreSQL 会因为数据目录属主被改而拒绝启动。
  chown -R "$APP_UID:$APP_GID" /app/data /app/config 2>/dev/null || true
}

finalize_runtime_ownership() {
  # 迁移与首次启动准备阶段以 root 运行，可能新建 config.yaml / 数据文件。
  #
  # 这些新文件的属主是 root 且 config.yaml 是 600，降权后的应用进程读不了自己
  # 刚写下的配置——全新部署（空挂载目录）必然踩到，已有部署因为文件早就在、
  # 且早已被前一次 prepare_runtime_identity 转过属主才看不出来。
  #
  # 所以在真正 exec 应用前再补一次转属主，覆盖前一轮之后新生成的文件。
  if [[ "$APP_UID" == "0" && "$APP_GID" == "0" ]]; then
    return
  fi
  chown -R "$APP_UID:$APP_GID" /app/data /app/config 2>/dev/null || true
}

run_as_app_identity() {
  if [[ "$APP_UID" == "0" && "$APP_GID" == "0" ]]; then
    exec "$@"
  fi
  # --clear-groups 而不是 --init-groups：后者要求该 uid 已存在于 /etc/passwd，
  # 而这里常用的是宿主的数值（unraid nobody=99:100、群晖 1000:1000 等），
  # 镜像里不一定有同名用户。--clear-groups 只按数值解析 gid，实测可用。
  exec setpriv \
    --reuid="$APP_UID" \
    --regid="$APP_GID" \
    --clear-groups \
    --inh-caps=-all \
    -- "$@"
}

run_as_postgres() {
  su -s /bin/bash postgres -c "$*"
}

init_postgres() {
  if [[ -s "$PGDATA/PG_VERSION" ]]; then
    return
  fi

  log "初始化内置 PostgreSQL 数据目录: $PGDATA"
  local pwfile
  pwfile="$(mktemp)"
  chmod 600 "$pwfile"
  printf '%s' "$APP_PASSWORD" > "$pwfile"
  chown postgres:postgres "$pwfile"
  run_as_postgres "initdb -D '$PGDATA' -U '$APP_USER' -A scram-sha-256 --pwfile='$pwfile' --encoding=UTF8 --locale=C"
  rm -f "$pwfile"

  cat >> "$PGDATA/postgresql.conf" <<EOF

listen_addresses = '127.0.0.1'
port = ${PGPORT}
unix_socket_directories = '${PGHOST_DIR}'
shared_preload_libraries = 'pg_stat_statements'
pg_stat_statements.track = all
pg_stat_statements.max = 10000
track_io_timing = on
shared_buffers = '256MB'
effective_cache_size = '1GB'
maintenance_work_mem = '128MB'
work_mem = '16MB'
max_wal_size = '1GB'
checkpoint_timeout = '15min'
checkpoint_completion_target = 0.9
random_page_cost = 1.1
effective_io_concurrency = 200
default_statistics_target = 200
log_min_duration_statement = 1000
EOF
}

start_postgres() {
  log "启动内置 PostgreSQL"
  run_as_postgres "pg_ctl -D '$PGDATA' -l '$PGLOG' -w start"
}

stop_postgres() {
  if [[ -s "$PGDATA/PG_VERSION" ]]; then
    run_as_postgres "pg_ctl -D '$PGDATA' -m fast -w stop" >/dev/null 2>&1 || true
  fi
}

start_redis() {
  if [[ -n "${KIKOERUMANAGER_REDIS_URL:-}" ]]; then
    log "检测到 KIKOERUMANAGER_REDIS_URL，使用外部 Redis"
    return
  fi
  log "启动内置 Redis: ${REDIS_HOST}:${REDIS_PORT}"
  redis-server \
    --daemonize yes \
    --bind "$REDIS_HOST" \
    --port "$REDIS_PORT" \
    --dir "$REDIS_DIR" \
    --appendonly yes \
    --protected-mode yes \
    --logfile "$REDIS_LOG"
  until redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" ping >/dev/null 2>&1; do
    sleep 1
  done
  export KIKOERUMANAGER_REDIS_URL="redis://${REDIS_HOST}:${REDIS_PORT}/0"
}

stop_redis() {
  if [[ -z "${KIKOERUMANAGER_REDIS_URL_WAS_SET:-}" && -n "${KIKOERUMANAGER_REDIS_URL:-}" ]]; then
    redis-cli -h "$REDIS_HOST" -p "$REDIS_PORT" shutdown >/dev/null 2>&1 || true
  fi
}

ensure_database() {
  export PGPASSWORD="$APP_PASSWORD"
  until pg_isready -h 127.0.0.1 -p "$PGPORT" -U "$APP_USER" >/dev/null 2>&1; do
    sleep 1
  done

  psql -h 127.0.0.1 -p "$PGPORT" -U "$APP_USER" -d postgres -v ON_ERROR_STOP=1 \
    -v app_db="$APP_DB" -v app_user="$APP_USER" <<'SQL'
SELECT format('CREATE DATABASE %I OWNER %I', :'app_db', :'app_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'app_db')\gexec
SQL

  psql -h 127.0.0.1 -p "$PGPORT" -U "$APP_USER" -d "$APP_DB" -v ON_ERROR_STOP=1 <<SQL
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;
SQL
  unset PGPASSWORD
}

run_database_migrations() {
  log "执行数据库迁移: alembic upgrade head"
  python -m alembic upgrade head
}

if [[ -z "${DATABASE_URL:-}" ]]; then
  prepare_runtime_identity
  init_postgres
  start_postgres
  ensure_database
  export DATABASE_URL="postgresql+psycopg://${APP_USER}:${APP_PASSWORD}@127.0.0.1:${PGPORT}/${APP_DB}?sslmode=disable"
  log "使用内置 PostgreSQL: 127.0.0.1:${PGPORT}/${APP_DB}"
else
  prepare_runtime_identity
  log "检测到 DATABASE_URL，使用外部 PostgreSQL"
fi

run_database_migrations

if [[ -n "${KIKOERUMANAGER_REDIS_URL:-}" ]]; then
  KIKOERUMANAGER_REDIS_URL_WAS_SET=1
fi
start_redis
trap 'stop_redis; stop_postgres' EXIT

if [[ "$#" -eq 0 ]]; then
  set -- python -m app.main
elif [[ "$#" -eq 1 && "$1" == *" "* ]]; then
  set -- bash -c "$1"
fi

# umask 必须在应用进程里生效：7zz / aria2 / 复制链路用它决定新建文件与目录的权限位。
# 默认 0002 = 组可写，配合 PUID/PGID 让同组（如 unraid 的 users）能直接改名 / 删除。
umask "$APP_UMASK"
# 迁移阶段（root）可能新建了 config.yaml / 数据目录，补一次转属主再降权。
finalize_runtime_ownership
run_as_app_identity "$@"
