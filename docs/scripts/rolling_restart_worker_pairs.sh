#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
config_file="$script_dir/rolling-restart.conf"
dry_run=false

usage() {
  cat <<'EOF'
用法：rolling_restart_worker_pairs.sh [--config 文件] [--dry-run]

配置 SERVERS 与 RESTART_PAIRS 后，全局串行重启每个 Worker + Triton 组。
EOF
}

while (($#)); do
  case "$1" in
    --config|-c)
      if (($# < 2)); then
        echo "--config 需要文件路径" >&2
        exit 2
      fi
      config_file="$2"
      shift 2
      ;;
    --dry-run)
      dry_run=true
      shift
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      echo "未知参数：$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ ! -r "$config_file" ]]; then
  echo "无法读取配置文件：$config_file" >&2
  exit 2
fi

# 配置文件由运行脚本的运维人员维护。
# shellcheck source=/dev/null
source "$config_file"

: "${SSH_USER:=root}"
: "${SSH_PORT:=22}"
: "${REMOTE_DIR:?配置中必须设置 REMOTE_DIR}"
: "${COMPOSE_BIN:=docker-compose}"
: "${TRITON_HEALTH_TIMEOUT:=600}"
: "${WORKER_READY_TIMEOUT:=120}"
: "${RESTART_COMPONENT:=both}"

if ! declare -p SERVERS >/dev/null 2>&1 || ((${#SERVERS[@]} == 0)); then
  echo "配置中必须提供非空 SERVERS 数组" >&2
  exit 2
fi
if ! declare -p RESTART_PAIRS >/dev/null 2>&1 || ((${#RESTART_PAIRS[@]} == 0)); then
  echo "配置中必须提供非空 RESTART_PAIRS 数组" >&2
  exit 2
fi
for pair in "${RESTART_PAIRS[@]}"; do
  if [[ ! "$pair" =~ ^[1-4]$ ]]; then
    echo "服务组编号必须是 1 到 4：$pair" >&2
    exit 2
  fi
done
case "$RESTART_COMPONENT" in
  worker|triton|both) ;;
  *)
    echo "RESTART_COMPONENT 必须是 worker、triton 或 both：$RESTART_COMPONENT" >&2
    exit 2
    ;;
esac

restart_pair() {
  local host="$1"
  local pair="$2"

  if "$dry_run"; then
    local action
    case "$RESTART_COMPONENT" in
      worker) action="nexusai-worker${pair} -> nexusai-worker${pair}" ;;
      triton) action="triton-server${pair}" ;;
      both) action="nexusai-worker${pair} -> triton-server${pair} -> nexusai-worker${pair}" ;;
    esac
    printf '[DRY-RUN] host=%s pair=%s component=%s: %s\n' \
      "$host" "$pair" "$RESTART_COMPONENT" "$action"
    return
  fi

  printf '开始滚动重启 host=%s pair=%s component=%s\n' \
    "$host" "$pair" "$RESTART_COMPONENT"
  ssh -p "$SSH_PORT" "${SSH_USER}@${host}" bash -s -- \
    "$REMOTE_DIR" "$COMPOSE_BIN" "$pair" \
    "$TRITON_HEALTH_TIMEOUT" "$WORKER_READY_TIMEOUT" \
    "$RESTART_COMPONENT" <<'REMOTE'
set -euo pipefail

remote_dir="$1"
compose_bin="$2"
pair="$3"
triton_timeout="$4"
worker_timeout="$5"
component="$6"

compose() {
  "$compose_bin" --env-file .env \
    -f docker-compose.yml \
    -f docker-compose.multihost.yml "$@"
}

wait_for() {
  local timeout="$1"
  local check="$2"
  local description="$3"
  local deadline=$((SECONDS + timeout))
  while ! eval "$check"; do
    if ((SECONDS >= deadline)); then
      echo "等待超时：$description" >&2
      return 1
    fi
    sleep 5
  done
}

cd "$remote_dir"
worker="nexusai-worker${pair}"
triton="triton-server${pair}"

stop_worker() {
  echo "停止 $worker，等待在途推理完成"
  compose stop "$worker"
}

start_worker() {
  echo "启动 $worker"
  compose up -d --no-deps --force-recreate "$worker"
  wait_for "$worker_timeout" \
    "docker exec '$worker' python -c \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/ready', timeout=3)\"" \
    "$worker ready"
}

restart_triton() {
  echo "重建 $triton"
  compose up -d --no-deps --force-recreate "$triton"
  wait_for "$triton_timeout" \
    "[[ \$(docker inspect -f '{{.State.Health.Status}}' '$triton') == healthy ]]" \
    "$triton healthy"
}

case "$component" in
  worker)
    stop_worker
    start_worker
    ;;
  triton)
    restart_triton
    ;;
  both)
    stop_worker
    restart_triton
    start_worker
    ;;
esac

echo "完成 component=$component pair=$pair"
REMOTE
}

for host in "${SERVERS[@]}"; do
  for pair in "${RESTART_PAIRS[@]}"; do
    restart_pair "$host" "$pair"
  done
done
