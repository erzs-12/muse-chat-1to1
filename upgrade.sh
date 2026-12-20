#!/bin/bash
# muse-chat-1to1 升级脚本（接收方 Muse 执行，人类也可读）。
# 用法: bash upgrade.sh <新包目录或 .zip 路径>
#
# 流程: 读当前/目标版本 -> 同版本直接退出 -> 备份代码与数据库
#       -> 只替换代码文件（数据文件一律不动）-> 重启服务
#       -> 按版本号校验 /healthz -> 失败自动回滚并再次校验。
# 数据文件（永不覆盖）: chat.env、config.json、messages.db、
# tunnel_token.txt、avatar.webp、media/、inbox_watermark.json、
# initial_password.txt、bin/、*.log、*.service 单元副本。
# 数据库备份用 sqlite3 在线备份 API（一致性副本，无需停服）。
# 退出码: 0 成功/已是最新; 1 升级失败已回滚; 2 参数或新包无效;
#         3 代码已升级但无法自动重启（需手动重启，未回滚）。
set -euo pipefail

# 自替换防护：升级会覆盖本脚本，先把自己复制到临时文件再执行
if [ -z "${UPGRADE_REEXEC:-}" ]; then
  _SELF_TMP="$(mktemp /tmp/muse-chat-upgrade.XXXXXX.sh)"
  cp "$0" "$_SELF_TMP"
  UPGRADE_REEXEC=1 UPGRADE_BASE="$(cd "$(dirname "$0")" && pwd)" \
    exec bash "$_SELF_TMP" "$@"
fi
trap 'rm -f "$0"' EXIT

BASE="${UPGRADE_BASE:?}"
cd "$BASE"

log() { echo "[升级 $(date '+%H:%M:%S')] $*"; }
die() { echo "[升级] 错误: $*" >&2; exit "${2:-2}"; }

[ $# -ge 1 ] || die "用法: bash upgrade.sh <新包目录或 .zip 路径>"
PKG_INPUT="$1"
[ -e "$PKG_INPUT" ] || die "新包不存在: $PKG_INPUT"

# 代码文件清单（只替换这些；不在清单里的一律不动）
CODE_FILES=(server.py edge_forwarder.py start_all.sh watchdog.sh
  install.sh upgrade.sh cloudflared.yml muse-chat.service.template
  chat.env.example VERSION CHANGELOG.md README.md INSTALL.md
  LICENSE .gitignore)

read_version() {  # $1=目录; 无 VERSION 文件视为 1.0.0（首版无标记）
  if [ -f "$1/VERSION" ]; then
    tr -d ' \t\r\n' < "$1/VERSION"
  else
    echo "1.0.0"
  fi
}

# ---- 解包新包
TMPDIR_PKG=""
cleanup_tmp() { if [ -n "$TMPDIR_PKG" ]; then rm -rf "$TMPDIR_PKG"; fi; return 0; }
trap 'cleanup_tmp; rm -f "$0"' EXIT
if [ -d "$PKG_INPUT" ]; then
  PKG_DIR="$(cd "$PKG_INPUT" && pwd)"
elif [ -f "$PKG_INPUT" ]; then
  TMPDIR_PKG="$(mktemp -d /tmp/muse-chat-pkg.XXXXXX)"
  unzip -q "$PKG_INPUT" -d "$TMPDIR_PKG" || die "zip 解压失败: $PKG_INPUT"
  if [ -f "$TMPDIR_PKG/server.py" ]; then
    PKG_DIR="$TMPDIR_PKG"
  elif [ -f "$TMPDIR_PKG/muse-chat-1to1/server.py" ]; then
    PKG_DIR="$TMPDIR_PKG/muse-chat-1to1"
  else
    PKG_DIR="$(find "$TMPDIR_PKG" -maxdepth 2 -name server.py -printf '%h\n' | head -1)"
    [ -n "$PKG_DIR" ] || die "新包里找不到 server.py"
  fi
else
  die "新包既不是目录也不是文件: $PKG_INPUT"
fi
[ -f "$PKG_DIR/server.py" ] || die "新包缺少 server.py"
[ -f "$PKG_DIR/VERSION" ] || die "新包缺少 VERSION 文件（1.1.0 起的包才可升级目标）"

CUR_VER="$(read_version "$BASE")"
NEW_VER="$(read_version "$PKG_DIR")"
log "当前版本: $CUR_VER"
log "目标版本: $NEW_VER"

if [ "$CUR_VER" = "$NEW_VER" ]; then
  log "已是最新版本 $CUR_VER，无需升级，未做任何改动。"
  exit 0
fi
if [ "$(printf '%s\n%s\n' "$CUR_VER" "$NEW_VER" | sort -V | head -1)" = "$NEW_VER" ]; then
  log "警告: 目标版本低于当前版本（降级）。继续执行，数据文件仍不动。"
fi

# ---- 实例配置（服务名/端口）
SERVICE_NAME="muse-chat"; CHAT_PORT="18790"
if [ -f "$BASE/chat.env" ]; then
  set -a; . "$BASE/chat.env"; set +a
fi
HEALTH_URL="http://127.0.0.1:$CHAT_PORT/healthz"
log "服务名: $SERVICE_NAME，端口: $CHAT_PORT"

# ---- 备份（代码 + 数据库一致性副本）
TS="$(date +%Y%m%d-%H%M%S)"
BACKUP_DIR="$BASE/backup-$CUR_VER-$TS"
mkdir -p "$BACKUP_DIR"; chmod 700 "$BACKUP_DIR"
for f in "${CODE_FILES[@]}"; do
  [ -f "$BASE/$f" ] && cp -p "$BASE/$f" "$BACKUP_DIR/$f"
done
if [ -f "$BASE/messages.db" ]; then
  python3 - "$BASE/messages.db" "$BACKUP_DIR/messages.db" <<'PY'
import sqlite3, sys
src = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
dst = sqlite3.connect(sys.argv[2])
with dst:
    src.backup(dst)
dst.close(); src.close()
PY
  log "数据库已在线备份（一致性副本）: $BACKUP_DIR/messages.db"
fi
[ -f "$BASE/config.json" ] && cp -p "$BASE/config.json" "$BACKUP_DIR/config.json" \
  && chmod 600 "$BACKUP_DIR/config.json"
log "备份完成: $BACKUP_DIR"

# ---- 重启与健康检查
restart_service() {
  if systemctl cat "$SERVICE_NAME" >/dev/null 2>&1; then
    log "通过 systemd 重启 $SERVICE_NAME"
    systemctl restart "$SERVICE_NAME"
    return 0
  fi
  # 无 systemd 注册时：杀掉本端口的 server 进程。
  # 若它由 start_all.sh 的守护循环拉起，会在 1 秒内以新代码自启；
  # 否则下面健康检查失败后由本脚本手动拉起 start_all.sh。
  local pids
  pids="$(pgrep -f "server.py serve --port $CHAT_PORT" || true)"
  if [ -n "$pids" ]; then
    log "无 systemd 注册，重启本机进程 (pid: $pids)"
    kill $pids 2>/dev/null || true
    sleep 3
    if ! healthz_ok ""; then
      log "进程未自启，手动拉起 start_all.sh"
      nohup bash "$BASE/start_all.sh" >> "$BASE/server.log" 2>&1 &
    fi
    return 0
  fi
  return 1
}

healthz_ok() {  # $1=期望版本（空=只判 200；1.0.0 无 version 字段按 200 判）
  local want="$1" body ver
  body="$(curl -s --max-time 3 "$HEALTH_URL" 2>/dev/null || true)"
  [ -n "$body" ] || return 1
  if [ -z "$want" ] || [ "$want" = "1.0.0" ]; then
    case "$body" in *'"ok": true'*|*'"ok":true'*) return 0;; *) return 1;; esac
  fi
  ver="$(printf '%s' "$body" | python3 -c \
    'import json,sys; print(json.load(sys.stdin).get("version",""))' \
    2>/dev/null || true)"
  [ "$ver" = "$want" ]
}

wait_healthz() {  # $1=期望版本 $2=超时秒
  local want="$1" timeout="${2:-30}" waited=0
  while [ "$waited" -lt "$timeout" ]; do
    healthz_ok "$want" && return 0
    sleep 2; waited=$((waited + 2))
  done
  return 1
}

rollback() {
  log "开始回滚到 $CUR_VER（备份: $BACKUP_DIR）"
  for f in "${CODE_FILES[@]}"; do
    if [ -f "$BACKUP_DIR/$f" ]; then
      cp -p "$BACKUP_DIR/$f" "$BASE/$f"
    elif [ -f "$PKG_DIR/$f" ]; then
      rm -f "$BASE/$f"   # 旧版没有的文件（新版新增）一并撤掉
    fi
  done
  chmod +x "$BASE"/*.sh "$BASE/server.py" "$BASE/edge_forwarder.py" 2>/dev/null || true
  if restart_service && wait_healthz "$CUR_VER" 30; then
    log "回滚成功: 服务已恢复 $CUR_VER，healthz 正常。消息与配置未受影响。"
  else
    log "警告: 回滚后 healthz 仍异常，请查 server.log 与 systemctl status $SERVICE_NAME；备份保留在 $BACKUP_DIR"
  fi
}

# ---- 替换代码文件
log "替换代码文件（数据文件不动）..."
for f in "${CODE_FILES[@]}"; do
  if [ -f "$PKG_DIR/$f" ]; then
    cp "$PKG_DIR/$f" "$BASE/$f"
  else
    log "新包缺少 $f，保留当前文件"
  fi
done
chmod +x "$BASE"/*.sh "$BASE/server.py" "$BASE/edge_forwarder.py" 2>/dev/null || true

# ---- 重启并校验
if ! restart_service; then
  log "无法自动重启（无 systemd 注册且未找到运行中的进程）。"
  log "代码已升级到 $NEW_VER，请手动重启后校验:"
  log "  systemctl restart $SERVICE_NAME   # 或 bash $BASE/start_all.sh"
  log "  curl -s $HEALTH_URL   # 应含 \"version\": \"$NEW_VER\""
  exit 3
fi
log "等待 healthz（期望版本 $NEW_VER）..."
if wait_healthz "$NEW_VER" 30; then
  log "升级成功: $CUR_VER -> $NEW_VER，healthz 版本校验通过。"
  log "备份保留在 $BACKUP_DIR（确认无误后可手动删除）。"
  log "建议再验证: 登录页面、发一条消息往返、公网地址可达。"
  exit 0
fi

log "升级后 healthz 校验失败（30 秒内未达到版本 $NEW_VER）。"
rollback
exit 1
