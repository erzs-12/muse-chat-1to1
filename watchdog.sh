#!/bin/bash
# muse-chat-1to1 看门狗：扛 VM 重启/更换。
# systemd 注册在 /etc（VM 更换会被清空），而本脚本、单元副本和全部服务
# 文件都在持久化 workspace 里。平台定时任务（cron）每几分钟跑一次本脚本，
# 在新 VM 上自动重装注册、启用、启动并验证健康。
# 输出 OK（健康无动作）/ RECOVERED（刚自动恢复）；退出码 1 = 仍不健康。
set -u
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[ -f "$BASE/chat.env" ] && set -a && . "$BASE/chat.env" && set +a
SERVICE_NAME="${SERVICE_NAME:-muse-chat}"
CHAT_PORT="${CHAT_PORT:-18790}"
UNIT_SRC="$BASE/$SERVICE_NAME.service"
UNIT_DST="/etc/systemd/system/$SERVICE_NAME.service"
LOG="$BASE/watchdog.log"
LOCAL_HEALTH="http://127.0.0.1:$CHAT_PORT/healthz"
PUBLIC_HEALTH=""
[ -n "${CHAT_PUBLIC_URL:-}" ] && PUBLIC_HEALTH="${CHAT_PUBLIC_URL%/}/healthz"

log() { echo "$(date -Is) $*" >> "$LOG"; }
healthy_local() { [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$LOCAL_HEALTH" 2>/dev/null)" = "200" ]; }
healthy_public() { [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 "$PUBLIC_HEALTH" 2>/dev/null)" = "200" ]; }

# 单元副本缺失时按模板现场生成（install.sh 也会生成，这里兜底）
if [ ! -f "$UNIT_SRC" ] && [ -f "$BASE/muse-chat.service.template" ]; then
  sed "s|__INSTALL_DIR__|$BASE|g" "$BASE/muse-chat.service.template" > "$UNIT_SRC"
fi

recovered=0

# 1. 注册：缺失或与副本不一致就重装
if ! cmp -s "$UNIT_SRC" "$UNIT_DST" 2>/dev/null; then
  log "unit missing or changed; installing from workspace copy"
  cp "$UNIT_SRC" "$UNIT_DST" && chmod 644 "$UNIT_DST" || { log "ERROR: cannot install unit"; exit 1; }
  systemctl daemon-reload || { log "ERROR: daemon-reload failed"; exit 1; }
  recovered=1
fi

# 2. 启用 + 运行
if ! systemctl is-enabled --quiet "$SERVICE_NAME" 2>/dev/null; then
  log "service not enabled; enabling"
  systemctl enable "$SERVICE_NAME" >/dev/null 2>&1 || { log "ERROR: enable failed"; exit 1; }
  recovered=1
fi
if ! systemctl is-active --quiet "$SERVICE_NAME" 2>/dev/null; then
  log "service not active; starting"
  systemctl start "$SERVICE_NAME" || { log "ERROR: start failed"; exit 1; }
  recovered=1
fi

# 3. 本地健康（给一次重启机会）
if ! healthy_local; then
  log "local healthz not 200; waiting 5s then rechecking"
  sleep 5
  if ! healthy_local; then
    log "still unhealthy; restarting service once"
    systemctl restart "$SERVICE_NAME" || { log "ERROR: restart failed"; exit 1; }
    recovered=1
    sleep 5
    healthy_local || { log "ERROR: local healthz still not 200 after restart"; exit 1; }
  fi
fi

# 4. 公网健康（隧道路径；新起的 cloudflared 注册边缘约需 30–60 秒，
#    最多等约 90 秒）。未配置 CHAT_PUBLIC_URL 时跳过。
if [ -n "$PUBLIC_HEALTH" ] && ! healthy_public; then
  ok=0
  for i in 1 2 3 4 5 6; do
    sleep 15
    if healthy_public; then ok=1; break; fi
  done
  [ "$ok" = "1" ] || { log "ERROR: public healthz not 200 after 90s grace (tunnel may still be registering)"; exit 1; }
fi

if [ "$recovered" = "1" ]; then
  log "RECOVERED: service re-registered/restarted and verified healthy"
  echo "RECOVERED"
else
  log "ok: healthy, no action"
  echo "OK"
fi
exit 0
