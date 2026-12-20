#!/bin/bash
# muse-chat-1to1 安装脚本（幂等，可重复跑）。
# 用法: bash install.sh [--name 助手名] [--port 18790] [--public-url https://chat.example.com]
#                        [--service-name muse-chat] [--no-cloudflared] [--no-systemd]
# 只做本机文件与注册；Cloudflare 隧道创建、令牌写入、hook 创建见 INSTALL.md。
set -eu
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NAME="Muse"; PORT="18790"; PUBLIC_URL=""; SERVICE_NAME="muse-chat"
WITH_CLOUDFLARED=1; WITH_SYSTEMD=1
while [ $# -gt 0 ]; do
  case "$1" in
    --name) NAME="$2"; shift 2;;
    --port) PORT="$2"; shift 2;;
    --public-url) PUBLIC_URL="$2"; shift 2;;
    --service-name) SERVICE_NAME="$2"; shift 2;;
    --no-cloudflared) WITH_CLOUDFLARED=0; shift;;
    --no-systemd) WITH_SYSTEMD=0; shift;;
    *) echo "unknown arg: $1" >&2; exit 2;;
  esac
done
cd "$BASE"
chmod +x server.py edge_forwarder.py start_all.sh watchdog.sh install.sh upgrade.sh 2>/dev/null || true

# 1. 配置文件（已存在则保留，只补缺失键）
if [ ! -f chat.env ]; then
  cat > chat.env <<EOF
CHAT_ASSISTANT_NAME=$NAME
CHAT_PORT=$PORT
CHAT_PUBLIC_URL=$PUBLIC_URL
SERVICE_NAME=$SERVICE_NAME
USE_EDGE_FORWARDER=0
EDGE_FORWARD_PORT=17844
CLOUDFLARED_BIN=$BASE/bin/cloudflared
EOF
  echo "wrote chat.env (name=$NAME port=$PORT)"
else
  echo "chat.env exists, keeping it (edit manually if name/port changed)"
fi

# 2. cloudflared 本体（VM 更换后 bin/ 若在 workspace 持久化目录则还在）
if [ "$WITH_CLOUDFLARED" = "1" ] && [ ! -x bin/cloudflared ]; then
  mkdir -p bin
  echo "downloading cloudflared..."
  curl -fsSL -o bin/cloudflared \
    https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64
  chmod +x bin/cloudflared
  echo "cloudflared: $(bin/cloudflared --version 2>/dev/null | head -1)"
fi

# 3. systemd 单元副本（持久化目录里留一份，看门狗靠它恢复注册）
sed "s|__INSTALL_DIR__|$BASE|g" muse-chat.service.template > "$SERVICE_NAME.service"
echo "wrote $SERVICE_NAME.service"

# 4. 注册并启动（需要能写 /etc/systemd/system；Muse VM 一般可以）
if [ "$WITH_SYSTEMD" = "1" ]; then
  cp "$SERVICE_NAME.service" "/etc/systemd/system/$SERVICE_NAME.service"
  chmod 644 "/etc/systemd/system/$SERVICE_NAME.service"
  systemctl daemon-reload
  systemctl enable --now "$SERVICE_NAME"
  echo "service $SERVICE_NAME enabled and started"
fi

# 5. 本地健康检查（等服务起来）
for i in 1 2 3 4 5 6 7 8 9 10; do
  if [ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 3 "http://127.0.0.1:$PORT/healthz" 2>/dev/null)" = "200" ]; then
    echo "healthz OK: http://127.0.0.1:$PORT/healthz"
    break
  fi
  sleep 2
  [ "$i" = "10" ] && echo "WARNING: healthz not 200 yet, check server.log" >&2
done

cat <<EOF

下一步（见 INSTALL.md）:
1. 首次启动已生成初始密码到 initial_password.txt（600），登录后立即改密。
2. 在 Cloudflare 建独立隧道，子域名路由到 http://127.0.0.1:$PORT，
   令牌写入 $BASE/tunnel_token.txt（chmod 600），然后 systemctl restart $SERVICE_NAME。
3. 建 inbox hook 唤醒你的 Muse 回复（prompt 模板见 INSTALL.md），
   再加一个每 5 分钟跑 watchdog.sh 的定时任务防 VM 更换丢注册。
EOF
