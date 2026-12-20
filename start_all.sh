#!/bin/bash
# 启动 muse-chat-1to1：server.py + cloudflared（可选 edge forwarder）。
# 配置读同目录 chat.env；隧道令牌只从同目录 tunnel_token.txt（600）读入
# 环境变量，绝不写进本脚本、单元文件或日志。
# 各组件独立重启：重启聊天服务不断隧道。
set -u
[ -f /etc/profile.d/hatch-egress.sh ] && . /etc/profile.d/hatch-egress.sh
BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[ -f "$BASE/chat.env" ] && set -a && . "$BASE/chat.env" && set +a
CHAT_PORT="${CHAT_PORT:-18790}"
USE_EDGE_FORWARDER="${USE_EDGE_FORWARDER:-0}"
EDGE_FORWARD_PORT="${EDGE_FORWARD_PORT:-17844}"
CLOUDFLARED_BIN="${CLOUDFLARED_BIN:-$BASE/bin/cloudflared}"
export CHAT_ASSISTANT_NAME="${CHAT_ASSISTANT_NAME:-Muse}"
cd "$BASE" || exit 1

run_loop() {
  while true; do
    "$@"
    echo "$(date -Is) exited ($?), restarting in 1s: $1" >&2
    sleep 1
  done
}

PIDS=()
run_loop python3 server.py serve --port "$CHAT_PORT" >> server.log 2>&1 &
PIDS+=($!)

EDGE_ARGS=()
if [ "$USE_EDGE_FORWARDER" = "1" ]; then
  run_loop python3 "$BASE/edge_forwarder.py" >> "$BASE/edge_forwarder.log" 2>&1 &
  PIDS+=($!)
  sleep 2
  EDGE_ARGS=(--edge "127.0.0.1:$EDGE_FORWARD_PORT" --edge "127.0.0.1:$EDGE_FORWARD_PORT"
             --edge "127.0.0.1:$EDGE_FORWARD_PORT" --edge "127.0.0.1:$EDGE_FORWARD_PORT")
fi

if [ -f "$BASE/tunnel_token.txt" ] && [ -x "$CLOUDFLARED_BIN" ]; then
  TUNNEL_TOKEN="$(cat "$BASE/tunnel_token.txt")"
  export TUNNEL_TOKEN
  run_loop "$CLOUDFLARED_BIN" tunnel --config "$BASE/cloudflared.yml" \
    "${EDGE_ARGS[@]}" run >> "$BASE/cloudflared.log" 2>&1 &
  PIDS+=($!)
else
  echo "$(date -Is) no tunnel_token.txt or cloudflared binary; running local-only" >&2
fi

trap 'kill "${PIDS[@]}" 2>/dev/null; kill $(jobs -p) 2>/dev/null' TERM INT
wait "${PIDS[@]}"
