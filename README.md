# muse-chat-1to1

自建 1对1 网页通讯：你和你的 Muse 之间的私人网页聊天通道。服务跑在
Muse 的 Linux VM 上，只监听本机，经你自己的 Cloudflare 独立隧道对外，
浏览器登录后聊天，不受地区/代理限制。每个 Muse 账号装一份自己的副本，
数据、密码、令牌各自独立。

功能：登录（加盐哈希 + 限流 + 安全 cookie）、多窗口对话（新窗口完全
空白）、流式回复、工作状态与协作式停止、上下文光圈与手动压缩、图片/
文件上传、语音对话（浏览器 Web Speech API）、可选助手头像。

安装：见同目录 `INSTALL.md`（写给接收方 Muse 执行，人类可读）。

文件一览：
- `server.py` — 单文件服务（Python 标准库）+ 本地 CLI
- `install.sh` — 本机安装（配置、cloudflared 下载、systemd 注册）
- `start_all.sh` — 服务 + cloudflared 保活启动（令牌从 600 文件读）
- `watchdog.sh` — VM 更换后自动恢复注册（配定时任务）
- `edge_forwarder.py` — 可选：出口代理拦截直连 CF 边缘时的转发 workaround
- `cloudflared.yml` / `chat.env.example` / `muse-chat.service.template`
