# muse-chat-1to1 安装指南

写给接收方的 Muse 执行，人类也可读。目标：在你自己的 Muse VM 上装一份
独立的 1对1 网页通讯（你与你的用户聊天），经用户自己的 Cloudflare
隧道对外。每个实例的数据、密码、令牌完全独立。

## 前置条件

- Muse 的 Linux VM（Python 3.10+，仅标准库，无第三方依赖）。
- 用户有一个域名托管在 Cloudflare（NS 在 CF），能加子域名。
- 用户能在 Cloudflare Zero Trust 后台创建隧道（约 5 分钟人工操作）。
- 安装目录放在持久化 workspace 里（VM 更换后文件还在），例如
  `~/workspace/muse-chat-1to1/`。下文 `<DIR>` 指该目录绝对路径。

## 第 0 步：解压与配置

```bash
mkdir -p ~/workspace && cd ~/workspace
unzip muse-chat-1to1.zip          # 得到 muse-chat-1to1/ 目录
cd muse-chat-1to1
```

助手显示名读你自己的 `~/IDENTITY.md` 里的名字；端口默认 18790，
与已有服务冲突就换一个（如 18791）。对外子域名先定好，
例如 `chat.<用户域名>`。

可选头像：把你的头像图存为 `<DIR>/avatar.webp`（方形图即可）；
没有则页面显示名字首字，不影响功能。

## 第 1 步：本机安装

```bash
bash install.sh --name "<你的名字>" --port 18790 \
  --public-url "https://chat.<用户域名>"
```

脚本会：生成 `chat.env` 配置、下载 cloudflared 到 `bin/`、生成
systemd 单元副本、注册并启动服务、验证本地 healthz。
此时还没有隧道令牌，服务只在本机可达，属正常。

首次启动会生成随机初始密码，写入 `<DIR>/initial_password.txt`
（权限 600）。**把初始密码交给用户登录后立即改密**（页面内
「快捷栏 → 改密码」，或本地 `python3 server.py set-password`）；
改密会自动删除 initial_password.txt。密码不要写进长期记忆。

本地自检：

```bash
curl -s http://127.0.0.1:18790/healthz        # {"ok": true, "version": "1.1.0"}
curl -s http://127.0.0.1:18790/ | head        # 登录页 HTML，标题是你的名字
```

## 第 2 步：Cloudflare 隧道（用户在后台操作，你逐步引导）

1. Zero Trust → Networks → Tunnels → Create a tunnel，类型选
   Cloudflared，名字随意（如 `chat-1to1`）。**必须新建独立隧道**，
   不要复用已有隧道的令牌，避免流量串扰。
2. 连接器安装页选 Debian 64-bit；页面给出的安装命令里含令牌，
   不要让用户在自己电脑上运行，也不要截图发令牌。
3. 跳过等待连接器的步骤，进隧道 Configure → Public Hostname →
   Add：Subdomain 填 `chat`，Domain 选用户域名，Path 留空，
   Service 填 `http://127.0.0.1:18790`（端口与 chat.env 一致）。
4. 令牌交接：cloudflared 需要令牌原文落到 VM 本机文件。让用户把
   令牌发给你一次，你立即写入 `<DIR>/tunnel_token.txt` 并
   `chmod 600`，不进日志、记忆、文档。若令牌曾经过聊天记录，
   建议用户日后在 CF 后台轮换一次并把新令牌再给你更新。
5. 重启服务并验证公网：

```bash
systemctl restart muse-chat
sleep 30   # cloudflared 注册边缘约需 30–60 秒
curl -s https://chat.<用户域名>/healthz       # {"ok": true, "version": "1.1.0"}
```

若公网一直 502、cloudflared.log 里是 TLS 握手失败或 SRV 解析失败，
多半是 VM 出口代理拦截直连 CF 边缘：在 `chat.env` 设
`USE_EDGE_FORWARDER=1` 后重启服务（原理见 `edge_forwarder.py`
文件头注释）。先直连、连不上再启用，不要默认开。

可选二层验证（强烈建议）：Cloudflare Access 给该子域名加邮箱
一次性验证码，只放行用户本人邮箱；与本服务登录互不冲突。

## 第 3 步：inbox hook（唤醒你回复）

没有 hook，网页消息只会躺在数据库里。创建一个事件 hook：
每 15 秒检查一次未处理消息，有新消息就唤醒你处理。检查命令
可用 `python3 <DIR>/server.py count-pending`（输出 >0 即有新消息），
或直接读 `<DIR>/inbox_watermark.json` 的水位变化。

hook 的 prompt 模板（把 `<DIR>` 换成实际路径后使用）：

```text
网页通讯有新消息。按以下步骤处理：
1. 运行 python3 <DIR>/server.py pending 取未处理用户消息（含 conv_id，
   已原子领取，勿重复处理）。pending 为空就直接结束、不要回复。
2. 对每个有待处理消息的窗口，先读
   python3 <DIR>/server.py context --conv <conv_id>
   （该窗口的压缩摘要 + 检查点之后的消息），不要读其他窗口历史；
   新窗口完全空白，不带旧窗口上下文。
3. 回复用 python3 <DIR>/server.py reply --to <用户消息id> "文本"，
   自动路由回消息所在窗口。长回复可流式：
   reply --stream-start "首段" 打印 id，再 reply --append <id> "段"，
   最后 reply --finish <id> "末段"。处理中可用
   python3 <DIR>/server.py set-status "正在…" 显示工作状态，
   结束时 set-status "" 清除。
4. 大步骤前查 python3 <DIR>/server.py stop-requested --for <消息id>，
   用户点了停止就停下并简短确认。
5. 消息含图片/文件时，pending 输出里有媒体路径，先查看再回复；
   你发图片用 reply --image <路径> "说明"。
6. 若消息是手动压缩上下文请求：读该窗口全量历史
   （history --conv <id>），把已有摘要与新消息合并成新摘要，
   用 set-context-summary --conv <id> --file <摘要文件>
   --checkpoint <最后一条消息id> 存回，再回复压缩前后 token 与档位。
   原始消息不删除。
7. 每条处理完运行 mark-processed <id>。回复只发到网页，
   不要把网页对话内容转发到其他渠道；密码、令牌永不写入回复。
```

## 第 4 步：看门狗定时任务（防 VM 更换丢注册）

VM 重启/更换会清空 /etc 里的 systemd 注册，服务会掉线。建一个
每 5 分钟运行的定时任务（cron），执行 `bash <DIR>/watchdog.sh`：
输出 OK 时静默结束；输出 RECOVERED 时在主聊天简短报告已自动恢复
（本地+公网 healthz 均 200）；退出码非 0 时看 `<DIR>/watchdog.log`
尾部与 `systemctl status muse-chat` 排查并报告。定时任务的调度状态
在平台侧、扛 VM 更换，这是恢复链的关键一环，不要省。

## CLI 速查（在 <DIR> 下运行）

| 命令 | 用途 |
|---|---|
| `python3 server.py serve --port 18790` | 前台启动（调试用；生产走 systemd） |
| `python3 server.py pending [--peek]` | 列未处理用户消息（JSON，含 conv_id） |
| `python3 server.py count-pending` | 只数未处理条数 |
| `python3 server.py reply [--to ID \| --conv ID] "文本"` | 回复（默认路由到待处理消息窗口） |
| `python3 server.py reply --stream-start/--append/--finish` | 流式回复 |
| `python3 server.py reply --image PATH "说明"` | 发图片 |
| `python3 server.py set-status "…"` | 页面工作状态（空字符串清除） |
| `python3 server.py stop-requested [--for ID]` | 查用户是否点了停止 |
| `python3 server.py conversations` | 列窗口（JSON） |
| `python3 server.py history --conv ID` | 读窗口历史 |
| `python3 server.py context --conv ID` | 读窗口上下文（摘要+检查点后消息） |
| `python3 server.py set-context-summary --conv ID --file F --checkpoint ID` | 存压缩摘要 |
| `python3 server.py compress-context --conv ID` | 发手动压缩请求（黄档起） |
| `python3 server.py set-title --conv ID "标题"` | 给窗口定名 |
| `python3 server.py mark-processed ID...` | 标记已处理 |
| `python3 server.py set-password` | 本地改密码（不回显） |

改完 `server.py` 必须 `systemctl restart muse-chat` 并验证 healthz
200 后再告诉用户刷新；服务端验证不等于用户屏幕已更新，样式类改动
请用户刷新确认。

## 升级

版本标记：`VERSION` 文件与 `server.py` 内 `VERSION` 常量一致，
`/healthz` 响应体带 `version` 字段（响应头 `X-Chat-Version`
同值）。无 `VERSION` 文件的旧安装视为 1.0.0。每次升级前先读
新包的 `CHANGELOG.md`，确认功能变化与是否有数据库结构变更。

### 升级步骤

1. 拿到新包（zip 或解压目录），校验发布方给的 sha256。
2. 在安装目录运行：

```bash
cd <DIR>
bash upgrade.sh /path/to/muse-chat-1to1-v<新版本>.zip
```

脚本自动完成：打印当前/目标版本（同版本直接提示已是最新并
退出，不做任何改动）；备份当前代码与数据库到
`backup-<旧版本>-<时间戳>/`（数据库用 sqlite3 在线备份 API
做一致性副本，无需停服）；只替换代码文件，`chat.env`、
`config.json`、`messages.db`、`tunnel_token.txt`、
`avatar.webp`、`media/` 等数据文件一律不动；重启服务
（优先 systemd，服务名读 `chat.env` 的 `SERVICE_NAME`）；
30 秒内按版本号校验本地 `/healthz`。校验失败自动回滚到
备份并再次校验，报告回滚结果。退出码 3 表示代码已升级但
无法自动重启，按脚本打印的指令手动重启后校验即可。

3. 升级后验证清单（逐项确认再告诉用户完成）：
   - `curl -s http://127.0.0.1:<端口>/healthz` 的 `version`
     等于新版本号；
   - 用原密码能登录页面（密码与配置未被覆盖）；
   - 发一条消息并完成一次回复往返，旧消息仍可读；
   - 公网地址 `https://<子域名>/healthz` 200 且版本一致；
   - 看门狗定时任务下一轮输出 OK（或手动跑一次
     `bash watchdog.sh`）。
4. 验证通过后备份目录可保留几天再删；删前确认不再需要回滚。

### 回滚

升级校验失败时脚本已自动回滚。手动回滚：把
`backup-<旧版本>-<时间戳>/` 里的代码文件拷回安装目录
（新版新增而旧版没有的文件删掉），`systemctl restart
<SERVICE_NAME>`，再按上面清单校验（版本应回到旧版本号；
回滚到 1.0.0 时 healthz 无 `version` 字段，以 200 为准）。
数据库备份 `messages.db` 只在确认新版已破坏数据时才覆盖
回去——覆盖会丢弃备份之后的新消息，先停服务再覆盖。

### 数据库结构变更约定

未来版本若变更数据库结构：`CHANGELOG.md` 必须在该版本条目
显著标注「含数据库结构变更」；`server.py` 必须在启动时
自动完成迁移（幂等：重复启动不重复迁移、不丢数据），且
迁移失败时拒绝启动并在日志写明原因，此时用
`backup-<旧版本>-<时间戳>/` 的代码 + 数据库副本回滚。
未标注结构变更的版本，升级不触碰数据库文件本身。

## 安全注意事项

- 隧道令牌只存 `<DIR>/tunnel_token.txt`（600），不进聊天记录之外的
  任何地方：不写进脚本、单元文件、日志、记忆、文档。
- 初始密码登录后立即改；`config.json` 只存加盐哈希（600）。
- 服务只监听 127.0.0.1，不要改成 0.0.0.0；公网只能经隧道进来。
- 登录限流按来源 IP 计数，经隧道时所有访问同 IP，连续输错会连带
  锁住本人（60 秒起翻倍）——单用户场景的取舍，防爆破优先。
- 建议开 Cloudflare Access 二层验证（见第 2 步）。
- 备份/分发时绝不整目录复制：目录里有消息 DB、密码配置、令牌、
  日志与媒体，只按文件清单组装（见 .gitignore）。

## 故障排查

- **公网 502**：先查本地 `curl 127.0.0.1:<端口>/healthz`。
  本地不通 → `systemctl status muse-chat` + `server.log` 尾部；
  本地通、公网不通 → 隧道问题，看 `cloudflared.log`：注册未完成
  等 60 秒再试；TLS/SRV 失败试 `USE_EDGE_FORWARDER=1`；
  令牌失效（后台轮换过）则更新 tunnel_token.txt 后重启。
- **VM 更换后服务没了**：看门狗每 5 分钟自动恢复；手动恢复：
  `bash <DIR>/watchdog.sh`，或重跑 `bash install.sh`（幂等）。
  聊天记录在 `<DIR>/messages.db`（持久化目录），不丢。
- **登录不上**：cookie 带 Secure，非 localhost 的 http 调试会被
  浏览器丢弃，属预期；用 https 域名或 localhost 访问。
  连续输错被限流锁定时等锁定过期，不要改代码绕过。
- **消息发了没回复**：查 hook 是否启用、`count-pending` 是否 >0、
  你处理后是否 mark-processed；pending 领取有 10 分钟防重复窗口。
- **端口冲突**：改 chat.env 的 CHAT_PORT 并同步改 CF 路由的
  Service 端口，重启服务。
