#!/usr/bin/env python3
"""轻量 1对1 网页通讯服务（多实例分发版）。

仅 Python 标准库。默认只监听 127.0.0.1:18790，之后经 cloudflared
出站隧道对外（本文件不处理 CF）。助手显示名由环境变量
CHAT_ASSISTANT_NAME 配置（默认 Muse），头像可选：把自己的
avatar.webp 放在本文件同目录即启用，没有则显示名字首字。

用法:
  python3 server.py serve [--port 18790]   启动服务（默认）
  python3 server.py reply "文本"            以 assistant 身份写入一条回复
  python3 server.py reply --file PATH      从文件读回复文本写入
  python3 server.py reply --stream-start "首段"  开始一条流式回复（打印 id）
  python3 server.py reply --append ID "下一段"   向流式回复追加一段
  python3 server.py reply --finish ID ["末段"]   追加并结束流式回复
  python3 server.py set-status "正在查资料"      设置页面上的工作状态（空=清除）
  python3 server.py stop-requested [--for ID]    查用户是否点了「停止」
  python3 server.py reply --image PATH ["说明"]  以 assistant 身份发送图片
  python3 server.py pending                列出未处理的用户消息 (JSON, 含 conv_id)
  python3 server.py conversations          列出对话窗口 (JSON)
  python3 server.py set-title --conv ID "标题"
                                            给窗口定名(按首个话题总结,最多7字,超出截断)
  python3 server.py history --conv ID      读某个窗口的对话历史 (JSON)
  python3 server.py context --conv ID      读某窗口应使用的上下文:压缩摘要+检查点后消息 (JSON)
  python3 server.py set-context-summary --conv ID --file PATH --checkpoint MSG_ID
                                            把压缩摘要存回某窗口
  python3 server.py compress-context --conv ID
                                            发出手动压缩请求(等同页面按钮,黄档起可用)
  python3 server.py reply --conv ID "文本"  回复到指定窗口 (默认: 待处理消息所在窗口)
  python3 server.py mark-processed ID...   标记用户消息已处理
  python3 server.py set-password           交互式改密码（不回显）

数据文件（与本文件同目录）:
  config.json          密码加盐哈希等配置，权限 600
  messages.db          sqlite3 消息存储
  inbox_watermark.json 最新用户消息水位，供 hook 轮询唤醒
  initial_password.txt 仅首次启动生成初始密码时存在，权限 600，改密后请删除
"""
import argparse
import getpass
import hashlib
import hmac
import html
import json
import os
import re
import secrets
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse, parse_qs

BASE = Path(__file__).resolve().parent

# 软件版本（与同目录 VERSION 文件保持一致；/healthz 响应体与
# X-Chat-Version 响应头会暴露它，升级脚本据此校验升级结果）
VERSION = "1.1.1"

CONFIG_PATH = BASE / "config.json"
DB_PATH = BASE / "messages.db"
WATERMARK_PATH = BASE / "inbox_watermark.json"
INITIAL_PW_PATH = BASE / "initial_password.txt"
MEDIA_DIR = BASE / "media"

DEFAULT_PORT = 18790
# 助手显示名：安装时按各自 Muse 的 IDENTITY 配置（环境变量注入）
ASSISTANT_NAME = re.sub(r"[<>\"'\\]", "",
                        os.environ.get("CHAT_ASSISTANT_NAME", "Muse"))[:20].strip() or "Muse"
AVATAR_PATH = BASE / "avatar.webp"  # 可选头像，缺失时页面显示名字首字
SESSION_TTL = 7 * 24 * 3600          # 会话 7 天
MAX_BODY = 16 * 1024                 # 请求体上限 16 KiB
MAX_TEXT = 4000                      # 单条消息字符上限
MAX_IMAGE_BYTES = 20 * 1024 * 1024   # 单张图片上限 20 MiB
MAX_FILE_BYTES = 20 * 1024 * 1024    # 单个文件上限 20 MiB
IMAGE_TYPES = {                      # 扩展名 -> MIME（按文件头校验，不信扩展名）
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
}
FILE_TYPES = {
    **IMAGE_TYPES,
    ".pdf": "application/pdf",
    ".txt": "text/plain; charset=utf-8",
    ".md": "text/markdown; charset=utf-8",
    ".csv": "text/csv; charset=utf-8",
    ".json": "application/json; charset=utf-8",
    ".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    ".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    ".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    ".zip": "application/zip",
}
PBKDF2_ITERATIONS = 600_000
LOGIN_MAX_FAILS = 5                  # 连续失败锁定阈值
LOGIN_LOCK_BASE = 60                 # 锁定时长基数（秒），随次数翻倍，上限 1 小时
CLAIM_TTL = 600                      # 消息被领取后 10 分钟内不重复唤醒/派发
SSE_MAX_SECS = 600                   # 单条 SSE 连接最长 10 分钟，到期前端自动重连
SSE_POLL_SECS = 0.25                 # SSE 内部查库间隔（回复由 CLI 进程写入）

_lock = threading.Lock()
_login_fails = {}     # ip -> {"count": int, "locked_until": float}


# ---------------------------------------------------------------- 配置/密码
def _hash_password(password: str, salt: bytes) -> str:
    return hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt, PBKDF2_ITERATIONS
    ).hex()


def _write_private(path: Path, text: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.write(fd, text.encode("utf-8"))
    finally:
        os.close(fd)
    os.chmod(path, 0o600)


def load_or_init_config() -> dict:
    if CONFIG_PATH.exists():
        return json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    password = secrets.token_urlsafe(18)
    salt = secrets.token_bytes(16)
    cfg = {
        "salt_hex": salt.hex(),
        "password_hash_hex": _hash_password(password, salt),
        "pbkdf2_iterations": PBKDF2_ITERATIONS,
        "created_at": int(time.time()),
    }
    _write_private(CONFIG_PATH, json.dumps(cfg, indent=2))
    _write_private(INITIAL_PW_PATH, password + "\n")
    print("首次启动：已生成随机初始密码，写入 initial_password.txt（权限 600）。",
          file=sys.stderr)
    print("登录后请尽快改密码（页面内或 python3 server.py set-password），"
          "并删除 initial_password.txt。", file=sys.stderr)
    return cfg


def verify_password(cfg: dict, password: str) -> bool:
    salt = bytes.fromhex(cfg["salt_hex"])
    candidate = hashlib.pbkdf2_hmac(
        "sha256", password.encode("utf-8"), salt,
        int(cfg.get("pbkdf2_iterations", PBKDF2_ITERATIONS)),
    ).hex()
    return hmac.compare_digest(candidate, cfg["password_hash_hex"])


def set_password(new_password: str) -> None:
    if len(new_password) < 10:
        raise SystemExit("密码至少 10 个字符。")
    salt = secrets.token_bytes(16)
    cfg = {
        "salt_hex": salt.hex(),
        "password_hash_hex": _hash_password(new_password, salt),
        "pbkdf2_iterations": PBKDF2_ITERATIONS,
        "created_at": int(time.time()),
    }
    _write_private(CONFIG_PATH, json.dumps(cfg, indent=2))
    if INITIAL_PW_PATH.exists():
        INITIAL_PW_PATH.unlink()


# ---------------------------------------------------------------- 窗口命名
# 窗口名按本窗口第一个话题提炼总结自动生成,最多 7 个字,超出截断
# (2026-12-20 用户定案)。服务端先用规则即时提炼一个名字(title_refined=0),
# 处理该窗口首条话题消息的助手再用 set-title 换成真正的语义总结
# (title_refined=1);context 输出的 title_needs_summary 标记待总结状态。
TITLE_MAX = 7
DEFAULT_TITLE = "新窗口"
_TRIVIAL_OPENING_RE = re.compile(
    r"^(收到请回复|收到|你好|您好|在吗|在么|测试一下|测试|哈喽|早上好|"
    r"下午好|晚上好|晚安|好的|嗯+|hi|hello|hey|ok|test)[!！。.,，~～\s]*$",
    re.IGNORECASE)
_TITLE_PREFIXES = (
    "我想了解一下", "了解一下", "了解下", "我想知道", "想知道", "我想问一下",
    "麻烦你", "麻烦", "帮我", "给我", "我想问", "我想", "我要", "我需要",
    "能不能", "可不可以", "可以", "问一下", "这个", "那个", "关于", "针对",
    "顺便", "另外", "还有", "然后", "就是", "请",
)
_TITLE_FILLERS = (
    "左右", "一下子", "一下", "看看", "当前", "这个", "那个", "时候",
    "帮我", "给我", "怎么", "如何", "请", "的", "了", "是",
)
_TITLE_TAIL_RE = re.compile(
    r"(是什么|是啥|怎么样|怎么回事|为什么|为何|是不是|能不能|可以吗|"
    r"好不好|行不行|怎么|如何|吗|呢|吧|啊|呀|的)$")


def _is_trivial_opening(text: str) -> bool:
    """寒暄/测试类开场不算话题,不拿来给窗口命名。"""
    return bool(_TRIVIAL_OPENING_RE.match((text or "").strip()))


def _clean_title(title: str) -> str:
    """窗口名清洗:去空白与首尾标点,最多 7 字,超出截断。"""
    s = " ".join((title or "").split())
    s = s.strip(" \"'「」《》【】·.,，。:：;；!?！？、~～-—")
    return s[:TITLE_MAX] or DEFAULT_TITLE


def _summarize_topic(text: str, kind: str = "text",
                     original_name: str = None) -> str:
    """从一条用户消息提炼话题名(规则版即时总结,最多 7 字)。

    寒暄/测试开场返回空串,表示先不命名、等第一条有话题的消息。
    语义级总结由处理者用 set-title 校准,这里保证名字即时可用且不超长。
    """
    raw = " ".join((text or "").split())
    if not raw:
        if kind == "image":
            return "图片话题"
        if kind and kind != "text":
            stem = Path(original_name or "").stem.strip()
            return _clean_title(stem) if stem else "文件话题"
        return ""
    if raw.startswith("【手动压缩上下文】") or _is_trivial_opening(raw):
        return ""
    s = re.split(r"[。！？!?；;\n]", raw)[0].strip()
    s = re.sub(r"^" + re.escape(ASSISTANT_NAME) + r"[，,、\s]*", "", s)
    changed = True
    while changed:
        changed = False
        for p in _TITLE_PREFIXES:
            if s.startswith(p) and len(s) > len(p) + 1:
                s = s[len(p):].lstrip("，,、 ")
                changed = True
    # 问句收尾先剥掉,再处理「X是Y的原因」这类句式
    for _ in range(3):
        s2 = _TITLE_TAIL_RE.sub("", s)
        if s2 == s:
            break
        s = s2
    m = re.match(r"^(.+?)是.+?的原因$", s)
    if m:
        s = m.group(1) + "原因"
    else:
        m = re.match(r"^(.+?)是.+?$", s)
        if m and len(m.group(1)) >= 3 and "怎么" in s:
            s = m.group(1) + re.sub(r"^.*?怎么", "", s)
    for w in _TITLE_FILLERS:
        s = s.replace(w, "")
    if len(s) > TITLE_MAX:
        parts = [p for p in re.split(r"[，,、]", s) if p]
        if parts and len(parts[0]) >= 4:
            s = parts[0]
    s = re.sub(r"[^\w\u4e00-\u9fff]", "", s)
    return s[:TITLE_MAX]


def _first_topic_title(conn, conv_id) -> str:
    """本窗口第一个话题的自动名:跳过寒暄开场,取第一条有话题的用户消息。"""
    rows = conn.execute(
        "SELECT text, kind, original_name FROM messages "
        "WHERE conv_id=? AND direction='user' ORDER BY id ASC",
        (int(conv_id),)).fetchall()
    for r in rows:
        t = _summarize_topic(r[0], r[1] or "text", r[2])
        if t:
            return t
    return ""


# ---------------------------------------------------------------- 存储
def db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS messages(
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               ts INTEGER NOT NULL,
               direction TEXT NOT NULL CHECK(direction IN ('user','assistant')),
               text TEXT NOT NULL,
               processed INTEGER NOT NULL DEFAULT 0,
               claimed_at INTEGER
           )"""
    )
    cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)")}
    if "claimed_at" not in cols:  # 旧库迁移
        conn.execute("ALTER TABLE messages ADD COLUMN claimed_at INTEGER")
    if "kind" not in cols:
        conn.execute(
            "ALTER TABLE messages ADD COLUMN kind TEXT NOT NULL DEFAULT 'text'")
    if "media_name" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN media_name TEXT")
    if "media_mime" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN media_mime TEXT")
    if "original_name" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN original_name TEXT")
    if "media_size" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN media_size INTEGER")
    if "status" not in cols:  # 流式回复: streaming -> done
        conn.execute("ALTER TABLE messages ADD COLUMN status "
                     "TEXT NOT NULL DEFAULT 'done'")
    if "updated_at" not in cols:  # 毫秒,供前端/SSE 发现原地更新
        conn.execute("ALTER TABLE messages ADD COLUMN updated_at INTEGER")
    conn.execute("UPDATE messages SET updated_at=ts*1000 "
                 "WHERE updated_at IS NULL")
    # 多窗口:每个窗口是一条独立对话线,新窗口完全空白(不带旧窗口上下文)。
    # 没有「主窗口」概念(2026-12-20 用户定案):所有窗口平等、可删;
    # 窗口删到一个不剩时自动补一个空窗口,保证列表永不为空。
    conn.execute(
        """CREATE TABLE IF NOT EXISTS conversations(
               id INTEGER PRIMARY KEY AUTOINCREMENT,
               title TEXT NOT NULL DEFAULT '新窗口',
               created_at INTEGER NOT NULL,
               updated_at INTEGER NOT NULL,
               context_summary TEXT NOT NULL DEFAULT '',
               context_checkpoint INTEGER NOT NULL DEFAULT 0,
               context_compressed_at INTEGER
           )""")
    ccols = {r[1] for r in conn.execute("PRAGMA table_info(conversations)")}
    if "context_summary" not in ccols:  # 每窗口一份压缩摘要+检查点
        conn.execute("ALTER TABLE conversations ADD COLUMN "
                     "context_summary TEXT NOT NULL DEFAULT ''")
    if "context_checkpoint" not in ccols:
        conn.execute("ALTER TABLE conversations ADD COLUMN "
                     "context_checkpoint INTEGER NOT NULL DEFAULT 0")
    if "context_compressed_at" not in ccols:
        conn.execute("ALTER TABLE conversations ADD COLUMN "
                     "context_compressed_at INTEGER")
    if "title_refined" not in ccols:  # 1=助手已按首个话题语义总结定名
        conn.execute("ALTER TABLE conversations ADD COLUMN "
                     "title_refined INTEGER NOT NULL DEFAULT 0")
    now_s = int(time.time())
    # 至少保留一个窗口:一个都没有时补一个空窗口(不指定 id,无特殊窗口)
    if conn.execute("SELECT COUNT(*) FROM conversations").fetchone()[0] == 0:
        conn.execute(
            "INSERT INTO conversations(title, created_at, updated_at) "
            "VALUES('新窗口', ?, ?)", (now_s, now_s))
    if "conv_id" not in cols:
        conn.execute("ALTER TABLE messages ADD COLUMN conv_id INTEGER")
    conn.execute(
        "UPDATE messages SET conv_id=(SELECT id FROM conversations "
        "ORDER BY id ASC LIMIT 1) WHERE conv_id IS NULL")
    # 窗口名统一规则:按本窗口第一个话题提炼总结,最多 7 字,超出截断。
    # 未经语义总结(title_refined=0)且名字不符合新规则的旧窗口在此重算:
    # 超长、旧「主窗口」、寒暄开场被当标题的,都按第一个话题重新提炼。
    # 已语义定名(title_refined=1)的窗口永不被覆盖。
    for r in conn.execute(
            "SELECT id, title FROM conversations "
            "WHERE title_refined=0").fetchall():
        old = r[1] or ""
        if old == DEFAULT_TITLE:
            continue
        auto = _first_topic_title(conn, r[0])
        if not auto:
            if old != DEFAULT_TITLE:
                conn.execute(
                    "UPDATE conversations SET title=? WHERE id=?",
                    (DEFAULT_TITLE, r[0]))
            continue
        if len(old) > TITLE_MAX or _is_trivial_opening(old) \
                or old == "主窗口" or old != auto:
            conn.execute("UPDATE conversations SET title=? WHERE id=?",
                         (auto, r[0]))
    # 历史单文件摘要 context_summary.md 一次性迁入其所属窗口(旧 conv 1)的
    # DB 字段,之后每窗口的摘要都存 DB,不再有特殊窗口
    legacy = conn.execute(
        "SELECT context_checkpoint FROM conversations WHERE id=1").fetchone()
    if legacy is not None and not legacy[0]:
        try:
            summary = (BASE / "context_summary.md").read_text(
                encoding="utf-8")
            m = re.search(r"检查点：(\d+)", summary)
            if m and summary.strip():
                conn.execute(
                    "UPDATE conversations SET context_summary=?, "
                    "context_checkpoint=?, context_compressed_at=? "
                    "WHERE id=1", (summary, int(m.group(1)), now_s))
        except OSError:
            pass
    conn.execute(
        "UPDATE conversations SET updated_at=COALESCE("
        "(SELECT MAX(ts) FROM messages WHERE conv_id=conversations.id), "
        "updated_at)")
    # 助手工作状态单例行:页面状态提示 + 用户协作式停止请求
    conn.execute(
        """CREATE TABLE IF NOT EXISTS agent_state(
               id INTEGER PRIMARY KEY CHECK(id=1),
               status_text TEXT NOT NULL DEFAULT '',
               status_updated_at INTEGER NOT NULL DEFAULT 0,
               stop_for INTEGER
           )""")
    conn.execute("INSERT OR IGNORE INTO agent_state(id) VALUES(1)")
    acols = {r[1] for r in conn.execute("PRAGMA table_info(agent_state)")}
    if "conv_id" not in acols:  # 状态提示属于哪个窗口
        conn.execute("ALTER TABLE agent_state ADD COLUMN conv_id INTEGER")
    # 会话只存 token 的 SHA-256 哈希，重启服务不掉线，库泄露也不能冒充
    conn.execute(
        """CREATE TABLE IF NOT EXISTS sessions(
               token_hash TEXT PRIMARY KEY,
               expiry INTEGER NOT NULL
           )"""
    )
    conn.commit()
    return conn


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def create_session(token: str) -> None:
    conn = db()
    try:
        conn.execute("DELETE FROM sessions WHERE expiry <= ?",
                     (int(time.time()),))
        conn.execute("INSERT OR REPLACE INTO sessions VALUES(?,?)",
                     (_token_hash(token), int(time.time()) + SESSION_TTL))
        conn.commit()
    finally:
        conn.close()


def session_valid(token) -> bool:
    if not token:
        return False
    conn = db()
    try:
        row = conn.execute(
            "SELECT expiry FROM sessions WHERE token_hash=?",
            (_token_hash(token),)).fetchone()
        if row and row[0] > time.time():
            return True
        if row:
            conn.execute("DELETE FROM sessions WHERE token_hash=?",
                         (_token_hash(token),))
            conn.commit()
        return False
    finally:
        conn.close()


def drop_session(token) -> None:
    if not token:
        return
    conn = db()
    try:
        conn.execute("DELETE FROM sessions WHERE token_hash=?",
                     (_token_hash(token),))
        conn.commit()
    finally:
        conn.close()


def drop_all_sessions() -> None:
    conn = db()
    try:
        conn.execute("DELETE FROM sessions")
        conn.commit()
    finally:
        conn.close()


def _now_ms() -> int:
    return int(time.time() * 1000)


def _active_conv(conn):
    """正在处理的消息所在窗口:已领取的未处理用户消息优先(最早一条)。"""
    row = conn.execute(
        "SELECT conv_id FROM messages WHERE direction='user' "
        "AND processed=0 ORDER BY (claimed_at IS NULL) ASC, id ASC "
        "LIMIT 1").fetchone()
    return row[0] if row else None


def agent_status() -> dict:
    conn = db()
    try:
        row = conn.execute(
            "SELECT status_text, status_updated_at, stop_for, conv_id "
            "FROM agent_state WHERE id=1").fetchone()
    finally:
        conn.close()
    return {"text": row[0] or "", "updated_at": row[1] or 0,
            "stop_for": row[2], "conv_id": row[3]}


def set_agent_status(text: str, conv_id=None) -> dict:
    conn = db()
    try:
        if conv_id is None:
            conv_id = _active_conv(conn)
        conn.execute(
            "UPDATE agent_state SET status_text=?, status_updated_at=?, "
            "conv_id=? WHERE id=1",
            ((text or "").strip()[:120], _now_ms(), conv_id))
        conn.commit()
    finally:
        conn.close()
    return agent_status()


def request_stop(conv_id=None) -> dict:
    """用户点「停止」:记下要停的最新一条未处理用户消息(协作式)。"""
    conn = db()
    try:
        if conv_id:
            row = conn.execute(
                "SELECT id FROM messages WHERE direction='user' "
                "AND processed=0 AND conv_id=? ORDER BY id DESC LIMIT 1",
                (int(conv_id),)).fetchone()
        else:
            row = conn.execute(
                "SELECT id FROM messages WHERE direction='user' "
                "AND processed=0 ORDER BY id DESC LIMIT 1").fetchone()
        conn.execute(
            "UPDATE agent_state SET stop_for=?, status_updated_at=? "
            "WHERE id=1", (row[0] if row else None, _now_ms()))
        conn.commit()
    finally:
        conn.close()
    return agent_status()


def stop_requested(for_id=None) -> dict:
    st = agent_status()
    stop = st["stop_for"] is not None and (
        for_id is None or int(for_id) == st["stop_for"])
    return {"stop": stop, "stop_for": st["stop_for"]}



def _conv_exists(conn, conv_id) -> bool:
    return conn.execute("SELECT 1 FROM conversations WHERE id=?",
                        (int(conv_id),)).fetchone() is not None


def _resolve_conv(conn, conv_id=None, to_msg_id=None) -> int:
    """定一条消息该进哪个窗口:--to 按被回复消息,--conv 显式指定,
    否则取正在处理的用户消息所在窗口,再否则最近活跃的窗口。"""
    if to_msg_id:
        row = conn.execute("SELECT conv_id FROM messages WHERE id=?",
                           (int(to_msg_id),)).fetchone()
        if row:
            return row[0]
    if conv_id and _conv_exists(conn, conv_id):
        return int(conv_id)
    active = _active_conv(conn)
    if active:
        return active
    row = conn.execute(
        "SELECT id FROM conversations ORDER BY updated_at DESC, id DESC "
        "LIMIT 1").fetchone()
    if row:
        return row[0]
    # 没有任何窗口(理论上 db() 已保证至少一个):补一个空窗口
    now_s = int(time.time())
    cur = conn.execute(
        "INSERT INTO conversations(title, created_at, updated_at) "
        "VALUES('新窗口', ?, ?)", (now_s, now_s))
    conn.commit()
    return cur.lastrowid


def create_conversation(title: str = "") -> dict:
    """新建一个完全空白的窗口:不带任何旧窗口的消息与摘要。

    防膨胀:已有空窗口(0 条消息)时直接复用最近的那个,不再新建;
    多余的空窗口顺带清理,避免窗口列表被空窗口无限堆高。
    """
    now_s = int(time.time())
    title = _clean_title(title)  # 窗口名最多 7 字;空窗口默认「新窗口」
    conn = db()
    try:
        empty = conn.execute(
            "SELECT c.id, c.title, c.created_at FROM conversations c "
            "WHERE NOT EXISTS "
            "(SELECT 1 FROM messages m WHERE m.conv_id=c.id) "
            "ORDER BY c.updated_at DESC, c.id DESC").fetchall()
        if empty:
            keep = empty[0]
            for extra in empty[1:]:
                conn.execute("DELETE FROM conversations WHERE id=?",
                             (extra["id"],))
            conn.execute("UPDATE conversations SET updated_at=? WHERE id=?",
                         (now_s, keep["id"]))
            conn.commit()
            return {"id": keep["id"], "title": keep["title"],
                    "created_at": keep["created_at"],
                    "updated_at": now_s, "msg_count": 0, "pending": 0,
                    "preview": "", "reused": True}
        cur = conn.execute(
            "INSERT INTO conversations(title, created_at, updated_at) "
            "VALUES(?,?,?)", (title, now_s, now_s))
        conn.commit()
        cid = cur.lastrowid
    finally:
        conn.close()
    return {"id": cid, "title": title, "created_at": now_s,
            "updated_at": now_s, "msg_count": 0, "pending": 0,
            "preview": ""}


def delete_conversation(conv_id) -> dict:
    """永久删除一个窗口及其全部消息与附件文件。

    没有「主窗口」概念:任何窗口都可删;删到一个不剩时自动创建一个
    空窗口并在结果里以 new_conversation 返回,前端切到它作为当前窗口。
    有待回复消息的窗口先拒绝,避免与正在处理它的任务竞态。"""
    try:
        cid = int(conv_id)
    except (TypeError, ValueError):
        return {"ok": False, "error": "窗口不存在"}
    conn = db()
    new_conversation = None
    try:
        row = conn.execute(
            "SELECT id, title FROM conversations WHERE id=?",
            (cid,)).fetchone()
        if row is None:
            return {"ok": False, "error": "窗口不存在"}
        pending = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conv_id=? "
            "AND direction='user' AND processed=0", (cid,)).fetchone()[0]
        if pending:
            return {"ok": False,
                    "error": "该窗口还有待回复消息，处理完再删除"}
        media = [r[0] for r in conn.execute(
            "SELECT media_name FROM messages WHERE conv_id=? "
            "AND media_name IS NOT NULL", (cid,)).fetchall()]
        msg_count = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conv_id=?",
            (cid,)).fetchone()[0]
        conn.execute("DELETE FROM messages WHERE conv_id=?", (cid,))
        conn.execute("DELETE FROM conversations WHERE id=?", (cid,))
        # 删的是最后一个窗口:自动补一个空窗口,列表永不为空
        remaining = conn.execute(
            "SELECT COUNT(*) FROM conversations").fetchone()[0]
        if remaining == 0:
            now_s = int(time.time())
            cur = conn.execute(
                "INSERT INTO conversations(title, created_at, updated_at) "
                "VALUES('新窗口', ?, ?)", (now_s, now_s))
            new_conversation = {
                "id": cur.lastrowid, "title": "新窗口",
                "created_at": now_s, "updated_at": now_s,
                "msg_count": 0, "pending": 0, "preview": ""}
        conn.commit()
        title = row["title"]
    finally:
        conn.close()
    for name in media:
        safe = Path(str(name)).name
        if safe:
            try:
                (MEDIA_DIR / safe).unlink(missing_ok=True)
            except OSError:
                pass
    result = {"ok": True, "id": cid, "title": title,
              "deleted_messages": msg_count}
    if new_conversation:
        result["new_conversation"] = new_conversation
    return result


def set_conversation_title(conv_id, title: str) -> dict:
    """给窗口定名:按首个话题语义总结,最多 7 字,超出截断。

    定名后 title_refined=1,服务端自动提炼不再覆盖这个名字。
    """
    try:
        cid = int(conv_id)
    except (TypeError, ValueError):
        return {"ok": False, "error": "窗口不存在"}
    clean = _clean_title(title)
    conn = db()
    try:
        if not _conv_exists(conn, cid):
            return {"ok": False, "error": "窗口不存在"}
        conn.execute(
            "UPDATE conversations SET title=?, title_refined=1 WHERE id=?",
            (clean, cid))
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "conv_id": cid, "title": clean, "title_refined": 1}


def list_conversations() -> list:
    conn = db()
    try:
        rows = conn.execute(
            "SELECT c.id, c.title, c.title_refined, c.created_at, "
            "c.updated_at, "
            "(SELECT COUNT(*) FROM messages m WHERE m.conv_id=c.id) "
            "AS msg_count, "
            "(SELECT COUNT(*) FROM messages m WHERE m.conv_id=c.id "
            "AND m.direction='user' AND m.processed=0) AS pending, "
            "(SELECT m.text FROM messages m WHERE m.conv_id=c.id "
            "ORDER BY m.id DESC LIMIT 1) AS preview, "
            "(SELECT m.ts FROM messages m WHERE m.conv_id=c.id "
            "ORDER BY m.id DESC LIMIT 1) AS last_ts "
            "FROM conversations c ORDER BY c.updated_at DESC, c.id DESC"
        ).fetchall()
    finally:
        conn.close()
    out = []
    for r in rows:
        d = dict(r)
        d["preview"] = " ".join((d.get("preview") or "").split())[:60]
        if d["preview"].startswith(COMPRESS_MARKER):
            d["preview"] = "手动压缩上下文（已请求压缩）"
        d["title"] = _clean_title(d.get("title"))
        # 已有话题但名字还是规则提炼版:待处理者用 set-title 语义总结
        d["title_needs_summary"] = bool(
            not d.get("title_refined") and d["msg_count"]
            and d["title"] != DEFAULT_TITLE)
        # 每窗口的上下文档位:窗口列表里「压缩上下文」按钮据此激活
        # (绿档禁用,黄档起激活;红档是黄档之后,同样激活)
        ctx = context_status(d["id"])
        d["context_tokens"] = ctx["tokens"]
        d["context_tier"] = ctx["tier"]
        d["context_tier_label"] = ctx["tier_label"]
        d["context_checkpoint"] = ctx["checkpoint"]
        d["compress_available"] = ctx["tier"] in ("yellow", "red")
        out.append(d)
    return out


def conv_history(conv_id: int, limit: int = 200) -> list:
    """读某个窗口的全部(最近 limit 条)历史,供处理者建立该窗口上下文。"""
    conn = db()
    try:
        rows = conn.execute(
            "SELECT id, ts, direction, text, kind, original_name, "
            "media_size, status, conv_id FROM messages WHERE conv_id=? "
            "ORDER BY id DESC LIMIT ?", (int(conv_id), int(limit))
        ).fetchall()[::-1]
    finally:
        conn.close()
    return [dict(r) for r in rows]


# ---- 上下文光圈:头像外圈三色分段进度环(2026-12-20 用户指定形态) ----
# 固定开销 23000 为 2026-12-20 实测区间(系统提示+工具+记忆约 2.1万–2.5万)的中位估算;
# 满圈标尺取 30 万(判断力风险标尺)。光圈分三段逐段填充:绿段 0–5 万、
# 黄段 5–15 万、红段 15–30 万,像进度条一样走到哪段就显哪段的颜色(已走过的
# 段保留本段颜色,不整圈变色);同时报占 100 万容量的百分比。
CTX_FIXED_TOKENS = 23000
CTX_CAPACITY_TOKENS = 1000000
CTX_RING_SCALE_TOKENS = 300000
CTX_YELLOW_TOKENS = 50000
CTX_RED_TOKENS = 150000


def _est_tokens(text) -> int:
    """粗估 token 数:中文约 1.2 字/token,英文约 4 字/token。"""
    if not text:
        return 0
    cjk = 0
    other = 0
    for ch in str(text):
        if "一" <= ch <= "鿿" or "぀" <= ch <= "ヿ" or "가" <= ch <= "힯":
            cjk += 1
        else:
            other += 1
    return int(cjk / 1.2 + other / 4.0)


def context_status(conv_id=None) -> dict:
    """估算某窗口当前上下文占用,供头像光圈与面板显示。

    每窗口一份压缩摘要(存 conversations 表):已压缩部分按
    「摘要 + 检查点之后的消息」计,未压缩的窗口按本窗口全部消息计;
    再加固定开销。估算值,不是官方计数。未指定窗口时取最近活跃窗口
    (没有特殊窗口)。
    """
    conn = db()
    try:
        cid = None
        if conv_id:
            try:
                cand = int(conv_id)
            except (TypeError, ValueError):
                cand = None
            if cand and _conv_exists(conn, cand):
                cid = cand
        if cid is None:
            row = conn.execute(
                "SELECT id FROM conversations ORDER BY updated_at DESC, "
                "id DESC LIMIT 1").fetchone()
            cid = row[0] if row else None
        if cid is None:
            rows = []
            checkpoint = 0
            summary = ""
            compressed_at = None
        else:
            rows = conn.execute(
                "SELECT id, text, kind FROM messages WHERE conv_id=? "
                "ORDER BY id ASC", (cid,)).fetchall()
            srow = conn.execute(
                "SELECT context_summary, context_checkpoint, "
                "context_compressed_at FROM conversations WHERE id=?",
                (cid,)).fetchone()
            summary = (srow[0] or "") if srow else ""
            checkpoint = int(srow[1] or 0) if srow else 0
            compressed_at = srow[2] if srow else None
    finally:
        conn.close()
    conv_tokens = 0
    if checkpoint and summary:
        conv_tokens += _est_tokens(summary)
    else:
        checkpoint = 0
    for r in rows:
        if checkpoint and r["id"] <= checkpoint:
            continue
        conv_tokens += _est_tokens(r["text"]) + 4
        if r["kind"] == "image":
            conv_tokens += 1200
    total = CTX_FIXED_TOKENS + conv_tokens
    if total >= CTX_RED_TOKENS:
        tier, tier_label = "red", "红档 · 复杂任务风险区"
    elif total >= CTX_YELLOW_TOKENS:
        tier, tier_label = "yellow", "黄档 · 开始有可测下滑"
    else:
        tier, tier_label = "green", "绿档 · 高可靠区"
    return {
        "conv_id": cid,
        "tokens": total,
        "conversation_tokens": conv_tokens,
        "fixed_tokens": CTX_FIXED_TOKENS,
        "msg_count": len(rows),
        "checkpoint": checkpoint,
        "compressed_at": compressed_at,
        "summary_chars": len(summary) if checkpoint else 0,
        "compress_available": tier in ("yellow", "red"),
        "tier": tier,
        "tier_label": tier_label,
        "ring_percent": round(min(100.0, total / CTX_RING_SCALE_TOKENS * 100), 1),
        "capacity_percent": round(total / CTX_CAPACITY_TOKENS * 100, 2),
        "ring_scale_tokens": CTX_RING_SCALE_TOKENS,
        "capacity_tokens": CTX_CAPACITY_TOKENS,
        "yellow_tokens": CTX_YELLOW_TOKENS,
        "red_tokens": CTX_RED_TOKENS,
    }


# ---- 手动压缩上下文(2026-12-20 用户定案) ----
# 窗口列表里的「压缩上下文」按钮:光圈绿档时禁用,黄档起激活(红档同理)。
# 点击后在本窗口写入一条压缩请求消息唤醒助手;助手读本窗口全量历史
# (history --conv),把检查点之前的对话写成摘要存回 DB,此后处理本窗口
# 时只读「摘要 + 检查点之后的消息」(context --conv),光圈随之回落。
# 原始消息不删,页面仍可翻看;摘要保留出处指针(消息 id)供回查原话。
COMPRESS_MARKER = "【手动压缩上下文】"


def set_context_summary(conv_id, summary: str, checkpoint) -> dict:
    """把某窗口的压缩摘要与检查点写入 DB,返回压缩后的上下文状态。"""
    try:
        cid = int(conv_id)
        cp = int(checkpoint)
    except (TypeError, ValueError):
        return {"ok": False, "error": "参数不对"}
    summary = (summary or "").strip()
    if not summary:
        return {"ok": False, "error": "摘要不能为空"}
    if len(summary) > 30000:
        return {"ok": False, "error": "摘要太长(上限 30000 字)"}
    conn = db()
    try:
        if not _conv_exists(conn, cid):
            return {"ok": False, "error": "窗口不存在"}
        max_id = conn.execute(
            "SELECT COALESCE(MAX(id), 0) FROM messages WHERE conv_id=?",
            (cid,)).fetchone()[0]
        if cp < 0 or cp > max_id:
            return {"ok": False,
                    "error": f"检查点须在 0–{max_id} 之间"}
        conn.execute(
            "UPDATE conversations SET context_summary=?, "
            "context_checkpoint=?, context_compressed_at=? WHERE id=?",
            (summary, cp, int(time.time()), cid))
        conn.commit()
    finally:
        conn.close()
    return {"ok": True, "conv_id": cid, "checkpoint": cp,
            "summary_chars": len(summary),
            "context": context_status(cid)}


def conv_context(conv_id, limit: int = 500) -> dict:
    """处理某窗口消息时应读的上下文:压缩摘要 + 检查点之后的消息。

    没有摘要时 messages 就是本窗口全部(最近 limit 条)消息。
    """
    cid = int(conv_id)
    conn = db()
    try:
        row = conn.execute(
            "SELECT title, context_summary, context_checkpoint, "
            "context_compressed_at, title_refined FROM conversations "
            "WHERE id=?",
            (cid,)).fetchone()
        if row is None:
            return {"ok": False, "error": "窗口不存在"}
        checkpoint = int(row[2] or 0)
        rows = conn.execute(
            "SELECT id, ts, direction, text, kind, original_name, "
            "media_size, status, conv_id FROM messages "
            "WHERE conv_id=? AND id > ? ORDER BY id DESC LIMIT ?",
            (cid, checkpoint, int(limit))).fetchall()[::-1]
        total = conn.execute(
            "SELECT COUNT(*) FROM messages WHERE conv_id=?",
            (cid,)).fetchone()[0]
    finally:
        conn.close()
    title = _clean_title(row[0])
    return {
        "ok": True,
        "conv_id": cid,
        "title": title,
        "title_refined": int(row[4] or 0),
        # 名字还是规则提炼版时为 True:处理者应按本窗口第一个话题
        # 用 set-title 换成最多 7 字的语义总结
        "title_needs_summary": bool(
            not row[4] and total and title != DEFAULT_TITLE),
        "summary": row[1] or "",
        "checkpoint": checkpoint,
        "compressed_at": row[3],
        "total_msg_count": total,
        "messages": [dict(r) for r in rows],
        "context": context_status(cid),
    }


def request_context_compression(conv_id) -> dict:
    """用户在窗口列表点「压缩上下文」:校验档位后写入压缩请求消息。

    光圈绿档拒绝(按钮本就禁用,这是服务端兜底);黄/红档才受理。
    本窗口有待回复消息时拒绝,避免与正在处理它的任务竞态。
    """
    try:
        cid = int(conv_id)
    except (TypeError, ValueError):
        return {"ok": False, "error": "窗口不存在"}
    conn = db()
    try:
        if not _conv_exists(conn, cid):
            return {"ok": False, "error": "窗口不存在"}
        pending = conn.execute(
            "SELECT text FROM messages WHERE conv_id=? "
            "AND direction='user' AND processed=0", (cid,)).fetchall()
    finally:
        conn.close()
    if any((r[0] or "").startswith(COMPRESS_MARKER) for r in pending):
        return {"ok": False, "error": "压缩请求已发出，等" + ASSISTANT_NAME + "处理完"}
    if pending:
        return {"ok": False,
                "error": "该窗口还有待回复消息，处理完再压缩"}
    before = context_status(cid)
    if before["tier"] == "green":
        return {"ok": False,
                "error": "光圈还在绿档，不需要压缩；黄档起才能压缩"}
    text = (
        COMPRESS_MARKER + "用户在窗口列表点了「压缩上下文」按钮，"
        "请把本窗口的上下文压缩一遍：\n"
        "1. 先运行 `python3 server.py context --conv " + str(cid)
        + "` 看现有摘要与检查点，再运行 `python3 server.py history "
        "--conv " + str(cid) + "` 读本窗口全量历史"
        "(压缩这一次要读全量，读别的窗口的不行)。\n"
        "2. 把本条请求消息之前的对话写成一份中文摘要：保留已定案的"
        "决定、未决/待办、关键事实与出处指针(消息 id)，合并已有摘要"
        "里仍然有效的内容，丢掉过程性闲聊。摘要写到一个临时文件。\n"
        "3. 运行 `python3 server.py set-context-summary --conv "
        + str(cid) + " --file <摘要文件> --checkpoint <本条请求消息的 id>` "
        "存回本窗口。\n"
        "4. 回复用户：压缩前后的估算 token 与档位、摘要覆盖到哪条"
        "消息、原始消息未删可回查。回复后 mark-processed 本条。")
    msg = add_message("user", text, conv_id=cid)
    return {"ok": True, "conv_id": cid, "message_id": msg["id"],
            "context_before": before}


def add_message(direction: str, text: str, kind: str = "text",
                media_name: str = None, media_mime: str = None,
                original_name: str = None, media_size: int = None,
                status: str = "done", conv_id=None,
                to_msg_id=None) -> dict:
    with _lock:
        conn = db()
        try:
            cid = _resolve_conv(conn, conv_id, to_msg_id)
            cur = conn.execute(
                "INSERT INTO messages(ts, direction, text, processed, kind, "
                "media_name, media_mime, original_name, media_size, "
                "status, updated_at, conv_id) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (int(time.time()), direction, text,
                 1 if direction == "assistant" else 0,
                 kind, media_name, media_mime, original_name, media_size,
                 status, _now_ms(), cid),
            )
            msg_id = cur.lastrowid
            conn.execute(
                "UPDATE conversations SET updated_at=? WHERE id=?",
                (int(time.time()), cid))
            if direction == "user":
                # 窗口名:按本窗口第一个话题提炼总结自动生成,最多 7 字。
                # 寒暄/测试开场不算话题,等第一条有话题的消息再命名;
                # 这里是规则版即时名,处理者会用 set-title 语义校准。
                row = conn.execute(
                    "SELECT title, title_refined FROM conversations "
                    "WHERE id=?",
                    (cid,)).fetchone()
                if row and row[0] == DEFAULT_TITLE and not row[1]:
                    auto = _summarize_topic(text, kind, original_name)
                    if auto:
                        conn.execute(
                            "UPDATE conversations SET title=? WHERE id=?",
                            (auto, cid))
                # 新消息作废旧的停止请求与过期状态,等处理者重新上报
                conn.execute(
                    "UPDATE agent_state SET stop_for=NULL, status_text='', "
                    "status_updated_at=? WHERE id=1", (_now_ms(),))
            conn.commit()
        finally:
            conn.close()
        if direction == "user":
            _write_private(WATERMARK_PATH, json.dumps({
                "last_user_msg_id": msg_id,
                "updated_at": int(time.time()),
            }))
    return {"id": msg_id, "direction": direction, "conv_id": cid}


def list_messages(after: int = 0, limit: int = 500,
                  updated_after: int = 0, conv_id=None) -> list:
    """after=已见最大 id;updated_after=已见最大 updated_at(毫秒)。
    两者都为 0 是首次加载,返回最近 limit 条(旧实现返回最早 200 条,
    历史超限后新消息会看不见,一并修掉)。之后返回新消息 +
    流式追加等原地更新过的旧消息,前端按 id 原地刷新气泡。
    conv_id 给定时只返回该窗口的消息(多窗口隔离)。"""
    cols = ("id, ts, direction, text, processed, kind, media_name, "
            "original_name, media_size, status, updated_at, conv_id")
    where_conv = "conv_id=? AND " if conv_id else ""
    conv_arg = (int(conv_id),) if conv_id else ()
    conn = db()
    try:
        if not after and not updated_after:
            rows = conn.execute(
                f"SELECT {cols} FROM messages WHERE {where_conv}1=1 "
                "ORDER BY id DESC LIMIT ?",
                (*conv_arg, limit)).fetchall()[::-1]
        elif updated_after:
            rows = conn.execute(
                f"SELECT {cols} FROM messages "
                f"WHERE {where_conv}(id > ? OR updated_at > ?) "
                "ORDER BY id ASC LIMIT ?",
                (*conv_arg, after, updated_after, limit)).fetchall()
        else:  # 旧版页面只传 after:保持原语义,不回放全部历史
            rows = conn.execute(
                f"SELECT {cols} FROM messages "
                f"WHERE {where_conv}id > ? ORDER BY id ASC LIMIT ?",
                (*conv_arg, after, limit)).fetchall()
    finally:
        conn.close()
    out = []
    for r in rows:
        m = dict(r)
        name = m.pop("media_name", None)
        if name and m.get("kind") in ("image", "file"):
            m["file_url"] = "/api/media/" + name
            if m["kind"] == "image":
                m["image_url"] = m["file_url"]
        out.append(m)
    return out


def stream_start(text: str, conv_id=None, to_msg_id=None) -> dict:
    """开始一条流式回复:气泡先出现,后续用 stream_append 分段长出来。"""
    set_agent_status("")
    return add_message("assistant", text, status="streaming",
                       conv_id=conv_id, to_msg_id=to_msg_id)


def stream_append(msg_id: int, chunk: str, finish: bool = False) -> dict:
    conn = db()
    try:
        cur = conn.execute(
            "UPDATE messages SET text=text||?, status=?, updated_at=? "
            "WHERE id=? AND direction='assistant' AND status='streaming'",
            (chunk or "", "done" if finish else "streaming",
             _now_ms(), int(msg_id)))
        conn.commit()
        if not cur.rowcount:
            raise SystemExit(f"消息 {msg_id} 不是进行中的流式回复")
    finally:
        conn.close()
    if finish:
        set_agent_status("")
    return {"id": int(msg_id), "status": "done" if finish else "streaming"}


def _sniff_image_mime(head: bytes):
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if head.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "image/webp"
    if head[:6] in (b"GIF87a", b"GIF89a"):
        return "image/gif"
    return None


def _clean_original_name(name: str) -> str:
    name = Path(str(name or "file")).name
    name = "".join(c for c in name if c.isprintable() and c not in '"\\/')
    return (name.strip() or "file")[:120]


def _validate_media(ext: str, head: bytes, sample: bytes):
    """按扩展名白名单 + 文件头校验，返回 (kind, mime) 或 (None, 错误)。"""
    ext = ext.lower()
    if ext not in FILE_TYPES:
        return None, "不支持这种文件类型"
    if ext in IMAGE_TYPES:
        mime = _sniff_image_mime(head)
        if not mime:
            return None, "图片文件头校验失败"
        return "image", mime
    if ext == ".pdf" and not head.startswith(b"%PDF"):
        return None, "PDF 文件头校验失败"
    if ext in (".docx", ".xlsx", ".pptx", ".zip") and not head.startswith(b"PK"):
        return None, "压缩包/Office 文件头校验失败"
    if ext in (".txt", ".md", ".csv", ".json"):
        if b"\x00" in sample:
            return None, "文本文件校验失败"
        try:
            sample.decode("utf-8")
        except UnicodeDecodeError:
            # 样本可能截断在多字节字符中间，只在明显非 UTF-8 时拒绝
            try:
                sample[:-3].decode("utf-8")
            except UnicodeDecodeError:
                return None, "文本文件须为 UTF-8 编码"
    return "file", FILE_TYPES[ext]


def _store_media_bytes(data: bytes, original_name: str):
    if not data or len(data) > MAX_FILE_BYTES:
        raise ValueError(f"文件大小须在 1 字节到 {MAX_FILE_BYTES // 1024 // 1024} MiB 之间")
    original = _clean_original_name(original_name)
    ext = Path(original).suffix.lower()
    kind, mime_or_err = _validate_media(ext, data[:16], data[:65536])
    if not kind:
        raise ValueError(mime_or_err)
    if kind == "image":
        ext = {v: k for k, v in IMAGE_TYPES.items() if k != ".jpeg"}[mime_or_err]
    MEDIA_DIR.mkdir(mode=0o700, exist_ok=True)
    os.chmod(MEDIA_DIR, 0o700)
    name = f"{int(time.time())}-{secrets.token_hex(8)}{ext}"
    dest = MEDIA_DIR / name
    fd = os.open(dest, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        os.write(fd, data)
    finally:
        os.close(fd)
    return kind, name, mime_or_err, original, len(data)


def add_media_message(direction: str, path: str, caption: str = "",
                      conv_id=None, to_msg_id=None) -> dict:
    """把本地图片/文件复制进私有 media 目录，并写入一条附件消息。"""
    src = Path(path).expanduser()
    if not src.is_file():
        raise SystemExit(f"文件不存在: {src}")
    try:
        kind, name, mime, original, size = _store_media_bytes(
            src.read_bytes(), src.name)
    except ValueError as e:
        raise SystemExit(str(e))
    return add_message(direction, caption.strip(), kind=kind,
                       media_name=name, media_mime=mime,
                       original_name=original, media_size=size,
                       conv_id=conv_id, to_msg_id=to_msg_id)


def add_image_message(path: str, caption: str = "") -> dict:
    return add_media_message("assistant", path, caption)


def add_upload_message(data: bytes, original_name: str,
                       caption: str = "", conv_id=None) -> dict:
    kind, name, mime, original, size = _store_media_bytes(data, original_name)
    return add_message("user", caption.strip()[:MAX_TEXT], kind=kind,
                       media_name=name, media_mime=mime,
                       original_name=original, media_size=size,
                       conv_id=conv_id)


def _pending_where() -> str:
    # 未处理、且未被领取（或领取已超时，说明处理者可能已退出）
    return ("direction='user' AND processed=0 AND "
            "(claimed_at IS NULL OR claimed_at < ?)")


def pending_count() -> int:
    """只计数、不领取。供 hook 高频轮询，轻量且不会抢走消息。"""
    conn = db()
    try:
        return conn.execute(
            f"SELECT COUNT(*) FROM messages WHERE {_pending_where()}",
            (int(time.time()) - CLAIM_TTL,)).fetchone()[0]
    finally:
        conn.close()


def pending_messages(claim: bool = True) -> list:
    """列未处理消息；默认原子领取，避免多个被唤醒的处理者重复回复。"""
    conn = db()
    try:
        now = int(time.time())
        rows = conn.execute(
            "SELECT id, ts, direction, text, kind, media_name, "
            "original_name, media_size, conv_id FROM messages "
            f"WHERE {_pending_where()} ORDER BY id ASC",
            (now - CLAIM_TTL,)).fetchall()

        def enrich(r):
            m = dict(r)
            name = m.pop("media_name", None)
            if name:
                # 仅供本机 worker 读取附件，不经 HTTP 暴露
                m["attachment_path"] = str(MEDIA_DIR / name)
            return m

        if claim and rows:
            claimed = []
            for r in rows:
                cur = conn.execute(
                    "UPDATE messages SET claimed_at=? WHERE id=? AND "
                    "processed=0 AND (claimed_at IS NULL OR claimed_at < ?)",
                    (now, r["id"], now - CLAIM_TTL))
                if cur.rowcount:
                    claimed.append(enrich(r))
            conn.commit()
            return claimed
        return [enrich(r) for r in rows]
    finally:
        conn.close()


def mark_processed(ids) -> int:
    conn = db()
    try:
        cur = conn.executemany(
            "UPDATE messages SET processed=1, updated_at=? "
            "WHERE id=? AND direction='user'",
            [(_now_ms(), int(i)) for i in ids],
        )
        # 任务收尾:清掉工作状态与停止请求,页面提示随之消失
        conn.execute(
            "UPDATE agent_state SET status_text='', stop_for=NULL, "
            "conv_id=NULL, status_updated_at=? WHERE id=1", (_now_ms(),))
        conn.commit()
        return cur.rowcount
    finally:
        conn.close()


VOICE_CSS = r'''
  #voiceBtn { flex:0 0 auto; width:46px; height:46px; border-radius:50%;
    border:1px solid var(--border); background:var(--surface); color:var(--text);
    cursor:pointer; display:flex; align-items:center; justify-content:center; }
  #voiceBtn svg { width:22px; height:22px; }
  #voiceOverlay { position:fixed; inset:0; z-index:60; display:flex;
    flex-direction:column; align-items:center; justify-content:center; gap:18px;
    padding:28px 20px calc(28px + env(safe-area-inset-bottom));
    background:radial-gradient(120% 90% at 50% 0%, #33415e 0%, #171d2b 55%, #0d1119 100%);
    color:#f2f4f8; text-align:center; }
  #voiceTop { position:absolute; top:calc(16px + env(safe-area-inset-top));
    left:0; right:0; font-size:15px; letter-spacing:.14em; opacity:.85; }
  #voiceOrb { position:relative; width:196px; height:196px; border-radius:50%;
    border:0; cursor:pointer; padding:0;
    background:radial-gradient(circle at 34% 30%, #ffc98a 0%, #f59a5c 42%, #e06a72 78%, #c94f63 100%);
    box-shadow:0 18px 60px #e06a7255, inset 0 2px 10px #ffffff66;
    display:flex; align-items:center; justify-content:center;
    transform:scale(var(--orb-scale, 1)); transition:transform .12s ease; }
  #voiceOrb svg { width:104px; height:104px; pointer-events:none; }
  #voiceOrb::before, #voiceOrb::after { content:""; position:absolute; inset:0;
    border-radius:50%; border:2px solid #ffb35c88; opacity:0; pointer-events:none; }
  #voiceOverlay[data-state="listening"] #voiceOrb::before { animation:voicePing 1.8s ease-out infinite; }
  #voiceOverlay[data-state="listening"] #voiceOrb::after { animation:voicePing 1.8s ease-out .9s infinite; }
  #voiceOverlay[data-state="speaking"] #voiceOrb { animation:voiceTalk .55s ease-in-out infinite alternate; }
  #voiceOverlay[data-state="thinking"] #voiceOrb { animation:voiceThink 1.6s ease-in-out infinite; }
  #voiceOverlay[data-state="muted"] #voiceOrb,
  #voiceOverlay[data-state="idle"] #voiceOrb { filter:grayscale(.55) brightness(.8); }
  @keyframes voicePing { 0% { transform:scale(1); opacity:.75; }
    100% { transform:scale(1.55); opacity:0; } }
  @keyframes voiceTalk { from { transform:scale(1); } to { transform:scale(1.07); } }
  @keyframes voiceThink { 0%,100% { transform:scale(.97); filter:brightness(.92); }
    50% { transform:scale(1.03); filter:brightness(1.12); } }
  #voiceStatus { font-size:19px; font-weight:600; min-height:26px; }
  #voiceCaption { max-width:640px; min-height:52px; font-size:16px; line-height:1.6;
    color:#dbe2ef; white-space:pre-wrap; word-break:break-word; }
  #voiceSub { font-size:13px; color:#93a0b8; max-width:520px; line-height:1.6; }
  #voiceControls { display:flex; gap:14px; margin-top:8px; }
  #voiceControls button { min-width:88px; padding:13px 20px; border-radius:999px;
    border:1px solid #ffffff33; background:#ffffff14; color:#f2f4f8;
    font-size:16px; cursor:pointer; }
  #voiceControls button:active { background:#ffffff2b; }
  #voiceEnd { background:#d64545 !important; border-color:#d64545 !important; }
  #voicePicker { display:flex; align-items:center; gap:10px; max-width:92vw;
    font-size:14px; color:#c6d0e2; }
  #voiceSelect { max-width:min(62vw, 360px); padding:10px 12px; border-radius:999px;
    border:1px solid #ffffff33; background:#ffffff14; color:#f2f4f8;
    font-size:14px; cursor:pointer; }
  #voiceSelect option { color:#171d2b; }
  #voicePreview { padding:10px 18px; border-radius:999px; cursor:pointer;
    border:1px solid #ffffff33; background:#ffffff14; color:#f2f4f8; font-size:14px; }
  #voicePreview:active { background:#ffffff2b; }
'''

VOICE_JS = r'''
// ---------------- 语音对话模式（官方式全屏语音：听→想→说，可打断） ----------------
// 识别用浏览器 Web Speech API（Chrome/Edge 支持，Firefox 暂不支持），
// 朗读用 speechSynthesis。回复仍走原有消息通道：语音转文字后按普通消息
// 发送，助手的文字回复经 SSE 到达后自动朗读；朗读时持续聆听，检测到
// 与正在朗读内容无关的新语音即打断（回声过滤），也可点圆球/「打断」。
(function () {
var SR = window.SpeechRecognition || window.webkitSpeechRecognition;
var synth = window.speechSynthesis || null;
var voice = {
on: false, state: 'idle', recog: null, recogOn: false, muted: false,
baseline: 0, queue: [], speaking: '', spokenNorm: '', swallowUntil: 0,
restartTimer: null, resumeTimer: null, stream: null, audioCtx: null,
levelTimer: null, zhVoice: null
};
var STOP_WORDS = ['停', '停下', '停一下', '别说了', '不要说了', '安静', '打住'];

function el(id) { return document.getElementById(id);}
function setState(state, status) {
voice.state = state;
el('voiceOverlay').dataset.state = state;
if (status) el('voiceStatus').textContent = status;
el('voiceInterrupt').style.visibility =
state === 'speaking'? 'visible': 'hidden';
}
function caption(text) { el('voiceCaption').textContent = text || '';}
function normalize(s) {
return (s || '').toLowerCase().replace(
/[\s，。！？、；：,.!?;:"“”‘’「」『』（）()[\]…—\-~～·]/g, '');
}
function isStopWord(s) { return STOP_WORDS.indexOf(normalize(s)) >= 0;}
function isEcho(s) {
var n = normalize(s), sp = voice.spokenNorm;
if (!n) return true;
if (!sp) return false;
if (sp.indexOf(n) >= 0) return true;
if (n.length < 4) return false;
var hit = 0;
for (var i = 0; i < n.length; i++) if (sp.indexOf(n[i]) >= 0) hit++;
return hit / n.length > 0.78;
}

// ---- 朗读 ----
// 音色打分：优先在线自然/神经音色（Edge 的 Natural 系列最像真人），
// 避开老式 Desktop SAPI 音色；同级里偏好活泼温暖的晓伊/晓晓，
// 不选播音腔。用户在下拉里挑过的音色记在 localStorage，下次沿用。
var VOICE_KEY = 'muse-chat-voice';
function voiceScore(v) {
var n = v.name.toLowerCase(), lang = (v.lang || '').toLowerCase(), s = 0;
if (lang === 'zh-cn') s += 50; else if (lang.indexOf('zh') === 0) s += 15;
if (n.indexOf('natural') >= 0) s += 120;
if (n.indexOf('online') >= 0) s += 90;
if (n.indexOf('neural') >= 0) s += 80;
if (n.indexOf('premium') >= 0 || n.indexOf('enhanced') >= 0) s += 60;
if (n.indexOf('google') >= 0) s += 30;
if (n.indexOf('desktop') >= 0) s -= 70;
var pref = ['xiaoyi', '晓伊', 'xiaoxiao', '晓晓', 'xiaochen', '晓辰',
'xiaohan', '晓涵', 'xiaomeng', '晓梦', 'xiaorui', '晓睿', 'yunxia', '云夏',
'yunxi', '云希', 'tingting', '婷婷', 'meijia', '美佳', 'yunyang', '云扬'];
for (var i = 0; i < pref.length; i++) {
if (n.indexOf(pref[i]) >= 0) { s += 60 - i; break; }
}
['huihui', '慧慧', 'kangkang', '康康', 'yaoyao', '瑶瑶'].forEach(function (bad) {
if (n.indexOf(bad) >= 0) s -= 45;
});
return s;
}
function pickVoice() {
if (!synth) return;
var vs = synth.getVoices().filter(function (v) {
return (v.lang || '').toLowerCase().indexOf('zh') === 0;
}).sort(function (a, b) { return voiceScore(b) - voiceScore(a); });
var saved = null;
try { saved = localStorage.getItem(VOICE_KEY); } catch (_) {}
voice.zhVoice = vs.filter(function (v) {
return saved && (v.voiceURI === saved || v.name === saved);
})[0] || vs[0] || null;
var sel = el('voiceSelect');
if (sel) {
sel.innerHTML = '';
vs.forEach(function (v) {
var o = document.createElement('option');
o.value = v.voiceURI || v.name;
o.textContent = v.name + '（' + v.lang + '）';
sel.appendChild(o);
});
if (voice.zhVoice) sel.value = voice.zhVoice.voiceURI || voice.zhVoice.name;
sel.disabled = !vs.length;
if (!vs.length) {
var o2 = document.createElement('option');
o2.textContent = '当前浏览器没有中文音色';
sel.appendChild(o2);
}
}
}
if (synth) { pickVoice(); synth.onvoiceschanged = pickVoice;}

function cleanForSpeech(text) {
return (text || '')
.replace(/```[\s\S]*?```/g, '。代码部分我写在聊天里了。')
.replace(/!\[([^\]]*)\]\([^)]*\)/g, '')
.replace(/\[([^\]]*)\]\([^)]*\)/g, '$1')
.replace(/https?:\/\/\S+/g, '')
.replace(/[*_`#>]/g, '')
.replace(/^\s*[-+]\s+/gm, '')
.replace(/^\s*\d+[.、)]\s+/gm, '')
.replace(/\p{Extended_Pictographic}/gu, '')
.replace(/\s+/g, ' ')
.trim();
}
function splitChunks(text) {
var parts = text.match(/[^。！？!?；;\n]+[。！？!?；;]?/g) || [text];
var chunks = [], cur = '';
parts.forEach(function (p) {
p = p.trim();
if (!p) return;
if ((cur + p).length > 160 && cur) { chunks.push(cur); cur = p;}
else cur += p;
});
if (cur) chunks.push(cur);
return chunks;
}
function enqueueSpeak(text) {
if (!synth) { caption(text); return;}
var clean = cleanForSpeech(text);
if (!clean) return;
voice.queue = voice.queue.concat(splitChunks(clean));
if (voice.state!== 'speaking') speakNext();
}
function speakNext() {
if (!voice.on) return;
var chunk = voice.queue.shift();
if (!chunk) {
voice.speaking = '';
if (!voice.muted) setState('listening', '聆听中，请说话');
else setState('muted', '已静音');
return;
}
voice.speaking = chunk;
voice.spokenNorm = (voice.spokenNorm + normalize(chunk)).slice(-240);
setState('speaking', ASSISTANT_NAME + '说话中…开口即可打断');
caption(chunk);
var u = new SpeechSynthesisUtterance(chunk);
u.lang = 'zh-CN';
if (voice.zhVoice) u.voice = voice.zhVoice;
u.rate = 1.0;
u.pitch = 1.02;
u.onend = u.onerror = function () {
if (voice.speaking === chunk) { voice.speaking = ''; speakNext();}
};
synth.speak(u);
}
function interruptSpeaking() {
voice.queue = [];
voice.speaking = '';
voice.swallowUntil = Date.now() + 1500;
if (synth) synth.cancel();
if (!voice.muted) setState('listening', '聆听中，请说话');
}

// ---- 聆听 ----
function handleFinal(text) {
text = (text || '').trim();
if (!text ||!voice.on) return;
if (Date.now() < voice.swallowUntil && (isEcho(text) || isStopWord(text))) return;
if (voice.state === 'speaking' && isEcho(text)) return;
caption('你：' + text);
setState('thinking', '思考中…');
sendText(text, true).then(function (ok) {
if (!ok && voice.on) {
setState('listening', '没发出去，请再说一次');
}
});
}
function onResult(e) {
var interim = '', finals = [];
for (var i = e.resultIndex; i < e.results.length; i++) {
var t = e.results[i][0].transcript;
if (e.results[i].isFinal) finals.push(t); else interim += t;
}
var combined = (finals.join('') + interim).trim();
if (voice.state === 'speaking' && combined) {
if (isStopWord(combined)) { interruptSpeaking(); caption(''); return;}
if (!isEcho(combined) && normalize(combined).length >= 3) {
interruptSpeaking(); // 语音打断：停朗读，转入聆听
}
}
if (interim && voice.state!== 'speaking') caption(interim);
if (finals.length) handleFinal(finals.join(''));
}
function startRecognition() {
if (!SR ||!voice.on || voice.muted || voice.recogOn) return;
var recog = new SR();
voice.recog = recog;
recog.lang = 'zh-CN';
recog.continuous = true;
recog.interimResults = true;
recog.maxAlternatives = 1;
recog.onresult = onResult;
recog.onerror = function (e) {
if (e.error === 'not-allowed' || e.error === 'service-not-allowed') {
setState('idle', '麦克风权限被拒绝');
caption('请在浏览器地址栏允许本站使用麦克风，然后重新进入语音对话。');
voice.muted = true;
} else if (e.error === 'network') {
caption('语音识别服务连不上（需要能访问浏览器厂商的识别服务），可先打字聊天。');
}
// no-speech / aborted 等交给 onend 自动重启
};
recog.onend = function () {
voice.recogOn = false;
if (voice.on &&!voice.muted) {
clearTimeout(voice.restartTimer);
voice.restartTimer = setTimeout(startRecognition, 250);
}
};
try { recog.start(); voice.recogOn = true;} catch (_) { voice.recogOn = false;}
}
function stopRecognition() {
clearTimeout(voice.restartTimer);
if (voice.recog) { try { voice.recog.stop();} catch (_) {}}
voice.recogOn = false;
}

// ---- 音量律动（仅作视觉反馈，失败不影响识别） ----
function startLevelMeter() {
if (!navigator.mediaDevices ||!navigator.mediaDevices.getUserMedia) return;
navigator.mediaDevices.getUserMedia({
audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true}
}).then(function (stream) {
if (!voice.on) { stream.getTracks().forEach(function (t) { t.stop();}); return;}
voice.stream = stream;
var AC = window.AudioContext || window.webkitAudioContext;
if (!AC) return;
voice.audioCtx = new AC();
var analyser = voice.audioCtx.createAnalyser();
analyser.fftSize = 256;
voice.audioCtx.createMediaStreamSource(stream).connect(analyser);
var buf = new Uint8Array(analyser.frequencyBinCount);
voice.levelTimer = setInterval(function () {
if (voice.state!== 'listening') {
el('voiceOrb').style.setProperty('--orb-scale', 1);
return;
}
analyser.getByteTimeDomainData(buf);
var sum = 0;
for (var i = 0; i < buf.length; i++) {
var v = (buf[i] - 128) / 128; sum += v * v;
}
var rms = Math.sqrt(sum / buf.length);
el('voiceOrb').style.setProperty(
'--orb-scale', (1 + Math.min(rms * 1.6, 0.16)).toFixed(3));
}, 90);
}).catch(function () { /* 无音量反馈不影响语音对话本身 */});
}
function stopLevelMeter() {
clearInterval(voice.levelTimer);
if (voice.stream) voice.stream.getTracks().forEach(function (t) { t.stop();});
if (voice.audioCtx) voice.audioCtx.close().catch(function () {});
voice.stream = null; voice.audioCtx = null;
}

// ---- 进入 / 退出 ----
function enterVoice() {
voice.on = true;
voice.muted = false;
voice.baseline = lastId;
voice.queue = []; voice.speaking = ''; voice.spokenNorm = '';
el('voiceMute').textContent = '静音';
el('voiceOverlay').classList.remove('hidden');
if (!SR) {
setState('idle', '当前浏览器不支持语音识别');
caption('Firefox 暂不支持网页语音识别，听你说话需要用 Chrome 或 Edge 打开本页。' +
'（朗读在当前浏览器可用，但没有识别就组不成对话。）');
el('voiceSub').textContent = '点「结束」回到文字聊天';
return;
}
el('voiceSub').textContent =
'戴耳机效果最好 · 我说话时你开口即可打断 · 说完停顿一下会自动发送';
setState('listening', '聆听中，请说话');
caption('');
startLevelMeter();
startRecognition();
// Chrome 长朗读防暂停
clearInterval(voice.resumeTimer);
voice.resumeTimer = setInterval(function () {
if (synth && synth.speaking && synth.paused) synth.resume();
}, 5000);
enqueueSpeak('我在，听你说。');
}
function exitVoice() {
voice.on = false;
stopRecognition();
stopLevelMeter();
clearInterval(voice.resumeTimer);
voice.queue = []; voice.speaking = '';
if (synth) synth.cancel();
el('voiceOverlay').classList.add('hidden');
setState('idle', '');
}

// 新回复到达（SSE/轮询渲染时回调）：语音模式下自动朗读
window.voiceOnMessage = function (m) {
if (!voice.on || m.direction!== 'assistant' || m.id <= voice.baseline) return;
if (m.kind === 'image') enqueueSpeak(m.text ? '我发了一张图片。' + m.text : '我发了一张图片，你看一下。');
else if (m.kind === 'file') enqueueSpeak(m.text ? '我发了一个文件。' + m.text : '我发了一个文件，你看一下。');
else enqueueSpeak(m.text);
};

el('voiceBtn').onclick = enterVoice;
el('voiceEnd').onclick = exitVoice;
function previewVoice() {
if (!synth || !voice.zhVoice) return;
voice.queue = []; voice.speaking = '';
synth.cancel();
enqueueSpeak('你好，我是' + ASSISTANT_NAME + '。这个声音听起来怎么样？以后我就用它陪你聊天啦。');
}
el('voicePreview').onclick = previewVoice;
el('voiceSelect').onchange = function () {
var uri = this.value;
var v = synth.getVoices().filter(function (x) {
return (x.voiceURI || x.name) === uri;
})[0];
if (!v) return;
voice.zhVoice = v;
try { localStorage.setItem(VOICE_KEY, uri); } catch (_) {}
previewVoice();
};
el('voiceInterrupt').onclick = function () {
if (voice.state === 'speaking') interruptSpeaking();
};
el('voiceOrb').onclick = function () {
if (voice.state === 'speaking') interruptSpeaking();
else if (voice.muted && SR) el('voiceMute').click();
};
el('voiceMute').onclick = function () {
if (!SR) return;
voice.muted =!voice.muted;
el('voiceMute').textContent = voice.muted? '取消静音': '静音';
if (voice.muted) {
stopRecognition();
if (voice.state!== 'speaking') setState('muted', '已静音');
} else {
startRecognition();
if (voice.state!== 'speaking') setState('listening', '聆听中，请说话');
}
};
document.addEventListener('keydown', function (e) {
if (voice.on && e.key === 'Escape') exitVoice();
});
})();
'''


# ---------------------------------------------------------------- 页面
def page_html(nonce: str) -> str:
    # 单页应用：未登录显示登录框，已登录显示聊天。所有消息文本用
    # textContent 渲染，天然防 XSS。样式内联，CSP 用 nonce 放行脚本。
    name = html.escape(ASSISTANT_NAME)
    initial = html.escape(ASSISTANT_NAME[:1].upper())
    has_avatar = AVATAR_PATH.is_file()
    avatar_html = ('<img src="/avatar.webp" alt="">' if has_avatar
                   else f'<span class="avatar-initial" aria-hidden="true">{initial}</span>')
    favicon_html = ('<link rel="icon" type="image/webp" href="/avatar.webp">'
                    if has_avatar else "")
    name_js = json.dumps(ASSISTANT_NAME, ensure_ascii=False)
    avatar_js = json.dumps(avatar_html, ensure_ascii=False)
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<meta name="theme-color" media="(prefers-color-scheme: light)" content="#2f3b52">
<meta name="theme-color" media="(prefers-color-scheme: dark)" content="#1b2233">
<title>{name}</title>
{favicon_html}
<style>
  :root {{ color-scheme: light dark;
    --bg:#f2f3f5; --text:#1c1e21; --header-bg:#2f3b52; --header-text:#fff;
    --surface:#fff; --border:#ccd0d5; --input-bg:#fff; --muted:#68707c;
    --user-bg:#2f6fed; --user-text:#fff; --assistant-bg:#fff;
    --err:#c0392b; --primary-bg:#2f3b52; --shadow:#00000014;
    --msg-shadow:#00000012; --ctx-color:#2e9e5b; --ctx-glow:#2e9e5b66; }}
  @media (prefers-color-scheme: dark) {{
    :root {{ --bg:#121418; --text:#e6e8eb; --header-bg:#1b2233;
      --surface:#1e2128; --border:#3a3f4a; --input-bg:#1e2128;
      --muted:#9aa3b2; --user-bg:#2f6fed; --assistant-bg:#262a33;
      --err:#ff8a80; --primary-bg:#2f6fed; --shadow:#00000066;
      --msg-shadow:#00000040; }}
  }}
  * {{ box-sizing: border-box; }}
  body {{ margin:0; font-family:-apple-system,"PingFang SC","Microsoft YaHei",sans-serif;
         background:var(--bg); color:var(--text); }}
  header {{ background:var(--header-bg); color:var(--header-text); padding:12px 16px; font-size:17px;
           display:flex; justify-content:space-between; align-items:center;
           position:sticky; top:0; z-index:60; }}
  header button {{ background:transparent; border:1px solid #ffffff66; color:var(--header-text);
                  border-radius:6px; padding:4px 10px; cursor:pointer; }}
  main {{ max-width:720px; margin:0 auto; padding:16px; }}
  #login {{ max-width:360px; margin:12vh auto; background:var(--surface); border-radius:12px;
           padding:28px 24px; box-shadow:0 2px 12px var(--shadow); }}
  #login h1 {{ font-size:20px; margin:0 0 18px; text-align:center; }}
  input[type=password], textarea {{ width:100%; padding:11px; border:1px solid var(--border);
           border-radius:8px; font-size:16px; background:var(--input-bg); color:var(--text); }}
  input[type=password]::placeholder, textarea::placeholder {{ color:var(--muted); }}
  .primary {{ width:100%; margin-top:14px; padding:11px; border:0; border-radius:8px;
             background:var(--primary-bg); color:#fff; font-size:16px; cursor:pointer; }}
  #err {{ color:var(--err); min-height:20px; margin-top:10px; font-size:14px; text-align:center; }}
  #msgs {{ display:flex; flex-direction:column; gap:10px; padding-bottom:16px; }}
  .msg {{ max-width:82%; padding:11px 15px; border-radius:18px; white-space:pre-wrap;
         word-break:break-word; line-height:1.5; font-size:15px; }}
  .msg.user {{ align-self:flex-end; background:var(--user-bg); color:var(--user-text); }}
  .msg.assistant {{ align-self:flex-start; background:var(--assistant-bg);
               box-shadow:0 1px 3px var(--msg-shadow); }}
  .time {{ font-size:11px; opacity:.65; margin-top:4px; }}
  .msg-wrap {{ display:flex; flex-direction:column; max-width:100%; min-width:0; }}
  .row.user .msg-wrap {{ align-items:flex-end; }}
  .msg-actions {{ display:flex; gap:2px; margin-top:3px; padding:0 4px;
    opacity:0; transition:opacity .15s ease; }}
  .row:hover .msg-actions, .row:focus-within .msg-actions {{ opacity:1; }}
  @media (hover:none) {{ .msg-actions {{ opacity:.6; }} }}
  .act-btn {{ width:30px; height:30px; padding:0; border:0; border-radius:8px;
    background:transparent; color:var(--muted); cursor:pointer;
    display:flex; align-items:center; justify-content:center; }}
  .act-btn:hover {{ background:var(--surface); color:var(--text);
    box-shadow:0 1px 3px var(--msg-shadow); }}
  .act-btn svg {{ width:16px; height:16px; pointer-events:none; }}
  .act-btn.done {{ color:#2e9e5b; }}
  .msg img.chat-img {{ display:block; width:min(420px, 100%); max-width:100%;
    height:auto; border-radius:12px; cursor:zoom-in; background:var(--bg); }}
  .msg .caption {{ margin-top:8px; }}
  .msg a.file-card {{ display:flex; align-items:center; gap:10px; color:inherit;
    text-decoration:none; min-width:min(260px, 62vw); }}
  .msg .file-icon {{ flex:0 0 auto; width:38px; height:38px; border-radius:10px;
    display:flex; align-items:center; justify-content:center;
    background:color-mix(in srgb, currentColor 14%, transparent); font-size:19px; }}
  .msg .file-name {{ font-weight:600; word-break:break-all; }}
  .msg .file-size {{ font-size:12px; opacity:.7; margin-top:2px; }}
  #attachBtn {{ flex:0 0 auto; width:46px; height:46px; border-radius:50%;
    border:1px solid var(--border); background:var(--surface); color:var(--text);
    cursor:pointer; display:flex; align-items:center; justify-content:center; }}
  #attachBtn svg {{ width:21px; height:21px; }}
  #fileChip {{ position:sticky; bottom:70px; margin:0 0 8px; padding:9px 13px;
    border:1px solid var(--border); border-radius:12px; background:var(--surface);
    display:flex; align-items:center; gap:10px; font-size:14px; }}
  #fileChip span {{ flex:1; word-break:break-all; }}
  #fileChip button {{ border:0; background:transparent; color:var(--muted);
    font-size:17px; cursor:pointer; }}
  .row {{ display:flex; gap:8px; align-items:flex-end; max-width:88%; }}
  .row.assistant {{ align-self:flex-start; }}
  .row.user {{ align-self:flex-end; }}
  .row .msg {{ max-width:100%; }}
  .avatar {{ flex:0 0 auto; width:36px; height:36px; border-radius:50%;
             background:linear-gradient(145deg,#ffb35c,#f07f4f 55%,#d95d6a);
             box-shadow:0 2px 6px #d95d6a55, inset 0 1px 2px #ffffff88;
             display:flex; align-items:center; justify-content:center;
             overflow:hidden; }}
  .avatar img {{ width:100%; height:100%; object-fit:cover; display:block; }}
  .avatar-initial {{ display:flex; align-items:center; justify-content:center;
    width:100%; height:100%; border-radius:50%; background:#2f6fed; color:#fff;
    font-weight:700; font-size:15px; }}
  .avatar.small .avatar-initial {{ font-size:13px; }}
  .avatar svg {{ width:24px; height:24px; }}
  .avatar.small {{ width:28px; height:28px; box-shadow:0 0 8px var(--ctx-glow); }}
  /* 上下文光圈:顶栏头像外圈的三色分段进度环。绿段 0–5万、黄段 5–15万、
     红段 15–30万,像进度条一样逐段填充,每段只显本段颜色;底圈以同色淡色
     预显三段区域。周长 C=113.1(r=18),绿/黄/红段长 18.85/37.7/56.55 */
  #avatarBtn {{ width:40px; height:40px; display:inline-flex; align-items:center;
    justify-content:center; }}
  #ctxRing {{ position:absolute; inset:0; width:40px; height:40px;
    pointer-events:none; }}
  #ctxRing .ctx-seg-bg {{ fill:none; stroke-width:3; }}
  #ctxRing .ctx-seg-green-bg {{ stroke:#2e9e5b40; stroke-dasharray:18.85 113.1; }}
  #ctxRing .ctx-seg-yellow-bg {{ stroke:#e0a10040; stroke-dasharray:37.7 113.1; }}
  #ctxRing .ctx-seg-red-bg {{ stroke:#d9534f40; stroke-dasharray:56.55 113.1; }}
  #ctxRing .ctx-seg {{ fill:none; stroke-width:3.5; stroke-linecap:butt;
    stroke-dasharray:0 113.1; transition:stroke-dasharray .6s ease; }}
  #ctxRing .ctx-seg-green {{ stroke:#2e9e5b;
    filter:drop-shadow(0 0 3px #2e9e5b66); }}
  #ctxRing .ctx-seg-yellow {{ stroke:#e0a100;
    filter:drop-shadow(0 0 3px #e0a10066); }}
  #ctxRing .ctx-seg-red {{ stroke:#d9534f;
    filter:drop-shadow(0 0 3px #d9534f77); }}
  #ctxRing .ctx-tick {{ stroke:#ffffff88; stroke-width:1.6; }}
  .row.assistant .avatar {{ box-shadow:0 0 0 2px var(--ctx-color),
    0 0 10px var(--ctx-glow); transition:box-shadow .3s ease; }}
  .avatar.small svg {{ width:19px; height:19px; }}
  #typing {{ align-self:flex-start; color:var(--muted); font-size:13px;
             padding:2px 4px 2px 44px; display:flex; align-items:center;
             gap:7px; flex-wrap:wrap; }}
  #typing .dots {{ display:inline-flex; gap:3px; }}
  #typing .dots i {{ width:5px; height:5px; border-radius:50%;
             background:var(--muted); animation:typingBounce 1.2s infinite; }}
  #typing .dots i:nth-child(2) {{ animation-delay:.15s; }}
  #typing .dots i:nth-child(3) {{ animation-delay:.3s; }}
  @keyframes typingBounce {{ 0%,60%,100% {{ transform:translateY(0); opacity:.45; }}
             30% {{ transform:translateY(-4px); opacity:1; }} }}
  #typingElapsed {{ opacity:.75; font-variant-numeric:tabular-nums; }}
  #stopBtn {{ border:1px solid var(--border); background:var(--surface);
             color:var(--muted); border-radius:999px; padding:2px 11px;
             font-size:12px; cursor:pointer; }}
  #stopBtn:disabled {{ opacity:.5; cursor:default; }}
  .msg.streaming .msg-body::after {{ content:"▍"; color:var(--muted);
             animation:cursorBlink 1s steps(1) infinite; }}
  @keyframes cursorBlink {{ 50% {{ opacity:0; }} }}
  header .brand {{ display:flex; align-items:center; gap:9px; }}
  #composer {{ position:sticky; bottom:0; background:var(--bg); padding:10px 0 14px;
              display:flex; gap:8px; align-items:flex-end; }}
  #composer textarea {{ flex:1; resize:none; min-height:46px; max-height:40vh;
                       height:46px; overflow-y:hidden; border-radius:23px;
                       padding:11px 17px; line-height:1.35; outline:none;
                       transition:border-color .15s ease, box-shadow .15s ease,
                                  border-radius .15s ease; }}
  #composer textarea.multiline {{ border-radius:18px; }}
  #composer textarea:focus {{ border-color:var(--user-bg);
                       box-shadow:0 0 0 3px color-mix(in srgb, var(--user-bg) 22%, transparent); }}
  #send {{ flex:0 0 auto; height:46px; padding:0 20px; border:0; border-radius:23px;
          background:var(--user-bg); color:#fff; font-size:16px; cursor:pointer; }}
  #scrollBottomBtn {{ position:fixed; z-index:55; width:42px; height:42px;
    right:max(14px, calc(50% - 360px + 14px)); bottom:84px; border-radius:50%;
    border:1px solid var(--border); background:var(--surface); color:var(--text);
    box-shadow:0 4px 16px var(--shadow), 0 1px 4px var(--msg-shadow);
    cursor:pointer; display:flex; align-items:center; justify-content:center;
    animation:panelIn .16s ease-out; }}
  #scrollBottomBtn svg {{ width:20px; height:20px; pointer-events:none; }}
  #scrollBottomBtn:active {{ transform:translateY(1px); }}
  #scrollBottomBadge {{ position:absolute; top:-5px; right:-5px; min-width:19px;
    height:19px; padding:0 5px; border-radius:999px; background:var(--user-bg);
    color:#fff; font-size:11px; font-weight:600; line-height:19px;
    text-align:center; box-shadow:0 1px 4px var(--msg-shadow); }}
  .hidden {{ display:none !important; }}
  #avatarBtn {{ position:relative; flex:0 0 auto; padding:0; border:0; background:transparent;
    cursor:pointer; border-radius:50%; line-height:0; }}
  #avatarBtn:focus-visible {{ outline:2px solid #fff; outline-offset:2px; }}
  #avatarDot {{ position:absolute; right:4px; bottom:4px; width:10px; height:10px;
    border-radius:50%; background:#9aa3b2; border:2px solid var(--header-bg); }}
  #avatarDot.ok {{ background:#2e9e5b; }}
  #avatarDot.bad {{ background:#d9534f; }}
  .row.assistant .avatar {{ cursor:pointer; }}
  #panel {{ position:fixed; top:64px; left:12px; z-index:70;
    width:min(430px, calc(100vw - 24px)); max-height:min(72vh, 600px); overflow:auto;
    background:var(--surface); border:1px solid var(--border);
    border-radius:16px; box-shadow:0 12px 36px var(--shadow), 0 2px 8px var(--msg-shadow);
    animation:panelIn .16s ease-out; }}
  @keyframes panelIn {{ from {{ opacity:0; transform:translateY(-6px); }}
             to {{ opacity:1; transform:translateY(0); }} }}
  .panel-head {{ position:sticky; top:0; background:var(--surface); z-index:1;
    padding:11px 14px; display:flex; align-items:center; gap:8px;
    font-size:14px; font-weight:600; border-bottom:1px solid var(--border); }}
  #panelClose {{ flex:0 0 auto; border:1px solid var(--border); background:transparent;
    color:var(--muted); border-radius:50%; width:26px; height:26px; padding:0;
    font-size:16px; line-height:1; cursor:pointer; }}
  #panelDot {{ flex:0 0 auto; width:9px; height:9px; border-radius:50%; background:#9aa3b2; }}
  #panelDot.ok {{ background:#2e9e5b; }}
  #panelDot.bad {{ background:#d9534f; }}
  #panelHeadline {{ flex:1; min-width:0; }}
  #panelRefresh {{ border:1px solid var(--border); background:transparent; color:var(--muted);
    border-radius:999px; padding:3px 10px; font-size:12px; cursor:pointer; }}
  #panelBody {{ padding:2px 14px 12px; font-size:13.5px; line-height:1.55; }}
  .panel-row {{ display:flex; gap:10px; padding:6px 0; border-top:1px solid var(--border); }}
  .panel-row:first-child {{ border-top:0; }}
  .panel-k {{ flex:0 0 74px; color:var(--muted); }}
  .panel-v {{ flex:1; min-width:0; word-break:break-word; }}
  .panel-v.bad {{ color:var(--err); font-weight:600; }}
  #panelFoot {{ color:var(--muted); font-size:12px; padding-top:7px; }}
  #panelActions {{ position:sticky; bottom:0; background:var(--surface);
    display:flex; gap:8px; padding:10px 14px 14px;
    border-top:1px solid var(--border); }}
  #panelActions button {{ flex:1; padding:9px 10px; border-radius:10px;
    border:1px solid var(--border); background:var(--bg); color:var(--text);
    font-size:14px; cursor:pointer; }}
  #panelActions button:hover {{ background:var(--surface);
    box-shadow:0 1px 4px var(--msg-shadow); }}
  #panelActions button:active {{ transform:translateY(1px); }}
  #panelActions #out {{ color:var(--err); }}
  #convTitle {{ font-size:13px; opacity:.85; max-width:32vw; overflow:hidden;
    text-overflow:ellipsis; white-space:nowrap; }}
  #convBtn {{ position:relative; }}
  #convBadge {{ position:absolute; top:-6px; right:-6px; min-width:18px; height:18px;
    padding:0 5px; border-radius:999px; background:#e0a100; color:#fff;
    font-size:11px; font-weight:600; line-height:18px; text-align:center; }}
  #convPanel {{ position:fixed; top:64px; right:12px; z-index:70;
    width:min(380px, calc(100vw - 24px)); max-height:min(72vh, 600px); overflow:auto;
    background:var(--surface); border:1px solid var(--border);
    border-radius:16px; box-shadow:0 12px 36px var(--shadow), 0 2px 8px var(--msg-shadow);
    animation:panelIn .16s ease-out; }}
  .conv-head {{ position:sticky; top:0; background:var(--surface); z-index:1;
    padding:11px 14px; display:flex; align-items:center; gap:8px;
    font-size:14px; font-weight:600; border-bottom:1px solid var(--border); }}
  .conv-head span {{ flex:1; }}
  #newConvBtn2 {{ border:0; border-radius:999px; padding:5px 12px;
    background:var(--user-bg); color:#fff; font-size:13px; cursor:pointer; }}
  #convClose {{ flex:0 0 auto; border:1px solid var(--border); background:transparent;
    color:var(--muted); border-radius:50%; width:26px; height:26px; padding:0;
    font-size:16px; line-height:1; cursor:pointer; }}
  .conv-item {{ display:flex; align-items:stretch; width:100%;
    border-top:1px solid var(--border); background:transparent; color:var(--text);
    font-size:14px; }}
  .conv-item:first-child {{ border-top:0; }}
  .conv-item.active {{ background:color-mix(in srgb, var(--user-bg) 12%, transparent); }}
  .conv-main {{ flex:1; min-width:0; text-align:left; border:0;
    background:transparent; color:inherit; padding:10px 6px 10px 14px;
    cursor:pointer; font-size:14px; }}
  .conv-del {{ flex:0 0 auto; align-self:center; margin-right:10px;
    border:1px solid var(--border); background:transparent; color:var(--muted);
    border-radius:999px; padding:3px 9px; font-size:12px; cursor:pointer; }}
  .conv-del:hover {{ color:var(--err); border-color:var(--err); }}
  .conv-comp {{ flex:0 0 auto; align-self:center; margin-right:6px;
    border:1px solid var(--border); background:transparent; color:var(--muted);
    border-radius:999px; padding:3px 9px; font-size:12px; cursor:pointer; }}
  .conv-comp:not(:disabled) {{ color:#b97f00; border-color:#e0a100;
    background:color-mix(in srgb, #e0a100 14%, transparent); font-weight:600; }}
  .conv-comp:disabled {{ opacity:.45; cursor:not-allowed; }}
  .conv-item .cc {{ color:var(--muted); font-size:12px; margin-top:2px; }}
  .conv-item .cc.yellow {{ color:#b97f00; }}
  .conv-item .cc.red {{ color:var(--err); }}
  .conv-item .ct {{ font-weight:600; display:flex; align-items:center; gap:7px; }}
  .conv-item .cp {{ color:var(--muted); font-size:12.5px; margin-top:3px;
    overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }}
  .conv-pending {{ background:#e0a100; color:#fff; border-radius:999px;
    padding:0 7px; font-size:11px; font-weight:600; line-height:17px; }}
  .conv-cur {{ color:var(--user-bg); font-size:11px; font-weight:600; }}
  #emptyState {{ text-align:center; color:var(--muted); padding:56px 24px 24px;
    font-size:14.5px; line-height:1.7; }}
  #emptyState .big {{ font-size:17px; color:var(--text); font-weight:600; }}
{VOICE_CSS}
</style>
</head>
<body>
<header><span class="brand"><button id="avatarBtn" type="button" title="快捷栏：上下文与账号操作" aria-label="{name}头像，点击打开快捷栏（上下文与账号操作）" aria-haspopup="dialog" aria-expanded="false" aria-controls="panel"><svg id="ctxRing" viewBox="0 0 40 40" aria-hidden="true"><circle class="ctx-seg-bg ctx-seg-green-bg" cx="20" cy="20" r="18" transform="rotate(-90 20 20)"></circle><circle class="ctx-seg-bg ctx-seg-yellow-bg" cx="20" cy="20" r="18" transform="rotate(-30 20 20)"></circle><circle class="ctx-seg-bg ctx-seg-red-bg" cx="20" cy="20" r="18" transform="rotate(90 20 20)"></circle><circle id="ctxSegGreen" class="ctx-seg ctx-seg-green" cx="20" cy="20" r="18" transform="rotate(-90 20 20)"></circle><circle id="ctxSegYellow" class="ctx-seg ctx-seg-yellow" cx="20" cy="20" r="18" transform="rotate(-30 20 20)"></circle><circle id="ctxSegRed" class="ctx-seg ctx-seg-red" cx="20" cy="20" r="18" transform="rotate(90 20 20)"></circle><line class="ctx-tick" x1="33.4" y1="12.3" x2="37.8" y2="9.8"></line><line class="ctx-tick" x1="20" y1="35.4" x2="20" y2="39.6"></line></svg><span class="avatar small" aria-hidden="true">{avatar_html}</span><span id="avatarDot" aria-hidden="true"></span></button>{name}<span id="convTitle"></span></span>
  <span><button id="newConvBtn" class="hidden" title="新建一个完全空白的对话窗口">＋ 新窗口</button>
  <button id="convBtn" class="hidden" title="对话窗口列表" aria-haspopup="dialog" aria-expanded="false" aria-controls="convPanel">窗口<span id="convBadge" class="hidden"></span></button></span></header>
<div id="convPanel" class="hidden" role="dialog" aria-label="对话窗口列表">
  <div class="conv-head"><span>对话窗口</span><button id="newConvBtn2" type="button">＋ 新窗口</button><button id="convClose" type="button" title="关闭窗口列表" aria-label="关闭窗口列表">×</button></div>
  <div id="convList"></div>
</div>
<div id="panel" class="hidden" role="dialog" aria-label="快捷栏：上下文与账号操作">
  <div class="panel-head"><span id="panelDot" class="ok" aria-hidden="true"></span><span id="panelHeadline">快捷栏</span><button id="panelRefresh" type="button">刷新</button><button id="panelClose" type="button" title="关闭快捷栏" aria-label="关闭快捷栏">×</button></div>
  <div id="panelBody"><div class="panel-row"><span class="panel-k">上下文</span><span class="panel-v">加载中…</span></div></div>
  <div id="panelActions"><button id="chg" type="button">改密码</button><button id="out" type="button">退出</button></div>
</div>
<main>
  <section id="login">
    <h1>登录</h1>
    <input type="password" id="pw" placeholder="密码" autocomplete="current-password">
    <button class="primary" id="loginBtn">进入</button>
    <div id="err"></div>
  </section>
  <section id="chat" class="hidden">
    <div id="emptyState" class="hidden"><div class="big">新窗口 · 完全空白</div>这个窗口不带旧窗口的对话上下文（长期记忆里的定案还在）。<br>发第一条消息开始聊吧，旧窗口随时可在右上角「窗口」里切换回来。</div>
    <div id="msgs"></div>
    <div id="typing" class="hidden"><span id="typingText">{name}正在思考</span><span class="dots" aria-hidden="true"><i></i><i></i><i></i></span><span id="typingElapsed"></span><button id="stopBtn" type="button" title="请求{name}停下当前任务（协作式，{name}会在下一步确认）">停止</button></div>
    <div id="fileChip" class="hidden"><span id="fileChipName"></span><button id="fileChipRemove" title="移除文件" aria-label="移除文件">×</button></div>
    <button id="scrollBottomBtn" class="hidden" type="button" title="回到底部" aria-label="回到底部，看最新消息"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><polyline points="6 9 12 15 18 9"/></svg><span id="scrollBottomBadge" class="hidden"></span></button>
    <div id="composer">
      <button id="attachBtn" title="发送图片或文件" aria-label="发送图片或文件"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="m21.44 11.05-9.19 9.19a6 6 0 0 1-8.49-8.49l8.57-8.57A4 4 0 1 1 18 8.84l-8.59 8.57a2 2 0 0 1-2.83-2.83l8.49-8.48"/></svg></button>
      <input type="file" id="fileInput" class="hidden" accept=".png,.jpg,.jpeg,.webp,.gif,.pdf,.txt,.md,.csv,.json,.docx,.xlsx,.pptx,.zip">
      <textarea id="text" placeholder="给{name}发消息…" maxlength="{MAX_TEXT}"></textarea>
      <button id="voiceBtn" title="语音对话" aria-label="进入语音对话"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><rect x="9" y="2" width="6" height="12" rx="3"/><path d="M5 10a7 7 0 0 0 14 0"/><line x1="12" y1="19" x2="12" y2="22"/></svg></button>
      <button id="send">发送</button>
    </div>
  </section>
</main>
  <section id="voiceOverlay" class="hidden" data-state="idle" aria-label="语音对话">
    <div id="voiceTop">语 音 对 话 · {name}</div>
    <button id="voiceOrb" aria-label="语音状态，点按可打断"><svg viewBox="0 0 100 100" aria-hidden="true"><g fill="#fff7ec"><ellipse cx="50" cy="66" rx="21" ry="16"/><ellipse cx="24" cy="48" rx="9" ry="13" transform="rotate(-18 24 48)"/><ellipse cx="41" cy="35" rx="9" ry="14" transform="rotate(-6 41 35)"/><ellipse cx="60" cy="35" rx="9" ry="14" transform="rotate(6 60 35)"/><ellipse cx="77" cy="48" rx="9" ry="13" transform="rotate(18 77 48)"/></g></svg></button>
    <div id="voiceStatus">聆听中</div>
    <div id="voiceCaption"></div>
    <div id="voiceSub">戴耳机效果最好 · 我说话时你开口即可打断</div>
    <div id="voicePicker">
      <label for="voiceSelect">音色</label>
      <select id="voiceSelect" aria-label="选择{name}的音色"></select>
      <button id="voicePreview">试听</button>
    </div>
    <div id="voiceControls">
      <button id="voiceMute">静音</button>
      <button id="voiceInterrupt">打断</button>
      <button id="voiceEnd">结束</button>
    </div>
  </section>
<script nonce="{nonce}">
const $ = id => document.getElementById(id);
const ASSISTANT_NAME = {name_js};
let lastId = 0, lastUpd = 0, timer = null, events = null, retryTimer = null;
const rendered = {{}};  // id -> {{m, body, timeEl, wrap, div}}
let agentStatusText = '', typingSince = null, typingTimer = null;
let stopClicked = false;
let currentConv = null, convList = [], convTimer = null;
function convName(c) {{
  if (!c) return '';
  // 窗口名最多 7 个字(服务端已保证,这里再兜底截断)
  return (c.title || ('窗口 ' + c.id)).slice(0, 7);
}}
function updateConvTitle() {{
  const c = convList.find(x => x.id === currentConv);
  // 顶栏只显示助手名 + 当前窗口名
  $('convTitle').textContent = c ? convName(c) : '';
  document.title = c ? ('{name} ' + convName(c)) : '{name}';
}}
function updateEmptyState() {{
  const empty = !$('chat').classList.contains('hidden')
    && Object.keys(rendered).length === 0;
  $('emptyState').classList.toggle('hidden', !empty);
}}
function renderConvList() {{
  const box = $('convList'); box.textContent = '';
  let otherPending = 0;
  convList.forEach(c => {{
    if (c.id !== currentConv && c.pending) otherPending += c.pending;
    const b = document.createElement('div');
    b.className = 'conv-item' + (c.id === currentConv ? ' active' : '');
    const main = document.createElement('button');
    main.type = 'button'; main.className = 'conv-main';
    const t = document.createElement('div'); t.className = 'ct';
    const name = document.createElement('span'); name.textContent = convName(c);
    t.appendChild(name);
    if (c.id === currentConv) {{
      const cur = document.createElement('span'); cur.className = 'conv-cur';
      cur.textContent = '当前'; t.appendChild(cur);
    }}
    if (c.pending) {{
      const p = document.createElement('span'); p.className = 'conv-pending';
      p.textContent = '待回复 ' + c.pending; t.appendChild(p);
    }}
    const pv = document.createElement('div'); pv.className = 'cp';
    pv.textContent = c.msg_count
      ? ((c.preview || '') + (c.last_ts ? ' · ' + fmt(c.last_ts) : ''))
      : '完全空白 · 还没有消息';
    main.appendChild(t); main.appendChild(pv);
    // 本窗口的上下文档位:压缩按钮在黄档起激活,档位一眼可见
    const tier = c.context_tier || 'green';
    const tierName = tier === 'red' ? '红' : (tier === 'yellow' ? '黄' : '绿');
    const cc = document.createElement('div');
    cc.className = 'cc' + (tier === 'green' ? '' : ' ' + tier);
    cc.textContent = '上下文 ' + tierName + '档 · 约 '
      + fmtWan(c.context_tokens) + ' token'
      + (c.context_checkpoint
         ? ' · 已压缩至消息 #' + c.context_checkpoint : '');
    main.appendChild(cc);
    main.onclick = () => switchConv(c.id);
    b.appendChild(main);
    const comp = document.createElement('button');
    comp.type = 'button'; comp.className = 'conv-comp';
    comp.textContent = '压缩上下文';
    comp.disabled = !c.compress_available;
    comp.title = c.compress_available
      ? '把这个窗口的对话压缩成摘要，{name}之后只带摘要继续聊，光圈会回落（原始消息不删）'
      : '光圈还在绿档，不需要压缩；黄档起这个按钮会激活';
    comp.onclick = (e) => {{ e.stopPropagation(); compressConv(c); }};
    b.appendChild(comp);
    const del = document.createElement('button');
    del.type = 'button'; del.className = 'conv-del';
    del.textContent = '删除';
    del.title = '永久删除这个窗口及其全部消息';
    del.onclick = (e) => {{ e.stopPropagation(); deleteConv(c); }};
    b.appendChild(del);
    box.appendChild(b);
  }});
  const badge = $('convBadge');
  badge.textContent = otherPending > 99 ? '99+' : String(otherPending);
  badge.classList.toggle('hidden', otherPending <= 0);
  updateConvTitle();
}}
async function fetchConversations() {{
  try {{
    const {{status, data}} = await api('/api/conversations');
    if (status !== 200) return false;
    convList = data.conversations || [];
    renderConvList();
    return true;
  }} catch (_) {{ return false; }}
}}
function setConvPanelOpen(open) {{
  if (open && $('chat').classList.contains('hidden')) return;
  $('convPanel').classList.toggle('hidden', !open);
  $('convBtn').setAttribute('aria-expanded', open ? 'true' : 'false');
  if (open) fetchConversations();
}}
function resetChatView() {{
  $('msgs').textContent = '';
  for (const k in rendered) delete rendered[k];
  lastId = 0; lastUpd = 0; unseenCount = 0; stickToBottom = true;
  agentStatusText = ''; stopClicked = false;
  hideTyping();
  if (events) {{ events.close(); events = null; }}
  if (timer) {{ clearInterval(timer); timer = null; }}
  clearTimeout(retryTimer);
  updateEmptyState(); updateScrollBtn();
}}
async function switchConv(id) {{
  setConvPanelOpen(false);
  if (id === currentConv) return;
  saveDraft();
  currentConv = id;
  try {{ localStorage.setItem('muse-chat-conv', String(id)); }} catch (_) {{}}
  resetChatView();
  loadDraft();
  renderConvList();
  await poll();
  scrollToBottom();
  startEvents();
  fetchConversations();
  $('text').focus();
}}
async function newConv() {{
  const cur = convList.find(x => x.id === currentConv);
  if (cur && !cur.msg_count && Object.keys(rendered).length === 0) {{
    setConvPanelOpen(false);
    $('text').focus();
    return;
  }}
  const {{status, data}} = await api('/api/conversations', {{
    method: 'POST', body: '{{}}'}});
  if (status === 200 && data.conversation) {{
    await fetchConversations();
    await switchConv(data.conversation.id);
  }} else {{
    alert((data && data.error) || '新建窗口失败');
  }}
}}
async function deleteConv(c) {{
  const isLast = convList.length <= 1;
  let tip = c.msg_count
    ? ('永久删除窗口「' + convName(c) + '」？其中 ' + c.msg_count
       + ' 条消息及附件将一并删除，无法恢复。')
    : ('删除空窗口「' + convName(c) + '」？它还没有任何消息。');
  if (isLast) tip += '\\n这是最后一个窗口，删除后会自动创建一个空窗口作为当前窗口。';
  if (!confirm(tip)) return;
  const {{status, data}} = await api('/api/conversations/delete', {{
    method: 'POST', body: JSON.stringify({{conv_id: c.id}})}});
  if (status === 200 && data.ok) {{
    try {{ localStorage.removeItem('muse-chat-draft-' + c.id); }} catch (_) {{}}
    await fetchConversations();
    if (c.id === currentConv) {{
      // 删掉的是当前窗口:切到服务端自动补的空窗口(删空时),
      // 否则切到最近活跃的窗口;没有主窗口,不再固定回 1 号
      const next = (data.new_conversation
          && convList.find(x => x.id === data.new_conversation.id))
        || convList[0];
      $('text').value = '';
      currentConv = null;
      if (next) await switchConv(next.id);
    }}
  }} else {{
    alert((data && data.error) || '删除窗口失败');
  }}
}}
async function compressConv(c) {{
  if (!c.compress_available) return;
  const tierName = c.context_tier === 'red' ? '红' : '黄';
  const tip = '压缩窗口「' + convName(c) + '」的上下文？\\n'
    + '当前光圈 ' + tierName + '档，约 ' + fmtWan(c.context_tokens)
    + ' token。\\n{name}会把已有对话写成摘要，之后只带摘要继续聊，'
    + '光圈会回落。原始消息不删，页面仍可翻看全部历史。';
  if (!confirm(tip)) return;
  const {{status, data}} = await api('/api/conversations/compress', {{
    method: 'POST', body: JSON.stringify({{conv_id: c.id}})}});
  if (status === 200 && data.ok) {{
    setConvPanelOpen(false);
    await fetchConversations();
    if (c.id !== currentConv) {{
      await switchConv(c.id);
    }} else {{
      showTyping('{name}正在压缩上下文');
      poll();
    }}
  }} else {{
    alert((data && data.error) || '压缩请求失败');
  }}
}}
if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
let stickToBottom = true, unseenCount = 0;
function isNearBottom() {{
  const doc = document.documentElement;
  return doc.scrollHeight - window.scrollY - window.innerHeight < 140;
}}
function updateScrollBtn() {{
  const btn = $('scrollBottomBtn');
  if (!btn) return;
  const composer = $('composer');
  let lift = composer ? composer.offsetHeight + 14 : 84;
  const chip = $('fileChip');
  if (chip && !chip.classList.contains('hidden')) lift += chip.offsetHeight + 8;
  btn.style.bottom = lift + 'px';
  const chatOpen = !$('chat').classList.contains('hidden');
  const near = isNearBottom();
  if (near) unseenCount = 0;
  btn.classList.toggle('hidden', !chatOpen || near);
  const badge = $('scrollBottomBadge');
  if (badge) {{
    badge.textContent = unseenCount > 99 ? '99+' : String(unseenCount);
    badge.classList.toggle('hidden', unseenCount <= 0);
  }}
}}
function scrollToBottom() {{
  stickToBottom = true; unseenCount = 0;
  const go = () => window.scrollTo(0, document.documentElement.scrollHeight);
  go();
  requestAnimationFrame(() => requestAnimationFrame(go));
  setTimeout(go, 120);
  setTimeout(updateScrollBtn, 150);
}}
function scrollToBottomSmooth() {{
  stickToBottom = true; unseenCount = 0;
  window.scrollTo({{top: document.documentElement.scrollHeight, behavior: 'smooth'}});
  setTimeout(updateScrollBtn, 450);
}}
function maybeScrollToBottom(isNewAssistant) {{
  if (stickToBottom) {{
    window.scrollTo(0, document.documentElement.scrollHeight);
    requestAnimationFrame(updateScrollBtn);
  }} else {{
    if (isNewAssistant) unseenCount++;
    updateScrollBtn();
  }}
}}
function autoGrow() {{
  const box = $('text');
  if (!box) return;
  box.style.height = 'auto';
  const max = Math.min(Math.round(window.innerHeight * 0.4), 220);
  const target = box.scrollHeight + 2;
  box.style.height = Math.min(target, max) + 'px';
  box.style.overflowY = target > max ? 'auto' : 'hidden';
  box.classList.toggle('multiline', target > 54);
  if (stickToBottom) window.scrollTo(0, document.documentElement.scrollHeight);
  updateScrollBtn();
}}
window.addEventListener('scroll', () => {{
  stickToBottom = isNearBottom();
  updateScrollBtn();
}}, {{passive: true}});
window.addEventListener('resize', () => {{ autoGrow(); }});
$('scrollBottomBtn').onclick = scrollToBottomSmooth;
function showTyping(text) {{
  $('typingText').textContent = text;
  $('typing').classList.remove('hidden');
  if (!typingSince) {{
    typingSince = Date.now();
    stopClicked = false;
    $('stopBtn').disabled = false;
    $('stopBtn').textContent = '停止';
    const tick = () => {{
      const s = Math.floor((Date.now() - typingSince) / 1000);
      $('typingElapsed').textContent = s >= 3 ? '已等待 ' + s + ' 秒' : '';
    }};
    tick();
    typingTimer = setInterval(tick, 1000);
  }}
  maybeScrollToBottom(false);
}}
function hideTyping() {{
  $('typing').classList.add('hidden');
  typingSince = null;
  if (typingTimer) {{ clearInterval(typingTimer); typingTimer = null; }}
}}
function recomputeTyping() {{
  // 优先级:助手上报的工作状态 > 有未处理消息时的默认思考提示
  if (stopClicked) return;  // 已请求停止,保持提示直到助手确认收尾
  if (agentStatusText) return showTyping(agentStatusText);
  const pending = Object.values(rendered).some(
    r => r.m.direction === 'user' && !r.m.processed);
  const streaming = Object.values(rendered).some(
    r => r.m.direction === 'assistant' && r.m.status === 'streaming');
  if (pending && !streaming) showTyping('{name}正在思考');
  else hideTyping();
}}
function applyAgentStatus(s) {{
  if (!s) return;
  // 状态提示只属于它所在的窗口,别的窗口不显示
  agentStatusText = (!s.conv_id || s.conv_id === currentConv)
    ? (s.text || '') : '';
  const pending = Object.values(rendered).some(
    r => r.m.direction === 'user' && !r.m.processed);
  if (!pending) stopClicked = false;  // 任务已收尾,停止提示一并撤下
  recomputeTyping();
  if (s.conv_id && s.conv_id !== currentConv) fetchConversations();
}}
const PAW = {avatar_js};
async function api(path, opts = {{}}) {{
  opts.headers = Object.assign({{'X-Chat-Client':'1','Content-Type':'application/json'}},
                               opts.headers || {{}});
  const r = await fetch(path, opts);
  const data = await r.json().catch(() => ({{}}));
  return {{status: r.status, data}};
}}
function fmt(ts) {{
  const d = new Date(ts * 1000);
  return d.toLocaleString('zh-CN', {{hour12:false}});
}}
function fmtSize(n) {{
  if (n < 1024) return n + ' B';
  if (n < 1024 * 1024) return (n / 1024).toFixed(1) + ' KB';
  return (n / 1024 / 1024).toFixed(1) + ' MB';
}}
const ACT_ICONS = {{
  copy: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>',
  check: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round" stroke-linejoin="round"><path d="M20 6 9 17l-5-5"/></svg>',
  quote: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15a2 2 0 0 1-2 2H7l-4 4V5a2 2 0 0 1 2-2h14a2 2 0 0 1 2 2z"/></svg>',
  speak: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><polygon points="11 5 6 9 2 9 2 15 6 15 11 19 11 5"/><path d="M15.54 8.46a5 5 0 0 1 0 7.07"/><path d="M19.07 4.93a10 10 0 0 1 0 14.14"/></svg>',
  edit: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M17 3a2.85 2.83 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z"/></svg>',
  download: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>'
}};
function actBtn(icon, label, onclick) {{
  const b = document.createElement('button');
  b.type = 'button';
  b.className = 'act-btn';
  b.title = label;
  b.setAttribute('aria-label', label);
  b.innerHTML = ACT_ICONS[icon];
  b.onclick = () => onclick(b);
  return b;
}}
async function copyMsgText(text, btn) {{
  let ok = false;
  try {{
    await navigator.clipboard.writeText(text);
    ok = true;
  }} catch (_) {{
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try {{ ok = document.execCommand('copy'); }} catch (_) {{}}
    ta.remove();
  }}
  if (ok) {{
    const old = btn.innerHTML;
    btn.innerHTML = ACT_ICONS.check;
    btn.classList.add('done');
    btn.title = '已复制';
    setTimeout(() => {{
      btn.innerHTML = old;
      btn.classList.remove('done');
      btn.title = '复制';
    }}, 1300);
  }} else {{
    alert('复制失败，请长按消息手动复制');
  }}
}}
function speakMsgText(text) {{
  const synth = window.speechSynthesis;
  if (!synth) {{ alert('当前浏览器不支持朗读'); return; }}
  if (synth.speaking) {{ synth.cancel(); return; }}
  const clean = text.replace(/[*_`#>]/g, '').replace(/https?:\\/\\/\\S+/g, '');
  const u = new SpeechSynthesisUtterance(clean);
  u.lang = 'zh-CN';
  const zh = synth.getVoices().filter(v =>
    (v.lang || '').toLowerCase().indexOf('zh') === 0);
  if (zh.length) u.voice = zh[0];
  synth.speak(u);
}}
function fillComposer(text) {{
  const box = $('text');
  box.value = text;
  autoGrow();
  box.focus();
  box.setSelectionRange(box.value.length, box.value.length);
  box.scrollIntoView({{block: 'nearest'}});
}}
function isCompressRequest(m) {{
  return !!(m.text && m.text.indexOf('【手动压缩上下文】') === 0);
}}
function displayText(m) {{
  // 压缩请求消息的正文是给助手的操作说明,页面上只显示简短提示
  return isCompressRequest(m)
    ? '手动压缩上下文（已请求{name}把本窗口对话压缩成摘要）' : m.text;
}}
function msgActions(m) {{
  const bar = document.createElement('div');
  bar.className = 'msg-actions';
  if (isCompressRequest(m)) return bar;
  const text = m.text || m.original_name || '';
  if (text) {{
    bar.appendChild(actBtn('copy', '复制', b => copyMsgText(text, b)));
    bar.appendChild(actBtn('quote', '引用', () =>
      fillComposer(text.split('\\n').map(l => '> ' + l).join('\\n') + '\\n\\n')));
    if (m.text) {{
      bar.appendChild(actBtn('speak', '朗读（再点一次停止）',
        () => speakMsgText(m.text)));
    }}
    if (m.direction === 'user' && m.kind === 'text') {{
      bar.appendChild(actBtn('edit', '编辑重发（不改历史消息）',
        () => fillComposer(m.text)));
    }}
  }}
  if ((m.kind === 'image' || m.kind === 'file') && m.file_url) {{
    bar.appendChild(actBtn('download', '下载 / 打开原文件',
      () => window.open(m.file_url, '_blank', 'noopener')));
  }}
  return bar;
}}
function timeLabel(m) {{
  return fmt(m.ts)
    + (m.direction === 'user' && !m.processed ? ' · 待回复' : '')
    + (m.status === 'streaming' ? ' · 正在输入' : '');
}}
function render(m) {{
  if (m.conv_id && currentConv && m.conv_id !== currentConv) return;
  lastUpd = Math.max(lastUpd, m.updated_at || 0);
  const prev = rendered[m.id];
  if (prev) {{
    // 流式追加 / 已处理标记等原地更新:刷新同一个气泡,不重复渲染
    const wasStreaming = prev.m.status === 'streaming';
    prev.m = m;
    if (prev.body) prev.body.textContent = displayText(m);
    prev.div.classList.toggle('streaming', m.status === 'streaming');
    prev.timeEl.textContent = timeLabel(m);
    const oldBar = prev.wrap.querySelector('.msg-actions');
    if (oldBar) oldBar.replaceWith(msgActions(m));
    if (m.direction === 'assistant' && m.status === 'streaming')
      maybeScrollToBottom(false);
    if (wasStreaming && m.status !== 'streaming'
        && window.voiceOnMessage) voiceOnMessage(m);
    recomputeTyping();
    return;
  }}
  const row = document.createElement('div');
  row.className = 'row ' + m.direction;
  if (m.direction === 'assistant') {{
    const av = document.createElement('div');
    av.className = 'avatar'; av.title = '{name} · 点我打开快捷栏'; av.innerHTML = PAW;
    row.appendChild(av);
  }}
  const div = document.createElement('div');
  div.className = 'msg ' + m.direction;
  if (m.kind === 'image' && m.image_url) {{
    const img = document.createElement('img');
    img.className = 'chat-img';
    img.src = m.image_url;
    img.alt = m.text || '{name}发的图片';
    img.loading = 'lazy';
    img.title = '点击查看大图';
    img.onclick = () => window.open(m.image_url, '_blank', 'noopener');
    img.onload = () => maybeScrollToBottom(false);
    div.appendChild(img);
    if (m.text) {{
      const cap = document.createElement('div');
      cap.className = 'caption';
      cap.textContent = m.text;
      div.appendChild(cap);
    }}
  }} else if (m.kind === 'file' && m.file_url) {{
    const a = document.createElement('a');
    a.className = 'file-card';
    a.href = m.file_url;
    a.target = '_blank';
    a.rel = 'noopener';
    const icon = document.createElement('div');
    icon.className = 'file-icon';
    icon.textContent = '📄';
    const meta = document.createElement('div');
    const name = document.createElement('div');
    name.className = 'file-name';
    name.textContent = m.original_name || '文件';
    const size = document.createElement('div');
    size.className = 'file-size';
    size.textContent = m.media_size ? fmtSize(m.media_size) + ' · 点击下载' : '点击下载';
    meta.append(name, size);
    a.append(icon, meta);
    div.appendChild(a);
    if (m.text) {{
      const cap = document.createElement('div');
      cap.className = 'caption';
      cap.textContent = m.text;
      div.appendChild(cap);
    }}
  }} else {{
    const body = document.createElement('div');
    body.className = 'msg-body';
    body.textContent = displayText(m);
    div.appendChild(body);
  }}
  if (m.status === 'streaming') div.classList.add('streaming');
  const t = document.createElement('div');
  t.className = 'time';
  t.textContent = timeLabel(m);
  div.appendChild(t);
  const wrap = document.createElement('div');
  wrap.className = 'msg-wrap';
  wrap.appendChild(div);
  wrap.appendChild(msgActions(m));
  row.appendChild(wrap);
  $('msgs').appendChild(row);
  lastId = Math.max(lastId, m.id);
  rendered[m.id] = {{m, div, wrap, timeEl: t,
                     body: div.querySelector('.msg-body')}};
  // 流式中的回复先不朗读,等它结束时在原地更新分支里触发
  if (m.status !== 'streaming' && window.voiceOnMessage) voiceOnMessage(m);
  recomputeTyping();
  updateEmptyState();
  // 自己刚发的消息总是回到底部;助手的新消息只在贴着底部时跟随,
  // 正在上滑看历史时不打扰,改由回到底部箭头上的计数提醒
  if (m.direction === 'user') scrollToBottom();
  else maybeScrollToBottom(true);
}}
async function poll() {{
  if (!currentConv) return;
  const {{status, data}} = await api(
    '/api/messages?conv=' + currentConv + '&after=' + lastId
    + '&upd=' + lastUpd);
  if (status === 401) return showLogin();
  (data.messages || []).forEach(render);
  applyAgentStatus(data.agent_status);
  applyContextRing(data.context);
  updateEmptyState();
}}
function startEvents() {{
  if (!window.EventSource || events || !currentConv) return;
  events = new EventSource('/api/events?conv=' + currentConv
    + '&after=' + lastId + '&upd=' + lastUpd);
  events.onmessage = e => {{ try {{ render(JSON.parse(e.data)); }} catch (_) {{}} }};
  events.addEventListener('status', e => {{
    try {{ applyAgentStatus(JSON.parse(e.data)); }} catch (_) {{}}
  }});
  events.addEventListener('context', e => {{
    try {{ applyContextRing(JSON.parse(e.data)); }} catch (_) {{}}
  }});
  events.onerror = () => {{
    // SSE 断开：先轮询兜底，5 秒后重连推送
    if (events) {{ events.close(); events = null; }}
    poll();
    if (!timer) timer = setInterval(poll, 3000);
    clearTimeout(retryTimer);
    retryTimer = setTimeout(() => {{
      if (timer) {{ clearInterval(timer); timer = null; }}
      startEvents();
    }}, 5000);
  }};
}}
function panelRow(k, v, bad) {{
  const row = document.createElement('div'); row.className = 'panel-row';
  const kk = document.createElement('span'); kk.className = 'panel-k'; kk.textContent = k;
  const vv = document.createElement('span'); vv.className = 'panel-v' + (bad ? ' bad' : '');
  vv.textContent = v;
  row.appendChild(kk); row.appendChild(vv);
  return row;
}}
let lastContext = null;
function fmtWan(n) {{
  n = Number(n) || 0;
  return n >= 10000 ? (Math.round(n / 1000) / 10) + ' 万' : String(Math.round(n));
}}
function applyContextRing(ctx) {{
  if (!ctx || ctx.tokens == null) return;
  lastContext = ctx;
  const colors = {{green: ['#2e9e5b', '#2e9e5b66'],
                   yellow: ['#e0a100', '#e0a10066'],
                   red: ['#d9534f', '#d9534f77']}};
  const pair = colors[ctx.tier] || colors.green;
  document.documentElement.style.setProperty('--ctx-color', pair[0]);
  document.documentElement.style.setProperty('--ctx-glow', pair[1]);
  const C = 113.1;
  // 三色分段填充:绿段 0–5万、黄段 5–15万、红段 15–30万(满圈标尺)。
  // 像进度条一样动态走动:已走过的段整段显本段颜色,当前段只填到当前
  // 位置,未到的段保持淡色底圈,不整圈一起变色。
  const tokens = Math.max(0, Number(ctx.tokens) || 0);
  const scale = Number(ctx.ring_scale_tokens) || 300000;
  const yStart = Number(ctx.yellow_tokens) || 50000;
  const rStart = Number(ctx.red_tokens) || 150000;
  const segs = [['ctxSegGreen', 0, yStart],
                ['ctxSegYellow', yStart, rStart],
                ['ctxSegRed', rStart, scale]];
  segs.forEach(function(s) {{
    const el = $(s[0]);
    if (!el) return;
    const filled = Math.max(0, Math.min(s[2] - s[1], tokens - s[1]));
    const len = C * filled / scale;
    el.style.strokeDasharray = len.toFixed(2) + ' ' + C;
  }});
  const desc = '上下文光圈：约 ' + fmtWan(ctx.tokens) + ' token · 占 100 万约 '
    + ctx.capacity_percent + '% · ' + (ctx.tier_label || '')
    + '（满圈 = 30 万风险标尺，三段逐段填充：绿段 0–5 万、黄段 5–15 万、红段 15–30 万）';
  const btn = $('avatarBtn');
  btn.title = desc + ' · 点击打开快捷栏';
  btn.setAttribute('aria-label', '{name}头像，' + desc + '。点击打开快捷栏（上下文与账号操作）');
  // 同步窗口列表里该窗口的档位:光圈一进黄档,压缩按钮立刻激活
  const entry = convList.find(x => x.id === ctx.conv_id);
  if (entry && entry.context_tier !== ctx.tier) {{
    entry.context_tier = ctx.tier;
    entry.context_tokens = ctx.tokens;
    entry.context_checkpoint = ctx.checkpoint;
    entry.compress_available = !!ctx.compress_available;
    if (!$('convPanel').classList.contains('hidden')) renderConvList();
  }} else if (entry) {{
    entry.context_tokens = ctx.tokens;
    entry.context_checkpoint = ctx.checkpoint;
  }}
}}
function appendContextRow(body, d) {{
  const ctx = (d && d.context) || lastContext;
  if (!ctx) return;
  applyContextRing(ctx);
  const tierName = ctx.tier === 'red' ? '红' : (ctx.tier === 'yellow' ? '黄' : '绿');
  body.appendChild(panelRow('上下文光圈',
    '头像外圈 ' + tierName + '档 · 约 ' + fmtWan(ctx.tokens) + ' token'
    + '（占 100 万约 ' + ctx.capacity_percent + '%）· 光圈已走 '
    + ctx.ring_percent + '%'
    + '。满圈 = 30 万风险标尺，三段逐段填充：绿段 0–5 万、黄段 5–15 万、红段 15–30 万，走到哪段显哪段颜色；'
    + '含系统/工具/记忆固定开销约 ' + fmtWan(ctx.fixed_tokens)
    + '，本窗口对话约 ' + fmtWan(ctx.conversation_tokens) + '（估算值）'
    + (ctx.compress_available
       ? '。已进黄档起：窗口列表里本窗口的「压缩上下文」按钮已激活，可手动压缩。'
       : '。绿档时窗口列表里的「压缩上下文」按钮禁用，黄档起激活。'),
    ctx.tier === 'red'));
}}
function renderQuickPanel() {{
  const body = $('panelBody'); body.textContent = '';
  $('panelHeadline').textContent = '快捷栏 · ' + ASSISTANT_NAME;
  if (lastContext) {{
    appendContextRow(body, null);
  }} else {{
    body.appendChild(panelRow('上下文', '暂无数据，发一条消息后这里会显示本窗口的上下文光圈'));
  }}
  const foot = document.createElement('div'); foot.id = 'panelFoot';
  foot.textContent = '上下文光圈随消息自动更新；窗口列表里可对黄档窗口手动压缩上下文（原始消息不删）。';
  body.appendChild(foot);
}}
function setPanelOpen(open) {{
  if (open && $('chat').classList.contains('hidden')) return;
  $('panel').classList.toggle('hidden', !open);
  $('avatarBtn').setAttribute('aria-expanded', open ? 'true' : 'false');
  if (open) renderQuickPanel();
}}
function togglePanel() {{
  setPanelOpen($('panel').classList.contains('hidden'));
}}
async function showChat() {{
  $('login').classList.add('hidden'); $('chat').classList.remove('hidden');
  $('convBtn').classList.remove('hidden');
  $('newConvBtn').classList.remove('hidden');
  autoGrow();
  // 先定当前窗口:上次停留的窗口优先,否则最近活跃的窗口
  if (!convList.length) await fetchConversations();
  if (!currentConv || !convList.some(c => c.id === currentConv)) {{
    let saved = null;
    try {{ saved = Number(localStorage.getItem('muse-chat-conv')) || null; }}
    catch (_) {{}}
    currentConv = (saved && convList.some(c => c.id === saved))
      ? saved : (convList.length ? convList[0].id : null);
    loadDraft();
    renderConvList();
  }}
  updateEmptyState();
  // 打开/登录后定位到最后一条：须在聊天区显示后滚动（隐藏时滚无效），
  // poll 拉回新消息后再滚一次兜底
  scrollToBottom();
  poll().then(scrollToBottom);
  startEvents();
  $('avatarDot').className = 'ok';
  if (!convTimer) convTimer = setInterval(fetchConversations, 20000);
}}
function showLogin() {{
  $('panel').classList.add('hidden');
  setConvPanelOpen(false);
  $('avatarBtn').setAttribute('aria-expanded', 'false');
  $('chat').classList.add('hidden'); $('login').classList.remove('hidden');
  $('convBtn').classList.add('hidden');
  $('newConvBtn').classList.add('hidden');
  if (timer) {{ clearInterval(timer); timer = null; }}
  if (convTimer) {{ clearInterval(convTimer); convTimer = null; }}
  if (events) {{ events.close(); events = null; }}
  clearTimeout(retryTimer);
}}
document.addEventListener('visibilitychange', () => {{
  if (!document.hidden && !$('chat').classList.contains('hidden')) {{
    poll(); startEvents();
  }}
}});
async function login() {{
  const {{status, data}} = await api('/api/login', {{
    method:'POST', body: JSON.stringify({{password: $('pw').value}})}});
  if (status === 200) {{ $('pw').value=''; $('err').textContent=''; showChat(); }}
  else $('err').textContent = data.error || '登录失败';
}}
async function sendText(text, quiet) {{
  const {{status, data}} = await api('/api/messages', {{
    method:'POST', body: JSON.stringify({{text, conv_id: currentConv}})}});
  if (status === 200) {{
    showTyping('{name}正在思考'); poll(); fetchConversations(); return true;
  }}
  if (!quiet) alert(data.error || '发送失败');
  return false;
}}
let selectedFile = null;
function setSelectedFile(file) {{
  if (file && file.size > 20 * 1024 * 1024) {{
    alert('文件超过 20 MB，发不了');
    return;
  }}
  selectedFile = file || null;
  if (selectedFile) {{
    $('fileChipName').textContent =
      '📎 ' + selectedFile.name + '（' + fmtSize(selectedFile.size) + '）';
    $('fileChip').classList.remove('hidden');
    $('text').placeholder = '给这个文件加一句说明（可不填）…';
  }} else {{
    $('fileChip').classList.add('hidden');
    $('fileInput').value = '';
    $('text').placeholder = '给{name}发消息…';
  }}
  updateScrollBtn();
}}
async function sendFile(file, caption) {{
  $('send').disabled = true;
  $('send').textContent = '上传中…';
  try {{
    const r = await fetch('/api/upload?'
      + (currentConv ? 'conv=' + currentConv + '&' : '')
      + 'filename=' +
      encodeURIComponent(file.name) + '&caption=' +
      encodeURIComponent(caption), {{
      method: 'POST',
      headers: {{'X-Chat-Client': '1',
                 'Content-Type': file.type || 'application/octet-stream'}},
      body: file
    }});
    const data = await r.json().catch(() => ({{}}));
    if (r.status === 200) {{
      showTyping('{name}正在思考');
      poll();
      return true;
    }}
    alert(data.error || '上传失败');
    return false;
  }} catch (_) {{
    alert('上传失败，网络好像断了');
    return false;
  }} finally {{
    $('send').disabled = false;
    $('send').textContent = '发送';
  }}
}}
async function send() {{
  const text = $('text').value.trim();
  if (selectedFile) {{
    if (await sendFile(selectedFile, text)) {{
      setSelectedFile(null);
      $('text').value = '';
      clearDraft();
    }}
    return;
  }}
  if (!text) return;
  if (await sendText(text)) {{ $('text').value=''; clearDraft(); }}
}}
$('attachBtn').onclick = () => $('fileInput').click();
$('fileInput').addEventListener('change', e => {{
  if (e.target.files[0]) setSelectedFile(e.target.files[0]);
}});
$('fileChipRemove').onclick = () => setSelectedFile(null);
document.addEventListener('paste', e => {{
  const f = e.clipboardData && e.clipboardData.files[0];
  if (f && !$('chat').classList.contains('hidden')) {{
    e.preventDefault();
    setSelectedFile(f);
  }}
}});
document.addEventListener('dragover', e => e.preventDefault());
document.addEventListener('drop', e => {{
  e.preventDefault();
  const f = e.dataTransfer && e.dataTransfer.files[0];
  if (f && !$('chat').classList.contains('hidden')) setSelectedFile(f);
}});
$('loginBtn').onclick = login;
$('panelRefresh').addEventListener('click', () => renderQuickPanel());
$('avatarBtn').addEventListener('click', togglePanel);
$('panelClose').addEventListener('click', () => setPanelOpen(false));
$('msgs').addEventListener('click', e => {{
  if (e.target.closest('.row.assistant .avatar')) togglePanel();
}});
document.addEventListener('click', e => {{
  if ($('panel').classList.contains('hidden')) return;
  if (e.target.closest('#panel, #avatarBtn, .row.assistant .avatar')) return;
  setPanelOpen(false);
}});
document.addEventListener('keydown', e => {{
  if (e.key === 'Escape') {{ setPanelOpen(false); setConvPanelOpen(false); }}
}});
$('pw').addEventListener('keydown', e => {{ if (e.key === 'Enter') login(); }});
$('send').onclick = send;
$('text').addEventListener('keydown', e => {{
  if (e.key === 'Enter' && !e.shiftKey) {{ e.preventDefault(); send(); }}
}});
$('out').onclick = async () => {{
  await api('/api/logout', {{method:'POST', body:'{{}}'}}); location.reload();
}};
$('chg').onclick = async () => {{
  const cur = prompt('当前密码'); if (cur === null) return;
  const next = prompt('新密码（至少 10 个字符）'); if (next === null) return;
  const {{status, data}} = await api('/api/change-password', {{
    method:'POST', body: JSON.stringify({{current: cur, next}})}});
  alert(status === 200 ? '密码已修改，请重新登录' : (data.error || '修改失败'));
  if (status === 200) location.reload();
}};
$('stopBtn').onclick = async () => {{
  stopClicked = true;
  $('stopBtn').disabled = true;
  $('stopBtn').textContent = '已请求停止';
  showTyping('已请求停止，等{name}确认');
  await api('/api/stop', {{method:'POST',
    body: JSON.stringify({{conv_id: currentConv}})}});
}};
// 输入草稿自动保存:每个窗口一份,刷新/误关页面不丢字,发送成功后清除
function draftKey() {{ return 'muse-chat-draft-' + (currentConv || 'none'); }}
function saveDraft() {{
  try {{ localStorage.setItem(draftKey(), $('text').value); }} catch (_) {{}}
}}
function loadDraft() {{
  let draft = '';
  try {{
    draft = localStorage.getItem(draftKey()) || '';
  }} catch (_) {{}}
  $('text').value = draft;
  autoGrow();
}}
$('text').addEventListener('input', () => {{
  autoGrow();
  saveDraft();
}});
function clearDraft() {{
  try {{ localStorage.removeItem(draftKey()); }} catch (_) {{}}
  autoGrow();
}}
$('convBtn').addEventListener('click', () =>
  setConvPanelOpen($('convPanel').classList.contains('hidden')));
$('convClose').addEventListener('click', () => setConvPanelOpen(false));
$('newConvBtn').addEventListener('click', newConv);
$('newConvBtn2').addEventListener('click', newConv);
document.addEventListener('click', e => {{
  if ($('convPanel').classList.contains('hidden')) return;
  if (e.target.closest('#convPanel, #convBtn, #newConvBtn')) return;
  setConvPanelOpen(false);
}});
api('/api/conversations').then(({{status, data}}) => {{
  if (status === 200) {{
    convList = data.conversations || [];
    applyAgentStatus(data.agent_status);
    showChat();
  }}
}});
{VOICE_JS}
</script>
</body>
</html>"""


# ---------------------------------------------------------------- HTTP
class Handler(BaseHTTPRequestHandler):
    server_version = "ChatService/0.1"
    sys_version = ""

    # 日志只记方法/路径/状态，绝不记请求体、密码、token
    def log_message(self, fmt, *args):
        sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

    def _headers(self, nonce=None):
        csp = ("default-src 'self'; "
               + (f"script-src 'nonce-{nonce}'; " if nonce else "script-src 'none'; ")
               + "style-src 'unsafe-inline'; img-src 'self' data:; "
                 "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; "
                 "form-action 'self'")
        self.send_header("Content-Security-Policy", csp)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Cache-Control", "no-store")

    def _json(self, code, obj, extra_headers=None):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self._headers()
        for k, v in (extra_headers or []):
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > MAX_BODY:
            return None
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None

    def _session_token(self):
        for part in (self.headers.get("Cookie") or "").split(";"):
            part = part.strip()
            if part.startswith("session="):
                return part[len("session="):]
        return None

    def _authed(self) -> bool:
        return session_valid(self._session_token())

    def _csrf_ok(self) -> bool:
        # 自定义头校验：跨站表单无法设置该头；配合 SameSite=Strict cookie
        return self.headers.get("X-Chat-Client") == "1"

    # -- GET
    def do_GET(self):
        parsed = urlparse(self.path)
        if parsed.path == "/healthz":
            # ok 字段保持不变（看门狗只判状态码 200）；version 供升级校验
            return self._json(200, {"ok": True, "version": VERSION},
                              [("X-Chat-Version", VERSION)])
        if parsed.path == "/avatar.webp":
            # 可选助手头像（公开自画像，非敏感文件）；文件缺失返回 404，页面显示名字首字
            fpath = BASE / "avatar.webp"
            if not fpath.is_file():
                return self._json(404, {"error": "不存在"})
            body = fpath.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", "image/webp")
            self.send_header("Content-Length", str(len(body)))
            self._headers()
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/":
            nonce = secrets.token_urlsafe(16)
            body = page_html(nonce).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self._headers(nonce)
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/api/messages":
            if not self._authed():
                return self._json(401, {"error": "未登录"})
            qs = parse_qs(parsed.query)
            try:
                after = int(qs.get("after", ["0"])[0])
                upd = int(qs.get("upd", ["0"])[0])
                conv = int(qs.get("conv", ["0"])[0]) or None
            except ValueError:
                after = upd = 0
                conv = None
            return self._json(200, {
                "messages": list_messages(after, updated_after=upd,
                                          conv_id=conv),
                "agent_status": agent_status(),
                "context": context_status(conv)})
        if parsed.path == "/api/conversations":
            if not self._authed():
                return self._json(401, {"error": "未登录"})
            return self._json(200, {
                "conversations": list_conversations(),
                "agent_status": agent_status()})
        if parsed.path.startswith("/api/media/"):
            if not self._authed():
                return self._json(401, {"error": "未登录"})
            name = parsed.path[len("/api/media/"):]
            if not re.fullmatch(r"[A-Za-z0-9._-]+", name) or ".." in name:
                return self._json(404, {"error": "不存在"})
            ext = Path(name).suffix.lower()
            mime = FILE_TYPES.get(ext)
            fpath = MEDIA_DIR / name
            if not mime or not fpath.is_file():
                return self._json(404, {"error": "不存在"})
            original = name
            conn = db()
            try:
                row = conn.execute(
                    "SELECT original_name FROM messages WHERE media_name=?",
                    (name,)).fetchone()
                if row and row[0]:
                    original = row[0]
            finally:
                conn.close()
            from urllib.parse import quote
            disp = "inline" if ext in IMAGE_TYPES or ext == ".pdf" else "attachment"
            body = fpath.read_bytes()
            self.send_response(200)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(body)))
            self.send_header(
                "Content-Disposition",
                f"{disp}; filename=\"{name}\"; "
                f"filename*=UTF-8''{quote(original)}")
            self._headers()
            self.end_headers()
            self.wfile.write(body)
            return
        if parsed.path == "/api/events":
            if not self._authed():
                return self._json(401, {"error": "未登录"})
            qs = parse_qs(parsed.query)
            try:
                after = int(qs.get("after", ["0"])[0])
                upd = int(qs.get("upd", ["0"])[0])
                conv = int(qs.get("conv", ["0"])[0]) or None
            except ValueError:
                after = upd = 0
                conv = None
            last_event = self.headers.get("Last-Event-ID")
            if last_event and last_event.isdigit():
                after = max(after, int(last_event))
            return self._events(after, upd, conv)
        return self._json(404, {"error": "不存在"})

    def _events(self, after: int, upd: int = 0, conv=None):
        # SSE 长连接：新消息一入库就推给页面，省掉前端 3 秒轮询等待。
        # 回复由独立 CLI 进程写入，故这里短间隔查库（本地 sqlite，很轻）。
        # 除新消息外还推流式追加的原地更新与工作状态变化。
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream; charset=utf-8")
        self.send_header("X-Accel-Buffering", "no")
        self.send_header("Connection", "keep-alive")
        self._headers()
        self.end_headers()
        deadline = time.time() + SSE_MAX_SECS
        last_beat = 0.0
        status_seen = -1
        ctx_seen = None
        try:
            self.wfile.write(b"retry: 2000\n\n")
            self.wfile.flush()
            while time.time() < deadline:
                msgs = list_messages(after, updated_after=upd, conv_id=conv)
                for m in msgs:
                    after = max(after, m["id"])
                    upd = max(upd, m.get("updated_at") or 0)
                    payload = json.dumps(m, ensure_ascii=False)
                    self.wfile.write(
                        f"id: {m['id']}\ndata: {payload}\n\n".encode("utf-8"))
                if msgs or ctx_seen is None:
                    ctx = context_status(conv)
                    if ctx["tokens"] != ctx_seen:
                        ctx_seen = ctx["tokens"]
                        payload = json.dumps(ctx, ensure_ascii=False)
                        self.wfile.write(
                            f"event: context\ndata: {payload}\n\n".encode("utf-8"))
                st = agent_status()
                if st["updated_at"] != status_seen:
                    status_seen = st["updated_at"]
                    payload = json.dumps(st, ensure_ascii=False)
                    self.wfile.write(
                        f"event: status\ndata: {payload}\n\n".encode("utf-8"))
                    msgs = msgs or [st]  # 触发 flush
                if msgs:
                    self.wfile.flush()
                    last_beat = time.time()
                elif time.time() - last_beat >= 15:
                    self.wfile.write(b": heartbeat\n\n")
                    self.wfile.flush()
                    last_beat = time.time()
                time.sleep(SSE_POLL_SECS)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    # -- POST
    def do_POST(self):
        path = urlparse(self.path).path
        if not self._csrf_ok():
            return self._json(403, {"error": "请求被拒绝"})
        if path == "/api/login":
            return self._login()
        if path == "/api/logout":
            drop_session(self._session_token())
            return self._json(200, {"ok": True}, [(
                "Set-Cookie",
                "session=; Path=/; HttpOnly; SameSite=Strict; Max-Age=0")])
        if not self._authed():
            return self._json(401, {"error": "未登录"})
        if path == "/api/messages":
            data = self._read_json()
            text = (data or {}).get("text", "")
            if not isinstance(text, str) or not text.strip():
                return self._json(400, {"error": "消息不能为空"})
            if len(text) > MAX_TEXT:
                return self._json(400, {"error": f"消息超过 {MAX_TEXT} 字符"})
            conv = (data or {}).get("conv_id")
            try:
                conv = int(conv) if conv else None
            except (TypeError, ValueError):
                conv = None
            return self._json(200, add_message("user", text.strip(),
                                               conv_id=conv))
        if path == "/api/conversations":
            data = self._read_json() or {}
            title = data.get("title", "")
            if not isinstance(title, str):
                title = ""
            return self._json(200, {"conversation":
                                    create_conversation(title)})
        if path == "/api/conversations/delete":
            data = self._read_json() or {}
            result = delete_conversation(data.get("conv_id"))
            return self._json(200 if result.get("ok") else 400, result)
        if path == "/api/conversations/compress":
            data = self._read_json() or {}
            result = request_context_compression(data.get("conv_id"))
            return self._json(200 if result.get("ok") else 400, result)
        if path == "/api/stop":
            data = self._read_json() or {}
            conv = data.get("conv_id")
            try:
                conv = int(conv) if conv else None
            except (TypeError, ValueError):
                conv = None
            return self._json(200, {"ok": True,
                                    "agent_status": request_stop(conv)})
        if path == "/api/upload":
            qs = parse_qs(urlparse(self.path).query)
            filename = qs.get("filename", [""])[0]
            caption = qs.get("caption", [""])[0]
            try:
                up_conv = int(qs.get("conv", ["0"])[0]) or None
            except ValueError:
                up_conv = None
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            if length <= 0 or length > MAX_FILE_BYTES:
                return self._json(400, {
                    "error": f"文件大小须在 1 字节到 {MAX_FILE_BYTES // 1024 // 1024} MB 之间"})
            data = self.rfile.read(length)
            if len(data) != length:
                return self._json(400, {"error": "上传不完整，请重试"})
            try:
                return self._json(200, add_upload_message(
                    data, filename, caption, conv_id=up_conv))
            except ValueError as e:
                return self._json(400, {"error": str(e)})
        if path == "/api/change-password":
            data = self._read_json() or {}
            cfg = load_or_init_config()
            if not verify_password(cfg, str(data.get("current", ""))):
                return self._json(403, {"error": "当前密码不对"})
            new = str(data.get("next", ""))
            if len(new) < 10:
                return self._json(400, {"error": "新密码至少 10 个字符"})
            set_password(new)
            drop_all_sessions()
            return self._json(200, {"ok": True})
        return self._json(404, {"error": "不存在"})

    def _login(self):
        ip = self.client_address[0]
        now = time.time()
        with _lock:
            rec = _login_fails.get(ip, {"count": 0, "locked_until": 0})
            if rec["locked_until"] > now:
                wait = int(rec["locked_until"] - now) + 1
                return self._json(429, {
                    "error": f"失败次数过多，请 {wait} 秒后再试"})
        data = self._read_json() or {}
        cfg = load_or_init_config()
        if verify_password(cfg, str(data.get("password", ""))):
            with _lock:
                _login_fails.pop(ip, None)
            token = secrets.token_urlsafe(32)
            create_session(token)
            # Secure 属性：经 CF 隧道是 HTTPS；本地 http 自测时浏览器在
            # localhost 上也接受 Secure cookie。若本地非 localhost 调试
            # 登录不上，见 README。
            cookie = (f"session={token}; Path=/; HttpOnly; SameSite=Strict; "
                      f"Secure; Max-Age={SESSION_TTL}")
            return self._json(200, {"ok": True}, [("Set-Cookie", cookie)])
        with _lock:
            rec = _login_fails.get(ip, {"count": 0, "locked_until": 0})
            rec["count"] += 1
            if rec["count"] >= LOGIN_MAX_FAILS:
                over = rec["count"] - LOGIN_MAX_FAILS
                rec["locked_until"] = now + min(
                    LOGIN_LOCK_BASE * (2 ** over), 3600)
            _login_fails[ip] = rec
        time.sleep(0.5)  # 失败延迟，拖慢爆破
        return self._json(401, {"error": "密码不对"})


def serve(port: int):
    load_or_init_config()
    db().close()
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"chat-service listening on http://127.0.0.1:{port}", file=sys.stderr)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


def main():
    ap = argparse.ArgumentParser(description="轻量 1对1 网页通讯服务")
    sub = ap.add_subparsers(dest="cmd")
    p_serve = sub.add_parser("serve")
    p_serve.add_argument("--port", type=int, default=DEFAULT_PORT)
    p_reply = sub.add_parser("reply")
    p_reply.add_argument("text", nargs="?")
    p_reply.add_argument("--file")
    p_reply.add_argument("--image", metavar="PATH",
                         help="发送图片，位置参数 text 作为图片说明")
    p_reply.add_argument("--attachment", metavar="PATH",
                         help="发送图片或文件，位置参数 text 作为说明")
    p_reply.add_argument("--stream-start", action="store_true",
                         help="开始流式回复，位置参数/--file 为首段")
    p_reply.add_argument("--append", type=int, metavar="ID",
                         help="向流式回复 ID 追加一段")
    p_reply.add_argument("--finish", type=int, metavar="ID",
                         help="向流式回复 ID 追加末段并结束")
    p_reply.add_argument("--conv", type=int, metavar="ID",
                         help="回复到指定窗口(默认:待处理消息所在窗口)")
    p_reply.add_argument("--to", type=int, metavar="MSG_ID",
                         help="回复某条用户消息(按其所在窗口路由)")
    p_status = sub.add_parser("set-status")
    p_status.add_argument("text", nargs="*", help="工作状态，留空清除")
    p_status.add_argument("--conv", type=int, metavar="ID",
                          help="状态属于哪个窗口(默认自动推断)")
    sub.add_parser("conversations")
    p_title = sub.add_parser("set-title")
    p_title.add_argument("--conv", type=int, required=True)
    p_title.add_argument("title", nargs="+",
                         help="窗口名:按首个话题总结,最多7字,超出截断")
    p_delconv = sub.add_parser("delete-conversation")
    p_delconv.add_argument("--conv", type=int, required=True)
    p_hist = sub.add_parser("history")
    p_hist.add_argument("--conv", type=int, required=True)
    p_hist.add_argument("--limit", type=int, default=200)
    p_ctx = sub.add_parser("context")
    p_ctx.add_argument("--conv", type=int, required=True)
    p_ctx.add_argument("--limit", type=int, default=500)
    p_sum = sub.add_parser("set-context-summary")
    p_sum.add_argument("--conv", type=int, required=True)
    p_sum.add_argument("--file", required=True)
    p_sum.add_argument("--checkpoint", type=int, required=True)
    p_comp = sub.add_parser("compress-context")
    p_comp.add_argument("--conv", type=int, required=True)
    p_stop = sub.add_parser("stop-requested")
    p_stop.add_argument("--for", dest="for_id", type=int)
    p_pending = sub.add_parser("pending")
    p_pending.add_argument("--peek", action="store_true",
                           help="只看不领取（默认领取，防重复处理）")
    sub.add_parser("count-pending")
    p_mark = sub.add_parser("mark-processed")
    p_mark.add_argument("ids", nargs="+")
    sub.add_parser("set-password")
    args = ap.parse_args()

    if args.cmd == "set-status":
        print(json.dumps(set_agent_status(" ".join(args.text),
                                          conv_id=args.conv),
                         ensure_ascii=False))
    elif args.cmd == "conversations":
        print(json.dumps(list_conversations(), ensure_ascii=False))
    elif args.cmd == "set-title":
        print(json.dumps(set_conversation_title(
            args.conv, " ".join(args.title)), ensure_ascii=False))
    elif args.cmd == "delete-conversation":
        print(json.dumps(delete_conversation(args.conv),
                         ensure_ascii=False))
    elif args.cmd == "history":
        print(json.dumps(conv_history(args.conv, args.limit),
                         ensure_ascii=False))
    elif args.cmd == "context":
        print(json.dumps(conv_context(args.conv, args.limit),
                         ensure_ascii=False))
    elif args.cmd == "set-context-summary":
        print(json.dumps(set_context_summary(
            args.conv,
            Path(args.file).read_text(encoding="utf-8"),
            args.checkpoint), ensure_ascii=False))
    elif args.cmd == "compress-context":
        print(json.dumps(request_context_compression(args.conv),
                         ensure_ascii=False))
    elif args.cmd == "stop-requested":
        print(json.dumps(stop_requested(args.for_id), ensure_ascii=False))
    elif args.cmd == "reply":
        if args.stream_start or args.append or args.finish:
            text = (Path(args.file).read_text(encoding="utf-8")
                    if args.file else (args.text or ""))
            if args.stream_start:
                if not text.strip():
                    raise SystemExit("流式回复首段不能为空")
                print(json.dumps(stream_start(text, conv_id=args.conv,
                                              to_msg_id=args.to),
                                 ensure_ascii=False))
            elif args.append:
                print(json.dumps(stream_append(args.append, text),
                                 ensure_ascii=False))
            else:
                print(json.dumps(
                    stream_append(args.finish, text, finish=True),
                    ensure_ascii=False))
        elif args.image or args.attachment:
            print(json.dumps(add_media_message(
                "assistant", args.image or args.attachment, args.text or "",
                conv_id=args.conv, to_msg_id=args.to),
                ensure_ascii=False))
        else:
            text = (Path(args.file).read_text(encoding="utf-8")
                    if args.file else (args.text or ""))
            if not text.strip():
                raise SystemExit("回复文本不能为空")
            print(json.dumps(add_message("assistant", text.strip(),
                                         conv_id=args.conv,
                                         to_msg_id=args.to),
                             ensure_ascii=False))
    elif args.cmd == "pending":
        print(json.dumps(pending_messages(claim=not args.peek),
                         ensure_ascii=False))
    elif args.cmd == "count-pending":
        print(pending_count())
    elif args.cmd == "mark-processed":
        print(json.dumps({"updated": mark_processed(args.ids)}))
    elif args.cmd == "set-password":
        load_or_init_config()
        pw1 = getpass.getpass("新密码（至少 10 个字符）: ")
        pw2 = getpass.getpass("再输一次: ")
        if pw1 != pw2:
            raise SystemExit("两次输入不一致")
        set_password(pw1)
        drop_all_sessions()
        print("密码已更新，全部已登录会话已失效。")
    else:
        serve(getattr(args, "port", DEFAULT_PORT) or DEFAULT_PORT)


if __name__ == "__main__":
    main()
