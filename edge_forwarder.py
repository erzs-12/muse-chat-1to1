#!/usr/bin/env python3
"""可选的 cloudflared 边缘转发 workaround（默认不需要，先直连测试）。

用途：某些 Muse VM 的出口代理会拦截直连 Cloudflare 边缘的 TCP/TLS
（cloudflared 直连 region*.v2.argotunnel.com:7844 握手失败、DNS 也不
回答 SRV 查询）。这种环境下，让 cloudflared 改连本机转发端口
（--edge 127.0.0.1:17844），由本脚本经出口 HTTP 代理 CONNECT 到
CF 边缘 7844，隧道即可注册。

启用条件（接收方 Muse 先直连测试）：cloudflared 直连日志出现 TLS
握手失败 / SRV 解析失败、隧道长时间注册不上时，再在 chat.env 里设
USE_EDGE_FORWARDER=1 启用本脚本。直连正常就不要启用。

环境：需要 https_proxy 环境变量（Muse VM 一般由
/etc/profile.d/hatch-egress.sh 注入，start_all.sh 会 source 它）。
监听端口可用 EDGE_FORWARD_PORT 覆盖（默认 17844）。
"""
import base64
import os
import socket
import threading
import urllib.parse

proxy = urllib.parse.urlparse(os.environ["https_proxy"])
TARGETS = [("region1.v2.argotunnel.com", 7844),
           ("region2.v2.argotunnel.com", 7844)]
LISTEN_PORT = int(os.environ.get("EDGE_FORWARD_PORT", "17844"))
counter = [0]
lock = threading.Lock()


def splice(a, b):
    try:
        while True:
            data = a.recv(65536)
            if not data:
                break
            b.sendall(data)
    except OSError:
        pass
    finally:
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def handle(client):
    with lock:
        host, port = TARGETS[counter[0] % len(TARGETS)]
        counter[0] += 1
    try:
        infos = socket.getaddrinfo(proxy.hostname, proxy.port, 0,
                                   socket.SOCK_STREAM)
        # 某些出口代理 IPv4 地址 CONNECT 不通、IPv6 可通，优先 IPv6
        infos.sort(key=lambda i: 0 if i[0] == socket.AF_INET6 else 1)
        up = socket.socket(infos[0][0], socket.SOCK_STREAM)
        up.settimeout(15)
        up.connect(infos[0][4])
        auth = ""
        if proxy.username:
            cred = base64.b64encode(
                f"{urllib.parse.unquote(proxy.username)}:"
                f"{urllib.parse.unquote(proxy.password or '')}".encode()
            ).decode()
            auth = f"Proxy-Authorization: Basic {cred}\r\n"
        up.sendall(f"CONNECT {host}:{port} HTTP/1.1\r\n"
                   f"Host: {host}:{port}\r\n{auth}\r\n".encode())
        resp = b""
        while b"\r\n\r\n" not in resp:
            chunk = up.recv(4096)
            if not chunk:
                raise OSError("proxy closed")
            resp += chunk
        if b" 200 " not in resp.split(b"\r\n")[0]:
            raise OSError(f"CONNECT refused: {resp[:80]!r}")
        rest = resp.split(b"\r\n\r\n", 1)[1]
        if rest:
            client.sendall(rest)
        t = threading.Thread(target=splice, args=(client, up), daemon=True)
        t.start()
        splice(up, client)
    except OSError as e:
        print("forward err:", e, flush=True)
        client.close()


srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", LISTEN_PORT))
srv.listen(64)
print(f"edge forwarder on 127.0.0.1:{LISTEN_PORT}", flush=True)
while True:
    c, _ = srv.accept()
    threading.Thread(target=handle, args=(c,), daemon=True).start()
