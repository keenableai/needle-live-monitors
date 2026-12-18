"""The delivery clock: a webhook receiver on a public URL.

Every monitor pushes to <public URL>/hook/<service>/<query_id>/<secret>. Each POST is written to <run>/webhooks.jsonl
with our receipt time before we answer. The public URL is a Cloudflare Quick Tunnel (no account), or your own URL in
NEEDLE_WEBHOOK_BASE forwarding to the local port NEEDLE_WEBHOOK_PORT.

A heartbeat posts to our own public URL every BEAT_S seconds. When a beat does not come back, the tunnel process exits
or the machine sleeps, on_gap(reason) is called once: the run stops, because arrivals in a gap would be late poll times."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import datetime as dt
import json
import os
import platform
import re
import secrets
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request

from .vendors import SERVICES, canon

FILE = "webhooks.jsonl"
CACHE = os.path.expanduser("~/.cache/needle-live-monitors")
BEAT_S = 20         # heartbeat period
BEAT_WAIT_S = 15    # a beat not received within this is lost
READY_S = 300       # a new Quick Tunnel address takes 1-2 minutes to answer
LOST_BEATS = 5      # beats in a row that may not come back before the run stops
LOCK = threading.Lock()


def now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def cloudflared():
    """The cloudflared binary: from the PATH, else Cloudflare's latest release, downloaded once into CACHE."""
    found = shutil.which("cloudflared") or os.path.join(CACHE, "cloudflared")
    if os.path.exists(found):
        return found
    import tarfile
    arch = {"x86_64": "amd64", "amd64": "amd64", "arm64": "arm64", "aarch64": "arm64"}.get(platform.machine().lower())
    system = platform.system().lower()
    if system not in ("darwin", "linux") or not arch:
        raise SystemExit(f"no cloudflared build for {system}/{platform.machine()}; install it or set NEEDLE_WEBHOOK_BASE")
    asset = f"cloudflared-{system}-{arch}" + (".tgz" if system == "darwin" else "")
    os.makedirs(CACHE, exist_ok=True)
    tmp = os.path.join(CACHE, asset)
    print(f"    downloading {asset} from github.com/cloudflare/cloudflared", flush=True)
    urllib.request.urlretrieve(f"https://github.com/cloudflare/cloudflared/releases/latest/download/{asset}", tmp)
    if asset.endswith(".tgz"):
        with tarfile.open(tmp) as t:
            member = next(m for m in t.getmembers() if os.path.basename(m.name) == "cloudflared" and m.isfile())
            with t.extractfile(member) as src, open(found, "wb") as dst:
                shutil.copyfileobj(src, dst)
        os.remove(tmp)
    else:
        os.replace(tmp, found)
    os.chmod(found, 0o755)
    return found


def read_body(handler):
    """The request body, with or without Content-Length (chunked)."""
    if handler.headers.get("Content-Length"):
        return handler.rfile.read(int(handler.headers["Content-Length"]))
    if "chunked" not in (handler.headers.get("Transfer-Encoding") or "").lower():
        return b""
    out = b""
    while True:
        size = int(handler.rfile.readline().split(b";")[0].strip() or b"0", 16)
        if not size:
            handler.rfile.readline()
            return out
        out += handler.rfile.read(size)
        handler.rfile.readline()


class Receiver:
    """The local server, its public URL and the heartbeat. stop() ends all three."""

    def __init__(self, path, on_gap, on_ping=None):
        self.path, self.on_gap, self.on_ping = path, on_gap, on_ping
        self.secret = secrets.token_urlsafe(16)
        self.beats, self.stopped, self.tunnel = set(), threading.Event(), None
        base = os.environ.get("NEEDLE_WEBHOOK_BASE", "").rstrip("/")
        port = os.environ.get("NEEDLE_WEBHOOK_PORT")
        if base and not port:
            raise SystemExit("NEEDLE_WEBHOOK_BASE needs NEEDLE_WEBHOOK_PORT, the local port it forwards to")
        self.server = ThreadingHTTPServer(("127.0.0.1", int(port) if base else 0), self.handler())
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.port = self.server.server_address[1]
        self.base = base or self.open_tunnel()
        deadline = time.time() + READY_S
        while not self.check():
            if time.time() > deadline:
                self.stop()
                raise SystemExit(f"{self.base} did not answer in {READY_S} s; retry, or check NEEDLE_WEBHOOK_BASE")
            time.sleep(3)
        threading.Thread(target=self.heartbeat, daemon=True).start()

    def handler(self):
        rec = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                at = now()   # our clock, before reading the body
                body = read_body(self)
                parts = self.path.strip("/").split("/")
                ok = len(parts) == 4 and parts[0] in ("hook", "beat") and secrets.compare_digest(parts[3], rec.secret)
                if ok and parts[0] == "beat":
                    rec.beats.add(parts[2])
                elif ok:
                    try:
                        payload = json.loads(body or b"null")
                    except ValueError:
                        payload = body.decode(errors="replace")
                    with LOCK, open(os.path.join(rec.path, FILE), "a") as f:
                        f.write(json.dumps({"service": parts[1], "query_id": parts[2], "received_at": at,
                                            "body": payload}) + "\n")
                    if rec.on_ping and (not page_urls(parts[1], payload) or more_pages(parts[1], payload)):
                        rec.on_ping(parts[1], parts[2])   # an update without all its pages: read the monitor now
                self.send_response(200 if ok else 404)   # answered after the receipt is written
                self.end_headers()

            def log_message(self, *a):
                pass
        return Handler

    def open_tunnel(self):
        self.tunnel = subprocess.Popen([cloudflared(), "tunnel", "--no-autoupdate", "--url", f"http://127.0.0.1:{self.port}"],
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        found = []

        def watch():   # reads cloudflared's output to its end: the URL line, then everything else
            for line in self.tunnel.stderr:
                m = re.search(r"https://[a-z0-9-]+\.trycloudflare\.com", line)
                if m and not found:
                    found.append(m.group(0))
        threading.Thread(target=watch, daemon=True).start()
        deadline = time.time() + 60
        while not found and time.time() < deadline and self.tunnel.poll() is None:
            time.sleep(0.2)
        if found:
            return found[0]
        self.stop()
        raise SystemExit("cloudflared gave no public URL; retry, or set NEEDLE_WEBHOOK_BASE")

    def url(self, service, query_id):
        return f"{self.base}/hook/{service}/{query_id}/{self.secret}"

    def check(self):
        """One beat through the public URL: True when our receiver got it within BEAT_WAIT_S."""
        n = secrets.token_hex(4)
        post(f"{self.base}/beat/x/{n}/{self.secret}")
        deadline = time.time() + BEAT_WAIT_S
        while n not in self.beats and time.time() < deadline:
            time.sleep(0.2)
        if self.tunnel and self.tunnel.poll() is not None:
            return False
        return n in self.beats

    def heartbeat(self):
        last = time.time()
        while not self.stopped.wait(BEAT_S):
            if time.time() - last > BEAT_S * 3:   # the machine slept: webhooks were not received meanwhile
                return self.gap("the machine was asleep")
            if not any(self.check() for _ in range(LOST_BEATS)) and not self.stopped.is_set():
                return self.gap(f"{LOST_BEATS} heartbeats in a row did not come back through {self.base}")
            last = time.time()

    def gap(self, reason):
        if not self.stopped.is_set():
            self.on_gap(f"{now()}: {reason}")

    def stop(self):
        if self.stopped.is_set():
            return
        self.stopped.set()
        self.server.shutdown()
        if self.tunnel:
            self.tunnel.terminate()


def post(url):
    try:
        urllib.request.urlopen(urllib.request.Request(url, data=b"{}", method="POST"), timeout=10)
    except Exception:   # any failure is a lost beat; it must never kill the heartbeat
        pass


def page_urls(service, body):
    """The page URLs a webhook body carries, read as its vendor sends them; none for a mere notice."""
    data = body.get("data") if isinstance(body, dict) else None
    if not isinstance(data, (dict, list)) or service not in SERVICES:
        return []
    return SERVICES[service].pages(SERVICES[service].from_hook(data))


def more_pages(service, body):
    """The webhook's record says it has more pages than it carries."""
    data = body.get("data") if isinstance(body, dict) else None
    return isinstance(data, dict) and service in SERVICES and bool(SERVICES[service].from_hook(data).get("next_cursor"))


def receipts(path):
    """{(service, query_id, canonical URL): earliest receipt} for every page a webhook carried itself. A webhook that
    only says something is new gives no time: the read it triggers does."""
    out = {}
    p = os.path.join(path, FILE)
    for line in open(p) if os.path.exists(p) else []:
        try:
            h = json.loads(line)
        except json.JSONDecodeError:   # a last line cut by a crash
            continue
        for u in page_urls(h["service"], h["body"]):
            k = (h["service"], h["query_id"], canon(u))
            if k not in out or h["received_at"] < out[k]:
                out[k] = h["received_at"]
    return out
