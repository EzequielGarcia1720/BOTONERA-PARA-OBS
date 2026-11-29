#!/usr/bin/env python3
"""Servidor de la botonera. Uso:  python server.py [puerto]   (por defecto 8000)"""
import base64, hashlib, json, os, queue, re, socket, struct, sys, threading, uuid
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse
from urllib.request import Request, urlopen

BASE = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(BASE, "data.json")
INDEX_FILE = os.path.join(BASE, "index.html")
CONFIG_FILE = os.path.join(BASE, "config.json")
PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8000

clients = []
lock = threading.Lock()


def broadcast(event, payload):
    msg = "event: %s\ndata: %s\n\n" % (event, json.dumps(payload))
    with lock:
        for q in clients:
            q.put(msg)


def load_data():
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []


def save_data(data):
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=1)
    os.replace(tmp, DATA_FILE)


def pretty(slug):
    s = re.sub(r"\.mp3$", "", slug, flags=re.I)
    s = re.sub(r"-\d+$", "", s)
    s = re.sub(r"[-_]+", " ", s).strip()
    return (s[:1].upper() + s[1:]) if s else "Sonido"


def find_mp3(text):
    m = re.search(r"https?://[^\s\"'<>]+?\.mp3", text, re.I)
    if m:
        return m.group(0)
    m = re.search(r"/media/sounds/[^\s\"'<>]+?\.mp3", text, re.I)
    return "https://www.myinstants.com" + m.group(0) if m else None


def resolve(text):
    text = (text or "").strip()
    if not text:
        return {"error": "Pega un enlace o el código iframe."}
    m = re.search(r"src\s*=\s*[\"']([^\"']+)[\"']", text, re.I)
    page = m.group(1) if m else (text if re.match(r"https?://", text, re.I) else None)
    name = None
    if page:
        sm = re.search(r"/instant/([^/]+)", page)
        if sm:
            name = pretty(sm.group(1))
    mp3 = find_mp3(text)
    if not mp3 and page:
        try:
            u = urlparse(page)
            host = (u.hostname or "").lower()
            if u.scheme in ("http", "https") and (host == "myinstants.com" or host.endswith(".myinstants.com")):
                req = Request(page, headers={"User-Agent": "Mozilla/5.0"})
                html = urlopen(req, timeout=10).read().decode("utf-8", "ignore")
                mp3 = find_mp3(html)
        except Exception:
            pass
    if not mp3:
        return {"error": "No pude encontrar el .mp3. Pega el enlace directo del audio (termina en .mp3)."}
    if not name:
        name = pretty(mp3.split("/")[-1])
    return {"src": mp3, "name": name}


# ---------------------------------------------------------------- OBS (WebSocket v5)
class OBSError(Exception):
    pass


def load_config():
    cfg = {"obs": {"host": "localhost", "port": 4455, "password": ""}}
    try:
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            cfg["obs"].update(json.load(f).get("obs", {}))
    except Exception:
        pass
    return cfg


def save_config(cfg):
    with open(CONFIG_FILE, "w", encoding="utf-8") as f:
        json.dump(cfg, f, indent=1)


class OBSClient:
    """Cliente mínimo de WebSocket para OBS (sin librerías externas)."""

    def __init__(self, host, port, password, timeout=5):
        self.host, self.port, self.password, self.timeout = host, int(port), password or "", timeout
        self.sock = None
        self.buf = b""

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *a):
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise OBSError("OBS cerró la conexión.")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _send(self, opcode, payload):
        head = bytearray([0x80 | opcode])
        ln = len(payload)
        if ln < 126:
            head.append(0x80 | ln)
        elif ln < 65536:
            head.append(0x80 | 126)
            head += struct.pack(">H", ln)
        else:
            head.append(0x80 | 127)
            head += struct.pack(">Q", ln)
        mask = os.urandom(4)
        head += mask
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(bytes(head) + masked)

    def _send_json(self, obj):
        self._send(1, json.dumps(obj).encode("utf-8"))

    def _recv_json(self):
        msg = b""
        while True:
            h = self._read(2)
            fin, op, ln = h[0] & 0x80, h[0] & 0x0F, h[1] & 0x7F
            if ln == 126:
                ln = struct.unpack(">H", self._read(2))[0]
            elif ln == 127:
                ln = struct.unpack(">Q", self._read(8))[0]
            mask = self._read(4) if h[1] & 0x80 else None
            payload = self._read(ln)
            if mask:
                payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
            if op == 9:
                self._send(10, payload)
                continue
            if op == 8:
                raise OBSError("OBS cerró la conexión.")
            if op in (0, 1, 2):
                msg += payload
                if fin:
                    return json.loads(msg.decode("utf-8"))

    def connect(self):
        try:
            self.sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except OSError:
            raise OBSError("No pude conectar con OBS en %s:%s. ¿Está abierto y con el servidor WebSocket activado?" % (self.host, self.port))
        self.sock.settimeout(self.timeout)
        key = base64.b64encode(os.urandom(16)).decode()
        req = ("GET / HTTP/1.1\r\nHost: %s:%d\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
               "Sec-WebSocket-Key: %s\r\nSec-WebSocket-Version: 13\r\n"
               "Sec-WebSocket-Protocol: obswebsocket.json\r\n\r\n") % (self.host, self.port, key)
        try:
            self.sock.sendall(req.encode())
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = self.sock.recv(4096)
                if not chunk:
                    raise OBSError("OBS cerró la conexión.")
                buf += chunk
        except OSError:
            raise OBSError("No hubo respuesta de OBS.")
        head, _, rest = buf.partition(b"\r\n\r\n")
        if b" 101 " not in head.split(b"\r\n")[0]:
            raise OBSError("Ese puerto no responde como el WebSocket de OBS.")
        self.buf = rest
        try:
            hello = self._recv_json()
            ident = {"rpcVersion": 1, "eventSubscriptions": 0}
            auth = (hello.get("d") or {}).get("authentication")
            if auth:
                if not self.password:
                    raise OBSError("OBS pide contraseña. Ponla en ⚙ OBS.")
                secret = base64.b64encode(hashlib.sha256((self.password + auth["salt"]).encode()).digest()).decode()
                ident["authentication"] = base64.b64encode(hashlib.sha256((secret + auth["challenge"]).encode()).digest()).decode()
            self._send_json({"op": 1, "d": ident})
            resp = self._recv_json()
        except OBSError as e:
            if auth_failed_hint(str(e)):
                raise OBSError("OBS rechazó la conexión (¿contraseña incorrecta?).")
            raise
        except OSError:
            raise OBSError("Se agotó el tiempo esperando a OBS.")
        if resp.get("op") != 2:
            raise OBSError("OBS no aceptó la identificación.")

    def request(self, rtype, data=None):
        rid = uuid.uuid4().hex
        msg = {"op": 6, "d": {"requestType": rtype, "requestId": rid}}
        if data:
            msg["d"]["requestData"] = data
        try:
            self._send_json(msg)
            while True:
                r = self._recv_json()
                if r.get("op") == 7 and (r.get("d") or {}).get("requestId") == rid:
                    st = r["d"].get("requestStatus") or {}
                    if not st.get("result"):
                        raise OBSError("OBS: %s" % (st.get("comment") or st.get("code")))
                    return r["d"].get("responseData") or {}
        except OSError:
            raise OBSError("Se agotó el tiempo esperando a OBS.")


def auth_failed_hint(msg):
    return "cerró la conexión" in msg


def obs_client():
    c = load_config()["obs"]
    return OBSClient(c["host"], c["port"], c["password"])


def obs_scenes():
    with obs_client() as c:
        d = c.request("GetSceneList")
    names = [s.get("sceneName") for s in reversed(d.get("scenes", []))]
    return {"scenes": names, "current": d.get("currentProgramSceneName")}


obs_lock = threading.Lock()
obs_state = {"orig": None, "gen": 0}


def obs_temp_scene(scene, seconds):
    """Cambia a `scene` y, pasados `seconds`, vuelve a la escena original (0 = no volver)."""
    with obs_lock:
        with obs_client() as c:
            current = c.request("GetSceneList").get("currentProgramSceneName")
            orig = obs_state["orig"] or current
            c.request("SetCurrentProgramScene", {"sceneName": scene})
        obs_state["gen"] += 1
        if seconds <= 0:
            obs_state["orig"] = None
            return
        obs_state["orig"] = orig
        t = threading.Timer(seconds, obs_restore, args=(obs_state["gen"],))
        t.daemon = True
        t.start()


def obs_restore(gen):
    with obs_lock:
        if gen != obs_state["gen"]:
            return
        orig = obs_state["orig"]
        obs_state["orig"] = None
        if not orig:
            return
        try:
            with obs_client() as c:
                c.request("SetCurrentProgramScene", {"sceneName": orig})
        except OBSError as e:
            broadcast("obserror", {"message": str(e)})


def run_obs(scene, seconds):
    try:
        obs_temp_scene(scene, seconds)
    except OBSError as e:
        broadcast("obserror", {"message": str(e)})
    except Exception as e:
        broadcast("obserror", {"message": "Error con OBS: %s" % e})


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def send_json(self, obj, code=200):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path in ("/", "/index.html"):
            try:
                with open(INDEX_FILE, "rb") as f:
                    body = f.read()
            except Exception:
                self.send_json({"error": "Falta index.html junto a server.py"}, 500)
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        elif path == "/api/data":
            self.send_json(load_data())
        elif path == "/api/obs/scenes":
            try:
                self.send_json(obs_scenes())
            except OBSError as e:
                self.send_json({"error": str(e)})
        elif path == "/api/obs/config":
            c = load_config()["obs"]
            self.send_json({"host": c["host"], "port": c["port"], "hasPassword": bool(c["password"])})
        elif path == "/api/events":
            self.sse()
        else:
            self.send_json({"error": "No encontrado"}, 404)

    def sse(self):
        q = queue.Queue()
        with lock:
            clients.append(q)
        broadcast("clients", {"count": len(clients)})
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(b"retry: 2000\n\n")
            self.wfile.flush()
            while True:
                try:
                    msg = q.get(timeout=15)
                except queue.Empty:
                    msg = ": ping\n\n"
                self.wfile.write(msg.encode("utf-8"))
                self.wfile.flush()
        except Exception:
            pass
        finally:
            with lock:
                if q in clients:
                    clients.remove(q)
            broadcast("clients", {"count": len(clients)})

    def do_POST(self):
        try:
            self._post()
        except Exception as e:
            print("Error en POST:", repr(e))
            try:
                self.send_json({"error": "Error del servidor: %s" % e}, 500)
            except Exception:
                pass

    def _post(self):
        path = urlparse(self.path).path
        try:
            n = int(self.headers.get("Content-Length") or 0)
            if n > 1_000_000:
                self.send_json({"error": "Demasiado grande"}, 413)
                return
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            self.send_json({"error": "JSON inválido"}, 400)
            return

        if path == "/api/data":
            if not isinstance(body, list):
                self.send_json({"error": "Formato inválido"}, 400)
                return
            save_data(body)
            broadcast("data", {})
            self.send_json({"ok": True})
        elif path == "/api/play":
            src = str(body.get("src") or "")
            scene = str(body.get("scene") or "").strip()
            if not src and not scene:
                self.send_json({"error": "Nada que reproducir"}, 400)
                return
            if src:
                if not re.match(r"https?://", src, re.I):
                    self.send_json({"error": "Enlace inválido"}, 400)
                    return
                try:
                    vol = max(0.0, min(1.0, float(body.get("volume") if body.get("volume") is not None else 1)))
                except (TypeError, ValueError):
                    vol = 1.0
                broadcast("play", {"src": src, "name": str(body.get("name", ""))[:80], "volume": vol})
            if scene:
                try:
                    seconds = float(body.get("seconds") or 0)
                except (TypeError, ValueError):
                    seconds = 0
                seconds = max(0, min(seconds, 3600))
                threading.Thread(target=run_obs, args=(scene, seconds), daemon=True).start()
            self.send_json({"ok": True})
        elif path == "/api/obs/config":
            cfg = load_config()
            o = cfg["obs"]
            o["host"] = str(body.get("host") or "localhost").strip()
            try:
                o["port"] = int(body.get("port") or 4455)
            except (TypeError, ValueError):
                o["port"] = 4455
            if body.get("password") is not None:
                o["password"] = str(body["password"])
            save_config(cfg)
            self.send_json({"ok": True})
        elif path == "/api/stop":
            broadcast("stop", {})
            self.send_json({"ok": True})
        elif path == "/api/resolve":
            self.send_json(resolve(body.get("text", "")))
        else:
            self.send_json({"error": "No encontrado"}, 404)


def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))  # no envía datos, solo averigua la IP local
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "TU-IP-LOCAL"


if __name__ == "__main__":
    ThreadingHTTPServer.daemon_threads = True
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print("\n  Botonera lista\n")
    print("  En la PC (donde suena):   http://localhost:%d" % PORT)
    print("  En el celular (mismo Wi-Fi): http://%s:%d" % (lan_ip(), PORT))
    print("\n  Ctrl+C para cerrar.\n")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n  Cerrado.")
