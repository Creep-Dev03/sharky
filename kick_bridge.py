"""
kick_bridge.py - Puente entre el chat de Kick y el widget Sharky

Desde octubre de 2026 Kick dejó Pusher y usa Centrifugo. Este puente:
  1. Pide a Kick el servidor de chat y un token de invitado (sin login).
  2. Se conecta con el Origin que Kick exige (https://kick.com). Un navegador NO puede
     poner ese Origin, por eso esto tiene que hacerse desde Python y no desde el HTML.
  3. Filtra los mensajes que empiezan con "!" y los reenvía al widget como
     {"user": "...", "content": "!poke"} en ws://127.0.0.1:8765

Instalación (una sola vez):   pip install websockets aiohttp
Uso:                          python kick_bridge.py
Opciones:
  --channel ID    ID del canal (lo ves junto al chatroom, ver README)
  --chatroom ID   ID de la sala de chat
  --all           reenvía TODOS los mensajes (útil para depurar)
  --debug         muestra todos los eventos que llegan de Kick
  --demo          NO usa Kick: simula !poke / !alimentar cada 6 s para probar el widget
"""

import argparse
import asyncio
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

import websockets
from aiohttp import web

# ----------------------------- CONFIGURACIÓN -----------------------------
CHATROOM_ID = "42557260"   # kick.com/api/v2/channels/<canal>  ->  "chatroom": {"id": ...}
CHANNEL_ID = "42845593"            # kick.com/api/v2/channels/<canal>  ->  "id": ...   (recomendado)
# En la nube (Render) existe la variable PORT: escuchamos en todas las interfaces.
# En tu PC / .exe no existe: escuchamos solo en local (127.0.0.1:8765).
EN_LA_NUBE = "PORT" in os.environ
BRIDGE_HOST = "0.0.0.0" if EN_LA_NUBE else "127.0.0.1"
BRIDGE_PORT = int(os.environ.get("PORT", 8765))
try:
    sys.stdout.reconfigure(line_buffering=True)   # que los logs de Render aparezcan al instante
except Exception:  # noqa: BLE001
    pass
# -------------------------------------------------------------------------


def cargar_config():
    """Lee config.json (junto al .py o al .exe). Si no existe, lo crea con los valores de arriba.
    Así la streamer puede cambiar los IDs sin tocar código ni recompilar."""
    global CHATROOM_ID, CHANNEL_ID
    base = os.path.dirname(sys.executable if getattr(sys, "frozen", False)
                           else os.path.abspath(__file__))
    ruta = os.path.join(base, "config.json")
    try:
        if os.path.exists(ruta):
            with open(ruta, encoding="utf-8") as f:
                cfg = json.load(f)
            CHATROOM_ID = str(cfg.get("chatroom_id", CHATROOM_ID))
            CHANNEL_ID = str(cfg.get("channel_id", CHANNEL_ID))
        else:
            with open(ruta, "w", encoding="utf-8") as f:
                json.dump({"chatroom_id": CHATROOM_ID, "channel_id": CHANNEL_ID}, f, indent=2)
            print(f"[config] Creé {ruta}")
    except Exception as e:  # noqa: BLE001
        print(f"[config] No pude leer config.json ({e}); uso los valores por defecto.")
    # Variables de entorno (Render) tienen prioridad
    CHATROOM_ID = os.environ.get("CHATROOM_ID", CHATROOM_ID)
    CHANNEL_ID = os.environ.get("CHANNEL_ID", CHANNEL_ID)


cargar_config()

API = "https://web.kick.com/api/v1/realtime"
ORIGIN = "https://kick.com"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36")
EVENTO_CHAT = "App\\Events\\ChatMessageEvent"

clientes_widget = set()
ids_vistos = []


# ============================ HTTP (token y servidor) ============================
def post_json(url, body):
    req = urllib.request.Request(
        url,
        data=json.dumps(body).encode(),
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Origin": ORIGIN,
            "Referer": ORIGIN + "/",
            "User-Agent": UA,
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code} al llamar {url}: {e.read()[:200]!r}") from e


def obtener_url_ws(client_id, channel_id):
    body = {
        "client": {"id": client_id, "type": "web"},
        "capabilities": {"accepted_providers": [{"provider": "centrifugo"}]},
    }
    url = f"{API}/channels/{channel_id}/chat/connection" if channel_id else f"{API}/connection"
    data = post_json(url, body).get("data", {})
    for c in data.get("connections", []):
        if c.get("provider") == "centrifugo" and c.get("credentials", {}).get("url"):
            return c["credentials"]["url"]
    raise RuntimeError(f"Kick no ofreció Centrifugo. Respuesta: {data}")


def obtener_token(client_id):
    data = post_json(f"{API}/auth/connection", {"client_id": client_id}).get("data", {})
    if not data.get("token"):
        raise RuntimeError(f"Kick no devolvió token. Respuesta: {data}")
    return data["token"]


# ============================ Protocolo (lógica pura) ============================
class Estado:
    def __init__(self, canales):
        self.canales = canales
        self.sig_id = 1
        self.pendientes = {}        # id -> ("connect"|"subscribe"|"refresh", info)
        self.ping_s = 25
        self.refrescar_en = None    # time.monotonic() en el que hay que renovar token
        self.suscrito = False

    def nuevo_id(self):
        self.sig_id += 1
        return self.sig_id


def procesar_linea(linea, est, ahora):
    """Procesa UNA línea JSON del servidor.
    Devuelve (frames_a_enviar, mensajes_de_chat). Lanza RuntimeError si hay que reconectar."""
    enviar, chats = [], []
    if linea == "{}":                       # ping del servidor -> responder pong
        return ["{}"], chats

    msg = json.loads(linea)
    mid = msg.get("id")

    if mid in est.pendientes:
        tipo, info = est.pendientes.pop(mid)
        if "error" in msg:
            e = msg["error"]
            if tipo == "subscribe" and not e.get("temporary") and e.get("code") == 103:
                print(f"[kick] ⚠️ Sin permiso para el canal {info} (se ignora)")
            else:
                raise RuntimeError(f"Kick rechazó '{tipo}': {e}")
        elif tipo == "connect":
            c = msg.get("connect", {})
            if c.get("ping"):
                est.ping_s = int(c["ping"])
            if c.get("expires") and c.get("ttl"):
                ttl = int(c["ttl"])
                est.refrescar_en = ahora + max(ttl - 120, ttl / 2)
            for canal in est.canales:
                i = est.nuevo_id()
                est.pendientes[i] = ("subscribe", canal)
                enviar.append(json.dumps({"id": i, "subscribe": {"channel": canal}}))
        elif tipo == "subscribe":
            est.suscrito = True
            print(f"[kick] ✅ Suscrito a {info}. Esperando mensajes...")
        elif tipo == "refresh":
            c = msg.get("refresh", {})
            if c.get("expires") and c.get("ttl"):
                ttl = int(c["ttl"])
                est.refrescar_en = ahora + max(ttl - 120, ttl / 2)
        return enviar, chats

    push = msg.get("push")
    if push:
        if "disconnect" in push:
            raise RuntimeError(f"Kick desconectó: {push['disconnect']}")
        if "unsub" in push:
            raise RuntimeError(f"Kick canceló la suscripción: {push['unsub']}")
        sobre = (push.get("pub") or {}).get("data") or {}
        if sobre.get("event") == EVENTO_CHAT:
            datos = sobre.get("data")
            if isinstance(datos, str):
                datos = json.loads(datos)
            chats.append({
                "id": datos.get("id"),
                "user": (datos.get("sender") or {}).get("username", "Espectador"),
                "content": (datos.get("content") or "").strip(),
            })
        elif sobre.get("event"):
            chats.append({"_evento": sobre["event"]})   # solo para --debug
    return enviar, chats


# ============================ Widget (servidor local) ============================
async def ruta_raiz(request):
    """'/' sirve para dos cosas: los widgets se conectan aquí por WebSocket, y si alguien
    la abre en un navegador (o Render la sondea) responde 'OK'."""
    if request.headers.get("Upgrade", "").lower() != "websocket":
        return web.Response(text="Sharky bridge OK\n")

    ws = web.WebSocketResponse(heartbeat=20)
    await ws.prepare(request)
    clientes_widget.add(ws)
    print(f"[puente] Widget conectado ({len(clientes_widget)} activo/s)")
    try:
        async for _ in ws:      # el widget solo manda un 'ping' invisible; lo ignoramos
            pass
    finally:
        clientes_widget.discard(ws)
        print(f"[puente] Widget desconectado ({len(clientes_widget)} activo/s)")
    return ws


async def ruta_health(request):
    """Para Render y para monitores (UptimeRobot, etc.). Acepta GET y HEAD."""
    return web.Response(text="OK\n")


async def difundir(payload):
    if clientes_widget:
        texto = json.dumps(payload, ensure_ascii=False)
        await asyncio.gather(*(c.send_str(texto) for c in list(clientes_widget)),
                             return_exceptions=True)


async def manejar_chat(chat, reenviar_todo, debug):
    if "_evento" in chat:
        if debug:
            print(f"[debug] evento: {chat['_evento']}")
        return
    if chat["id"] in ids_vistos:
        return
    ids_vistos.append(chat["id"])
    del ids_vistos[:-200]
    print(f"[chat] {chat['user']}: {chat['content']}")
    if reenviar_todo or chat["content"].startswith("!"):
        await difundir({"user": chat["user"], "content": chat["content"]})


# ============================ Conexión a Kick ============================
async def sesion_kick(channel_id, chatroom_id, reenviar_todo, debug):
    """Una conexión completa. Devuelve True si llegó a suscribirse."""
    client_id = str(uuid.uuid4())
    print("[kick] Pidiendo servidor y token a Kick...")
    url = await asyncio.to_thread(obtener_url_ws, client_id, channel_id)
    token = await asyncio.to_thread(obtener_token, client_id)
    print(f"[kick] Conectando a {url}")

    est = Estado([f"chatrooms.{chatroom_id}.v2"])
    async with websockets.connect(url, origin=ORIGIN, user_agent_header=UA,
                                  ping_interval=None, max_size=2**22) as kick:
        est.pendientes[1] = ("connect", None)
        await kick.send(json.dumps({"id": 1, "connect": {"token": token, "name": "js"}}))

        while True:
            # Renovar el token antes de que caduque (dura ~45 min)
            if est.refrescar_en and time.monotonic() >= est.refrescar_en:
                est.refrescar_en = None
                nuevo = await asyncio.to_thread(obtener_token, client_id)
                i = est.nuevo_id()
                est.pendientes[i] = ("refresh", None)
                await kick.send(json.dumps({"id": i, "refresh": {"token": nuevo}}))

            try:
                raw = await asyncio.wait_for(kick.recv(), timeout=est.ping_s + 20)
            except asyncio.TimeoutError:
                raise RuntimeError("Kick dejó de responder (sin pings)")

            for linea in raw.split("\n"):
                linea = linea.strip()
                if not linea:
                    continue
                enviar, chats = procesar_linea(linea, est, time.monotonic())
                for f in enviar:
                    await kick.send(f)
                for chat in chats:
                    await manejar_chat(chat, reenviar_todo, debug)


async def bucle_kick(channel_id, chatroom_id, reenviar_todo, debug):
    espera = 3
    while True:
        try:
            await sesion_kick(channel_id, chatroom_id, reenviar_todo, debug)
        except websockets.ConnectionClosed as e:
            code = e.rcvd.code if e.rcvd else 0
            print(f"[kick] Conexión cerrada (código {code}).")
            if 3500 <= code <= 3999 or 4500 <= code <= 4999:
                espera = 300
                print("[kick] Kick no quiere este cliente por ahora; reintento en 5 min.")
        except Exception as e:  # noqa: BLE001
            print(f"[kick] ❌ {e}")
        print(f"[kick] Reintentando en {espera} s...")
        await asyncio.sleep(espera)
        espera = min(espera * 2, 60)


async def bucle_demo():
    cmds = ["!poke", "!alimentar"]
    i = 0
    while True:
        await asyncio.sleep(6)
        c = cmds[i % 2]
        i += 1
        print(f"[demo] enviando {c}")
        await difundir({"user": "TestUser", "content": c})


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--channel", default=CHANNEL_ID)
    ap.add_argument("--chatroom", default=CHATROOM_ID)
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--debug", action="store_true")
    ap.add_argument("--demo", action="store_true")
    a = ap.parse_args()

    app = web.Application()
    app.router.add_get("/", ruta_raiz)          # add_get también acepta HEAD
    app.router.add_get("/health", ruta_health)
    runner = web.AppRunner(app, access_log=None)   # sin log de cada visita (evita ruido)
    await runner.setup()
    try:
        await web.TCPSite(runner, BRIDGE_HOST, BRIDGE_PORT).start()
    except OSError:
        print(f"\n❌ El puerto {BRIDGE_PORT} ya está en uso. Probablemente ya hay otro "
              "KickBridge abierto. Ciérralo y vuelve a intentar.")
        await runner.cleanup()
        return

    try:
        print(f"[puente] Escuchando en {BRIDGE_HOST}:{BRIDGE_PORT}")
        print(f"[puente] Canal={CHANNEL_ID or '(no definido)'}  Chatroom={CHATROOM_ID}")
        if a.demo:
            await bucle_demo()
        else:
            await bucle_kick(a.channel, a.chatroom, a.all, a.debug)
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[puente] Cerrado.")
    except Exception as e:  # noqa: BLE001
        print(f"\n❌ Error inesperado: {e!r}")
    finally:
        if getattr(sys, "frozen", False):   # solo cuando es .exe: evita que la ventana se cierre sola
            input("\nPresiona Enter para cerrar...")
