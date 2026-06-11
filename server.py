"""
PixelTown — Host Server
Görev: Oyuncuların bağlandığı WebSocket sunucusu. Host'un telefonunda çalışır.
Kurulum: pip install websockets aiohttp
Çalıştır: python server.py
"""

import asyncio
import json
import time
import uuid
import aiohttp
import websockets
from websockets.server import WebSocketServerProtocol

# ---------------------------------------------------------
# Ayarlar
# ---------------------------------------------------------

HOST_PORT = 9000
MAX_PLAYERS = 20
SIGNAL_SERVER_URL = "http://<SIGNAL_SERVER_IP>:8000"  # Kendi adresinle değiştir
HEARTBEAT_INTERVAL = 30  # saniye
WORLD_WIDTH = 64
WORLD_HEIGHT = 64

# ---------------------------------------------------------
# Dünya Durumu
# ---------------------------------------------------------

world_blocks: dict[str, dict] = {}
# Örnek: {"5,3": {"type": "grass", "placed_by": "oyuncu1", "mod": None}}

# ---------------------------------------------------------
# Bağlı oyuncular  {websocket: PlayerState}
# ---------------------------------------------------------

players: dict[WebSocketServerProtocol, dict] = {}
room_id: str | None = None


# ---------------------------------------------------------
# Yardımcı: Mesaj gönder
# ---------------------------------------------------------

async def send(ws: WebSocketServerProtocol, msg_type: str, data: dict):
    payload = json.dumps({"type": msg_type, **data})
    try:
        await ws.send(payload)
    except Exception:
        pass


async def broadcast(msg_type: str, data: dict, exclude: WebSocketServerProtocol | None = None):
    """Tüm bağlı oyunculara mesaj gönder."""
    payload = json.dumps({"type": msg_type, **data})
    targets = [ws for ws in players if ws != exclude]
    if targets:
        await asyncio.gather(*[ws.send(payload) for ws in targets], return_exceptions=True)


# ---------------------------------------------------------
# Mesaj İşleyiciler
# ---------------------------------------------------------

async def handle_join(ws: WebSocketServerProtocol, data: dict):
    if len(players) >= MAX_PLAYERS:
        await send(ws, "error", {"message": "Oda dolu!"})
        await ws.close()
        return

    player_id = str(uuid.uuid4())[:8]
    players[ws] = {
        "id": player_id,
        "name": data.get("name", "Oyuncu"),
        "x": 10,
        "y": 10,
        "skin": data.get("skin", None),
        "joined_at": time.time(),
    }

    # Yeni oyuncuya mevcut durumu gönder
    await send(ws, "welcome", {
        "your_id": player_id,
        "world": world_blocks,
        "players": [
            {"id": p["id"], "name": p["name"], "x": p["x"], "y": p["y"]}
            for p in players.values()
        ],
    })

    # Diğerlerine bildir
    await broadcast("player_joined", {
        "id": player_id,
        "name": players[ws]["name"],
        "x": players[ws]["x"],
        "y": players[ws]["y"],
    }, exclude=ws)

    print(f"[+] {players[ws]['name']} ({player_id}) bağlandı. Toplam: {len(players)}")


async def handle_move(ws: WebSocketServerProtocol, data: dict):
    player = players.get(ws)
    if not player:
        return
    player["x"] = data.get("x", player["x"])
    player["y"] = data.get("y", player["y"])
    await broadcast("player_moved", {
        "id": player["id"],
        "x": player["x"],
        "y": player["y"],
    }, exclude=ws)


async def handle_place_block(ws: WebSocketServerProtocol, data: dict):
    player = players.get(ws)
    if not player:
        return

    x, y = data.get("x"), data.get("y")
    block_type = data.get("block_type", "grass")
    mod = data.get("mod", None)

    if x is None or y is None:
        return

    key = f"{x},{y}"
    world_blocks[key] = {
        "type": block_type,
        "placed_by": player["id"],
        "mod": mod,
    }

    await broadcast("block_placed", {
        "x": x, "y": y,
        "block_type": block_type,
        "placed_by": player["id"],
        "mod": mod,
    })


async def handle_remove_block(ws: WebSocketServerProtocol, data: dict):
    x, y = data.get("x"), data.get("y")
    key = f"{x},{y}"
    if key in world_blocks:
        del world_blocks[key]
        await broadcast("block_removed", {"x": x, "y": y})


async def handle_chat(ws: WebSocketServerProtocol, data: dict):
    player = players.get(ws)
    if not player:
        return
    message = str(data.get("message", ""))[:200]  # Max 200 karakter
    await broadcast("chat_message", {
        "from_id": player["id"],
        "from_name": player["name"],
        "message": message,
        "timestamp": time.time(),
    })


async def handle_skin_update(ws: WebSocketServerProtocol, data: dict):
    player = players.get(ws)
    if not player:
        return
    player["skin"] = data.get("skin")
    await broadcast("skin_updated", {
        "player_id": player["id"],
        "skin": player["skin"],
    })


# ---------------------------------------------------------
# Ana bağlantı döngüsü
# ---------------------------------------------------------

MESSAGE_HANDLERS = {
    "join":         handle_join,
    "move":         handle_move,
    "place_block":  handle_place_block,
    "remove_block": handle_remove_block,
    "chat":         handle_chat,
    "skin_update":  handle_skin_update,
}


async def connection_handler(ws: WebSocketServerProtocol, path: str):
    try:
        async for raw in ws:
            try:
                data = json.loads(raw)
                msg_type = data.get("type")
                handler = MESSAGE_HANDLERS.get(msg_type)
                if handler:
                    await handler(ws, data)
            except json.JSONDecodeError:
                pass
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        player = players.pop(ws, None)
        if player:
            await broadcast("player_left", {"id": player["id"], "name": player["name"]})
            print(f"[-] {player['name']} ayrıldı. Toplam: {len(players)}")


# ---------------------------------------------------------
# Signal Server ile iletişim
# ---------------------------------------------------------

async def register_room(room_name: str):
    global room_id
    async with aiohttp.ClientSession() as session:
        payload = {
            "name": room_name,
            "host_ip": "AUTO",   # Signal server kaynak IP'yi görebilir
            "host_port": HOST_PORT,
            "max_players": MAX_PLAYERS,
        }
        async with session.post(f"{SIGNAL_SERVER_URL}/rooms", json=payload) as resp:
            if resp.status == 200:
                data = await resp.json()
                room_id = data["room_id"]
                print(f"[✓] Oda kaydedildi. ID: {room_id}")
            else:
                print("[!] Sinyal sunucusuna bağlanılamadı, yerel modda devam ediliyor.")


async def heartbeat_loop():
    """Her 30 saniyede signal server'a heartbeat gönder."""
    async with aiohttp.ClientSession() as session:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL)
            if room_id:
                try:
                    payload = {"room_id": room_id, "current_players": len(players)}
                    await session.post(f"{SIGNAL_SERVER_URL}/rooms/heartbeat", json=payload)
                except Exception:
                    pass


# ---------------------------------------------------------
# Başlat
# ---------------------------------------------------------

async def main():
    room_name = input("Oda adı: ").strip() or "Benim Odam"

    await register_room(room_name)

    async with websockets.serve(connection_handler, "0.0.0.0", HOST_PORT):
        print(f"[✓] Host sunucu başlatıldı → port {HOST_PORT}")
        await asyncio.gather(
            asyncio.Future(),   # Sonsuza kadar çalış
            heartbeat_loop(),
        )


if __name__ == "__main__":
    asyncio.run(main())
