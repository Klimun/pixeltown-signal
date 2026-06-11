"""
PixelTown — Signal Server
Görev: Oda listesini tutar, oyuncuları host'a yönlendirir.
Kurulum: pip install fastapi uvicorn
Çalıştır: uvicorn app:app --host 0.0.0.0 --port 8000
"""

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import Optional
import time
import uuid

app = FastAPI(title="PixelTown Signal Server")

# ---------------------------------------------------------
# Bellek içi oda deposu  {room_id: RoomInfo}
# Üretimde Redis veya SQLite kullanılabilir
# ---------------------------------------------------------
rooms: dict[str, dict] = {}

ROOM_TIMEOUT_SECONDS = 60  # Host bu süre heartbeat göndermezse oda silinir


# ---------------------------------------------------------
# Veri Modelleri
# ---------------------------------------------------------

class RoomCreate(BaseModel):
    name: str                  # Oda adı
    host_ip: str               # Host'un dış IP adresi
    host_port: int             # Host'un dinlediği port
    max_players: int = 20
    has_password: bool = False
    mods: list[str] = []       # Aktif mod isimleri


class RoomHeartbeat(BaseModel):
    room_id: str
    current_players: int


class RoomInfo(BaseModel):
    room_id: str
    name: str
    host_ip: str
    host_port: int
    max_players: int
    current_players: int
    has_password: bool
    mods: list[str]
    created_at: float


# ---------------------------------------------------------
# Yardımcı fonksiyonlar
# ---------------------------------------------------------

def cleanup_stale_rooms():
    """Heartbeat gelmemiş eski odaları temizle."""
    now = time.time()
    stale = [
        rid for rid, r in rooms.items()
        if now - r["last_heartbeat"] > ROOM_TIMEOUT_SECONDS
    ]
    for rid in stale:
        del rooms[rid]


# ---------------------------------------------------------
# Endpoint'ler
# ---------------------------------------------------------

@app.get("/")
def root():
    return {"service": "PixelTown Signal Server", "status": "online"}


@app.post("/rooms", response_model=RoomInfo)
def create_room(data: RoomCreate):
    """Host bir oda açar ve room_id alır."""
    cleanup_stale_rooms()

    room_id = str(uuid.uuid4())[:8].upper()   # Örn: "A3F9B2C1"
    now = time.time()

    rooms[room_id] = {
        "room_id": room_id,
        "name": data.name,
        "host_ip": data.host_ip,
        "host_port": data.host_port,
        "max_players": data.max_players,
        "current_players": 1,
        "has_password": data.has_password,
        "mods": data.mods,
        "created_at": now,
        "last_heartbeat": now,
    }

    return RoomInfo(**rooms[room_id])


@app.get("/rooms", response_model=list[RoomInfo])
def list_rooms():
    """Tüm aktif odaları listele."""
    cleanup_stale_rooms()
    return [RoomInfo(**r) for r in rooms.values()]


@app.get("/rooms/{room_id}", response_model=RoomInfo)
def get_room(room_id: str):
    """Tek bir odanın bilgisini döner (bağlanmadan önce kullanılır)."""
    cleanup_stale_rooms()
    room = rooms.get(room_id.upper())
    if not room:
        raise HTTPException(status_code=404, detail="Oda bulunamadı")
    return RoomInfo(**room)


@app.post("/rooms/heartbeat")
def heartbeat(data: RoomHeartbeat):
    """Host her 30 saniyede bir bu endpoint'i çağırır, oda canlı kalır."""
    room = rooms.get(data.room_id.upper())
    if not room:
        raise HTTPException(status_code=404, detail="Oda bulunamadı")

    room["last_heartbeat"] = time.time()
    room["current_players"] = data.current_players
    return {"status": "ok"}


@app.delete("/rooms/{room_id}")
def close_room(room_id: str):
    """Host odayı kapatır."""
    room_id = room_id.upper()
    if room_id not in rooms:
        raise HTTPException(status_code=404, detail="Oda bulunamadı")
    del rooms[room_id]
    return {"status": "closed"}
