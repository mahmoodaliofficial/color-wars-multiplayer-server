"""
Color Wars Pro v3 — Real-Time Multiplayer Backend (FastAPI + WebSockets)
Supports:
- Online Quick Match queues (2P, 3P, 4P) with automatic 10-second Bot Backfill
- Private Friend Rooms with 4-character codes + shareable invite links
- Synchronized move broadcasting, deterministic board seeds, and disconnect bot takeover
"""

import asyncio
import json
import random
import string
import time
from typing import Dict, List, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="Color Wars Multiplayer Server", version="3.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

ROOM_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"
BOT_NAMES = [
    "Zain_99", "NovaX", "Kira_CW", "ApexDot", "MiloPro",
    "Raza_7", "VexPlay", "SoraWin", "Tarek", "Lina_GG",
]
QUEUE_BACKFILL_SEC = 10


class PlayerConn:
    def __init__(self, ws: WebSocket, client_id: str, name: str):
        self.ws = ws
        self.client_id = client_id
        self.name = (name or "Player")[:14]
        self.room_id: Optional[str] = None
        self.seat: int = 0


class Room:
    def __init__(self, room_id: str, host: PlayerConn, settings: dict, is_private: bool = True):
        self.room_id = room_id
        self.host_id = host.client_id
        self.is_private = is_private
        self.started = False
        self.settings = {
            "playerCount": max(2, min(4, int(settings.get("playerCount", 2)))),
            "ruleMode": settings.get("ruleMode", "colorwars"),
            "mapType": settings.get("mapType", "classic"),
            "gridSizeSetting": settings.get("gridSizeSetting", "auto"),
            "startMode": settings.get("startMode", "preset"),
            "powerTiles": bool(settings.get("powerTiles", False)),
        }
        self.members: List[PlayerConn] = [host]
        self.created_at = time.time()
        host.room_id = room_id
        host.seat = 0


class QueueEntry:
    def __init__(self, conn: PlayerConn, player_count: int, settings: dict):
        self.conn = conn
        self.player_count = max(2, min(4, int(player_count)))
        self.settings = settings
        self.joined_at = time.time()


rooms: Dict[str, Room] = {}
queues: Dict[int, List[QueueEntry]] = {2: [], 3: [], 4: []}


def generate_room_code() -> str:
    for _ in range(50):
        code = "".join(random.choice(ROOM_CHARS) for _ in range(4))
        if code not in rooms:
            return code
    return "".join(random.choice(ROOM_CHARS) for _ in range(5))


async def safe_send(ws: WebSocket, payload: dict):
    try:
        await ws.send_text(json.dumps(payload))
    except Exception:
        pass


async def broadcast_room_state(room: Room):
    players_payload = [
        {
            "seat": idx,
            "id": m.client_id,
            "name": m.name,
            "isBot": False,
            "connected": True,
            "isHost": m.client_id == room.host_id,
        }
        for idx, m in enumerate(room.members)
    ]
    for idx, member in enumerate(room.members):
        member.seat = idx
        await safe_send(
            member.ws,
            {
                "type": "room_state",
                "roomId": room.room_id,
                "hostId": room.host_id,
                "mySeat": idx,
                "isHost": member.client_id == room.host_id,
                "settings": room.settings,
                "players": players_payload,
            },
        )


async def launch_match(room: Room, fill_with_bots: bool = True):
    if room.started:
        return
    room.started = True
    seed = random.randint(100000, 9999999)
    target_count = max(
        2,
        room.settings["playerCount"] if fill_with_bots else len(room.members),
    )

    used_names = {m.name for m in room.members}
    bot_pool = [b for b in BOT_NAMES if b not in used_names]
    random.shuffle(bot_pool)

    final_players = []
    for idx, m in enumerate(room.members):
        m.seat = idx
        final_players.append(
            {
                "seat": idx,
                "name": m.name,
                "isBot": False,
                "difficulty": "human",
            }
        )

    b_idx = 0
    while len(final_players) < target_count:
        seat = len(final_players)
        b_name = bot_pool[b_idx] if b_idx < len(bot_pool) else f"Bot_{seat + 1}"
        b_idx += 1
        final_players.append(
            {
                "seat": seat,
                "name": b_name,
                "isBot": True,
                "difficulty": "ai-medium" if seat % 2 == 1 else "ai-hard",
            }
        )

    match_settings = {**room.settings, "playerCount": len(final_players)}

    for idx, member in enumerate(room.members):
        await safe_send(
            member.ws,
            {
                "type": "match_start",
                "roomId": room.room_id,
                "mySeat": idx,
                "seed": seed,
                "settings": match_settings,
                "players": final_players,
            },
        )


def remove_from_queues(conn: PlayerConn):
    for pc in (2, 3, 4):
        queues[pc] = [e for e in queues[pc] if e.conn is not conn]


async def handle_leave(conn: PlayerConn):
    remove_from_queues(conn)
    if not conn.room_id:
        return
    room = rooms.get(conn.room_id)
    conn.room_id = None
    if not room:
        return

    if conn in room.members:
        leaving_seat = conn.seat
        leaving_name = conn.name
        room.members.remove(conn)

        if not room.members:
            rooms.pop(room.room_id, None)
            return

        if room.host_id == conn.client_id:
            room.host_id = room.members[0].client_id

        if room.started:
            for member in list(room.members):
                await safe_send(
                    member.ws,
                    {
                        "type": "player_left",
                        "roomId": room.room_id,
                        "seat": leaving_seat,
                        "name": leaving_name,
                    },
                )
        else:
            await broadcast_room_state(room)


async def matchmaking_worker():
    while True:
        await asyncio.sleep(1.0)
        now = time.time()
        for pc in (2, 3, 4):
            q = queues[pc]
            if not q:
                continue

            # Start immediately when enough real players are waiting
            while len(q) >= pc:
                batch = q[:pc]
                del q[:pc]
                code = generate_room_code()
                host_entry = batch[0]
                room = Room(code, host_entry.conn, host_entry.settings, is_private=False)
                for entry in batch[1:]:
                    entry.conn.room_id = code
                    entry.conn.seat = len(room.members)
                    room.members.append(entry.conn)
                rooms[code] = room
                await launch_match(room, fill_with_bots=False)

            # Backfill with bots if oldest waiting player reached timeout
            if q and (now - q[0].joined_at) >= QUEUE_BACKFILL_SEC:
                batch = list(q)
                q.clear()
                code = generate_room_code()
                host_entry = batch[0]
                room = Room(code, host_entry.conn, {**host_entry.settings, "playerCount": pc}, is_private=False)
                for entry in batch[1:]:
                    entry.conn.room_id = code
                    entry.conn.seat = len(room.members)
                    room.members.append(entry.conn)
                rooms[code] = room
                await launch_match(room, fill_with_bots=True)
            else:
                for entry in q:
                    wait_sec = int(now - entry.joined_at)
                    await safe_send(
                        entry.conn.ws,
                        {
                            "type": "queue_status",
                            "found": len(q),
                            "needed": pc,
                            "waitSec": wait_sec,
                        },
                    )


@app.on_event("startup")
async def on_startup():
    asyncio.create_task(matchmaking_worker())


@app.get("/")
@app.get("/health")
async def health():
    return {
        "status": "ok",
        "active_rooms": len(rooms),
        "queued": {str(k): len(v) for k, v in queues.items()},
    }


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    conn = PlayerConn(ws, f"c_{random.randint(10000,99999)}", "Player")

    try:
        while True:
            raw = await ws.receive_text()
            try:
                msg = json.loads(raw)
            except Exception:
                continue

            mtype = msg.get("type")
            if msg.get("clientId"):
                conn.client_id = str(msg["clientId"])[:32]
            if msg.get("name"):
                conn.name = str(msg["name"]).strip()[:14] or "Player"

            if mtype == "quick_match":
                await handle_leave(conn)
                pc = max(2, min(4, int(msg.get("playerCount", 2))))
                settings = msg.get("settings") or {}
                settings["playerCount"] = pc
                queues[pc].append(QueueEntry(conn, pc, settings))
                await safe_send(
                    ws,
                    {
                        "type": "queue_status",
                        "found": len(queues[pc]),
                        "needed": pc,
                        "waitSec": 0,
                    },
                )

            elif mtype == "create_room":
                await handle_leave(conn)
                code = generate_room_code()
                room = Room(code, conn, msg.get("settings") or {}, is_private=True)
                rooms[code] = room
                await broadcast_room_state(room)

            elif mtype == "join_room":
                await handle_leave(conn)
                code = str(msg.get("roomId", "")).strip().upper()
                room = rooms.get(code)
                if not room:
                    await safe_send(ws, {"type": "error", "message": f"Room {code} not found."})
                    continue
                if room.started:
                    await safe_send(ws, {"type": "error", "message": "Match already started."})
                    continue
                if len(room.members) >= room.settings["playerCount"]:
                    await safe_send(ws, {"type": "error", "message": "Room is full."})
                    continue

                conn.room_id = code
                conn.seat = len(room.members)
                room.members.append(conn)
                await broadcast_room_state(room)

            elif mtype == "start_room":
                code = str(msg.get("roomId", "")).strip().upper()
                room = rooms.get(code)
                if not room or room.host_id != conn.client_id:
                    continue
                fill_bots = bool(msg.get("fillWithBots", True))
                await launch_match(room, fill_with_bots=fill_bots)

            elif mtype == "move":
                code = conn.room_id or str(msg.get("roomId", "")).strip().upper()
                room = rooms.get(code)
                if not room or not room.started:
                    continue
                payload = {
                    "type": "remote_move",
                    "seat": int(msg.get("seat", conn.seat)),
                    "r": int(msg.get("r", 0)),
                    "c": int(msg.get("c", 0)),
                    "turnCount": int(msg.get("turnCount", 0)),
                }
                for member in list(room.members):
                    if member is not conn:
                        await safe_send(member.ws, payload)

            elif mtype == "leave_room":
                await handle_leave(conn)

    except WebSocketDisconnect:
        await handle_leave(conn)
    except Exception:
        await handle_leave(conn)
