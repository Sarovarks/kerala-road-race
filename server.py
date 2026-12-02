"""Kerala Road Race - multiplayer race server (WebSocket).

Each browser drives its own vehicle and reports its position; the server
keeps the room, starts every racer on the same seed (same obstacles), relays
all positions 15 times a second and decides the finishing order.
"""
import asyncio
import json
import os
import random

import websockets

PORT = int(os.environ.get("PORT", 8765))
RACE = 1200                  # metres
TICK = 1 / 15                # position broadcast rate
FINISH_GRACE = 30            # seconds the others get after the winner finishes
MAX_PLAYERS = 6
RIDES = ("car", "auto", "bus", "scooter")
CODE_CHARS = "ABCDEFGHJKMNPQRSTUVWXYZ23456789"   # no 0/O, 1/I/L look-alikes
MAX_VOICE = 90_000           # a few seconds of recorded "punch dialogue" (data URL)

ROOMS = {}


class Room:
    def __init__(self, code):
        self.code = code
        self.players = []        # [{"ws", "name", "ride"}] in join order
        self.host = None
        self.state = "lobby"     # lobby -> racing -> results -> racing ...
        self.seed = 0
        self.pos = {}            # name -> [x, z, speed, vx, boosting]
        self.finish = {}         # name -> race time in seconds
        self.first_finish = None
        self.rematch = set()
        self.task = None

    def names(self):
        return [p["name"] for p in self.players]

    def unique_name(self, name):
        base, n = name, 2
        while name in self.names():
            name = f"{base} {n}"
            n += 1
        return name

    def find(self, ws):
        return next((p for p in self.players if p["ws"] is ws), None)


def clean_voice(v):
    """Accept a short recorded clip as a data: URL, or nothing."""
    if isinstance(v, str) and v.startswith("data:audio/") and len(v) <= MAX_VOICE:
        return v
    return None


def new_code():
    while True:
        code = "".join(random.choices(CODE_CHARS, k=4))
        if code not in ROOMS:
            return code


async def send(ws, data):
    try:
        await ws.send(json.dumps(data))
    except websockets.ConnectionClosed:
        pass


async def broadcast(room, data):
    msg = json.dumps(data)
    for p in list(room.players):
        try:
            await p["ws"].send(msg)
        except websockets.ConnectionClosed:
            pass


async def broadcast_lobby(room):
    roster = [{"name": p["name"], "ride": p["ride"]} for p in room.players]
    for p in list(room.players):
        await send(p["ws"], {"type": "lobby", "you": p["name"], "code": room.code,
                             "players": roster, "host": room.host, "max": MAX_PLAYERS})


async def start_race(room):
    room.state = "racing"
    room.seed = random.randrange(1, 2**31)
    room.pos = {}
    room.finish = {}
    room.first_finish = None
    room.rematch = set()
    grid = [{"name": p["name"], "ride": p["ride"], "slot": i, "voice": p.get("voice")}
            for i, p in enumerate(room.players)]
    for p in list(room.players):
        await send(p["ws"], {"type": "start", "you": p["name"], "seed": room.seed,
                             "race": RACE, "players": grid, "countdown": 3})
    if room.task is None or room.task.done():
        room.task = asyncio.create_task(room_loop(room))


def ranking(room):
    done = sorted(room.finish.items(), key=lambda kv: kv[1])
    rest = [n for n in room.names() if n not in room.finish]
    rest.sort(key=lambda n: -(room.pos.get(n, [0, 0])[1]))
    rides = {p["name"]: p["ride"] for p in room.players}
    return ([{"name": n, "ride": rides.get(n, "car"), "time": t} for n, t in done] +
            [{"name": n, "ride": rides.get(n, "car"), "time": None} for n in rest])


async def end_race(room):
    room.state = "results"
    await broadcast(room, {"type": "results", "rank": ranking(room)})


async def room_loop(room):
    loop = asyncio.get_running_loop()
    while room.players:
        await asyncio.sleep(TICK)
        if room.state != "racing":
            continue
        await broadcast(room, {"type": "positions", "p": room.pos})
        everyone_done = all(n in room.finish for n in room.names())
        late = room.first_finish is not None and loop.time() - room.first_finish > FINISH_GRACE
        if everyone_done or late:
            await end_race(room)


def clean_pos(msg):
    def num(key, lo, hi):
        try:
            return max(lo, min(hi, float(msg.get(key, 0))))
        except (TypeError, ValueError):
            return 0.0
    return [round(num("x", -8, 8), 2), round(num("z", -50, RACE + 400), 2),
            round(num("speed", 0, 80), 2), round(num("vx", -30, 30), 2), 1 if msg.get("boost") else 0]


async def leave(room, ws):
    p = room.find(ws)
    if p is None:
        return
    room.players.remove(p)
    room.pos.pop(p["name"], None)
    room.rematch.discard(p["name"])
    if not room.players:
        ROOMS.pop(room.code, None)
        return
    if room.host == p["name"]:
        room.host = room.players[0]["name"]
    if room.state == "lobby":
        await broadcast_lobby(room)
        return
    await broadcast(room, {"type": "player_left", "name": p["name"]})
    if room.state == "racing" and all(n in room.finish for n in room.names()):
        await end_race(room)
    elif room.state == "results" and room.rematch >= set(room.names()):
        await start_race(room)


async def handler(ws):
    room = None
    try:
        async for raw in ws:
            msg = json.loads(raw)
            kind = msg.get("type")

            if kind == "pos" and room is not None:
                me = room.find(ws)
                if me and room.state == "racing" and me["name"] not in room.finish:
                    room.pos[me["name"]] = clean_pos(msg)
                continue

            name = str(msg.get("name", "Player")).strip()[:16] or "Player"
            ride = msg.get("ride") if msg.get("ride") in RIDES else "car"

            if kind == "create_room" and room is None:
                room = Room(new_code())
                room.players.append({"ws": ws, "name": name, "ride": ride, "voice": clean_voice(msg.get("voice"))})
                room.host = name
                ROOMS[room.code] = room
                await send(ws, {"type": "room_created", "code": room.code})
                await broadcast_lobby(room)

            elif kind == "join_room" and room is None:
                target = ROOMS.get(str(msg.get("code", "")).strip().upper())
                if target is None:
                    await send(ws, {"type": "error", "message":
                                    "Ee code-il room illa. Code sheriyaano ennu nokkuka. "
                                    "Server restart aayaal room pokum, appol host pudhiya room undaakkanam."})
                elif target.state != "lobby":
                    await send(ws, {"type": "error", "message": "Ee room-il race already thudangi."})
                elif len(target.players) >= MAX_PLAYERS:
                    await send(ws, {"type": "error", "message": f"Room full aanu ({MAX_PLAYERS}/{MAX_PLAYERS})."})
                else:
                    room = target
                    room.players.append({"ws": ws, "name": room.unique_name(name), "ride": ride,
                                         "voice": clean_voice(msg.get("voice"))})
                    await broadcast_lobby(room)

            elif kind == "set_ride" and room is not None and room.state == "lobby":
                me = room.find(ws)
                if me:
                    me["ride"] = ride
                    await broadcast_lobby(room)

            elif kind == "voice" and room is not None:
                me = room.find(ws)
                if me:
                    me["voice"] = clean_voice(msg.get("data"))

            elif kind == "start" and room is not None and room.state == "lobby":
                me = room.find(ws)
                if not me or me["name"] != room.host:
                    await send(ws, {"type": "error", "message": "Host-inu mathrame start cheyyaan pattu"})
                elif len(room.players) < 2:
                    await send(ws, {"type": "error", "message": "Kuranjathu randu per venam"})
                else:
                    await start_race(room)

            elif kind == "finish" and room is not None and room.state == "racing":
                me = room.find(ws)
                if me and me["name"] not in room.finish:
                    try:
                        t = max(1.0, float(msg.get("time", 0)))
                    except (TypeError, ValueError):
                        continue
                    room.finish[me["name"]] = t
                    room.pos.pop(me["name"], None)
                    if room.first_finish is None:
                        room.first_finish = asyncio.get_running_loop().time()
                    await broadcast(room, {"type": "finished", "name": me["name"], "time": t,
                                           "place": len(room.finish)})

            elif kind == "rematch" and room is not None and room.state == "results":
                me = room.find(ws)
                if me:
                    room.rematch.add(me["name"])
                    if room.rematch >= set(room.names()):
                        await start_race(room)
                    else:
                        await broadcast(room, {"type": "rematch_wait", "ready": sorted(room.rematch),
                                               "total": len(room.players)})

    except (websockets.ConnectionClosed, json.JSONDecodeError):
        pass
    finally:
        if room is not None:
            await leave(room, ws)


async def serve(host="0.0.0.0", port=PORT):
    return await websockets.serve(handler, host, port)


if __name__ == "__main__":
    async def main():
        server = await serve()
        print(f"Kerala Road Race server on port {PORT}")
        await server.wait_closed()
    asyncio.run(main())
