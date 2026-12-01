"""Kerala Road Race - serves index.html and the race WebSocket on one port.

    python web_server.py      then open http://localhost:8765
"""
import asyncio
import os
from http import HTTPStatus
from pathlib import Path

import websockets
from websockets.datastructures import Headers
from websockets.http11 import Response

import server as race

PORT = int(os.environ.get("PORT", 8765))
PAGE = Path(__file__).with_name("index.html")


def http_response(status, body, content_type):
    data = body.encode("utf-8")
    headers = Headers({"Content-Type": content_type, "Content-Length": str(len(data)), "Cache-Control": "no-store"})
    return Response(status.value, status.phrase, headers, data)


def process_request(connection, request):
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return None                                   # the race socket
    if request.path in ("/", "/index.html"):
        return http_response(HTTPStatus.OK, PAGE.read_text(encoding="utf-8"), "text/html; charset=utf-8")
    return http_response(HTTPStatus.NOT_FOUND, "Not found", "text/plain; charset=utf-8")


async def main():
    async with websockets.serve(race.handler, "0.0.0.0", PORT, process_request=process_request):
        print(f"Kerala Road Race running on http://localhost:{PORT}")
        await asyncio.Future()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
