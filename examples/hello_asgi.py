"""A tiny ASGI app used for manual smoke tests and examples.

    python -m keel run examples.hello_asgi:app --port 8000
    curl -i localhost:8000/
    curl -i -X POST --data-binary @README.md localhost:8000/echo
"""

from __future__ import annotations

import asyncio


async def app(scope, receive, send):
    assert scope["type"] == "http"

    if scope["path"] == "/echo":
        chunks = []
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunks.append(message.get("body", b""))
            if not message.get("more_body", False):
                break
        body = b"".join(chunks)
        await send(
            {
                "type": "http.response.start",
                "status": 200,
                "headers": [(b"content-type", b"application/octet-stream")],
            }
        )
        await send({"type": "http.response.body", "body": body})
        return

    if scope["path"] == "/slow":
        await asyncio.sleep(2.0)

    body = (
        f"method={scope['method']} path={scope['path']} "
        f"query={scope['query_string']!r} client={scope['client']}\n"
    ).encode()
    await send(
        {
            "type": "http.response.start",
            "status": 200,
            "headers": [
                (b"content-type", b"text/plain; charset=utf-8"),
                (b"content-length", str(len(body)).encode()),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})
