"""FastAPI on keel (ASGI).

FastAPI's application is a three-argument callable, so keel's detection picks
the ASGI adapter::

    python -m keel run examples.fastapi_app:app --port 8762 --workers 3

What this example is here to prove:

* **lifespan** - the ``lifespan`` context manager runs through keel's
  ``LifespanManager``, and the value it stores is visible to requests through
  ``scope["state"]`` (FastAPI copies it onto ``request.state``);
* **body streaming** - ``await request.body()`` pulls through keel's
  ``receive``, chunked bodies included;
* **streaming responses** - ``StreamingResponse`` writes chunk by chunk under
  the credit window;
* **errors** - ``HTTPException`` produces a JSON 4xx/5xx without breaking the
  connection.
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, PlainTextResponse, StreamingResponse
from pydantic import BaseModel


class Item(BaseModel):
    name: str
    quantity: int = 1


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[dict]:
    # Startup: runs before the worker reports READY.
    state = {"started": True, "pid": os.getpid()}
    print(f"[fastapi] startup (pid={state['pid']})", flush=True)
    try:
        yield state
    finally:
        # Shutdown: runs when the worker drains.
        print("[fastapi] shutdown", flush=True)


app = FastAPI(lifespan=lifespan)


@app.get("/")
async def index(request: Request) -> PlainTextResponse:
    started = getattr(request.state, "started", None)
    return PlainTextResponse(
        f"fastapi on keel (pid={os.getpid()}, lifespan_started={started})"
    )


@app.get("/items/{item_id}")
async def read_item(item_id: int, q: str | None = None) -> dict:
    return {"item_id": item_id, "q": q, "type": type(item_id).__name__}


@app.post("/items")
async def create_item(item: Item) -> JSONResponse:
    return JSONResponse({"created": item.model_dump(), "pid": os.getpid()}, status_code=201)


@app.post("/echo")
async def echo(request: Request) -> PlainTextResponse:
    """Raw body, read through the ASGI ``receive`` channel."""
    body = await request.body()
    return PlainTextResponse(body)


@app.get("/stream")
async def stream() -> StreamingResponse:
    async def generate() -> AsyncIterator[bytes]:
        for index in range(8):
            yield f"chunk-{index}\n".encode()

    return StreamingResponse(generate(), media_type="text/plain")


@app.get("/headers")
async def headers(request: Request) -> dict:
    return {
        "x_test": request.headers.get("x-test", ""),
        "root_path": request.scope.get("root_path", ""),
        "path": request.scope.get("path", ""),
    }


@app.get("/boom")
async def boom() -> None:
    raise HTTPException(status_code=500, detail="deliberate")
