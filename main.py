import json
import logging
import math
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from http.cookiejar import CookieJar, DefaultCookiePolicy

import httpx
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import StreamingResponse

load_dotenv(interpolate=False)

LOCAL_HOST = os.getenv("LOCAL_HOST", "127.0.0.1")
LOCAL_PORT = int(os.getenv("LOCAL_PORT", "8321"))
MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", "1048576"))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "600"))

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("llm-gateway")

HOP_HEADERS = {
    b"connection", b"keep-alive", b"proxy-authenticate", b"proxy-authorization",
    b"proxy-connection", b"te", b"trailer", b"transfer-encoding", b"upgrade",
}


@dataclass(frozen=True)
class Upstream:
    url: httpx.URL
    api_key: str
    max_body_size: int


def is_bearer_token(value):
    return isinstance(value, str) and bool(value) and all("!" <= char <= "~" for char in value)


def load_upstreams() -> dict[str, Upstream]:
    try:
        entries = json.loads(os.getenv("UPSTREAMS", "[]"))
    except ValueError:
        raise RuntimeError("UPSTREAMS must be a valid JSON array") from None
    if not isinstance(entries, list):
        raise RuntimeError("UPSTREAMS must be a JSON array")
    if MAX_BODY_SIZE <= 0:
        raise RuntimeError("MAX_BODY_SIZE must be a positive integer")
    if not math.isfinite(UPSTREAM_TIMEOUT) or UPSTREAM_TIMEOUT <= 0:
        raise RuntimeError("UPSTREAM_TIMEOUT must be a positive number")

    upstreams = {}
    for index, entry in enumerate(entries, start=1):
        location = f"UPSTREAMS entry {index}"
        if not isinstance(entry, dict):
            raise RuntimeError(f"{location} must be an object")

        client_key = entry.get("API_KEY")
        if not is_bearer_token(client_key):
            raise RuntimeError(f"{location} requires a nonempty ASCII API_KEY without whitespace")
        if client_key in upstreams:
            raise RuntimeError(f"{location} has a duplicate API_KEY")

        upstream_key = entry.get("UPSTREAM_API_KEY")
        if upstream_key != "" and not is_bearer_token(upstream_key):
            raise RuntimeError(f"{location} requires UPSTREAM_API_KEY (use an empty string if unused)")

        origin = entry.get("UPSTREAM_URL")
        if not isinstance(origin, str):
            raise RuntimeError(f"{location} requires an HTTP or HTTPS UPSTREAM_URL")
        try:
            url = httpx.URL(origin)
        except (ValueError, httpx.InvalidURL):
            raise RuntimeError(f"{location} has an invalid UPSTREAM_URL") from None
        if (
            url.scheme not in {"http", "https"}
            or not url.host
            or url.userinfo
            or url.raw_path != b"/"
            or "?" in origin
            or "#" in origin
            or (url.port is not None and not 1 <= url.port <= 65535)
        ):
            raise RuntimeError(f"{location} requires an HTTP or HTTPS origin for UPSTREAM_URL")

        limit = entry.get("MAX_BODY_SIZE", MAX_BODY_SIZE)
        if type(limit) is not int or limit <= 0:
            raise RuntimeError(f"{location} MAX_BODY_SIZE must be a positive integer")

        upstreams[client_key] = Upstream(url, upstream_key, limit)

    return upstreams


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.upstreams = load_upstreams()
    timeout = httpx.Timeout(connect=10.0, read=UPSTREAM_TIMEOUT, write=30.0, pool=10.0)

    # Each caller owns its cookies. The shared HTTP client only manages connections.
    cookie_jar = CookieJar(policy=DefaultCookiePolicy(allowed_domains=()))
    async with httpx.AsyncClient(
        timeout=timeout,
        trust_env=False,
        cookies=cookie_jar,
    ) as client:
        app.state.http = client
        logger.info("Gateway started with %d upstreams", len(app.state.upstreams))
        yield


app = FastAPI(
    title="HTTP API Gateway",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


def select_upstream(request: Request) -> Upstream:
    authorization = request.headers.getlist("authorization")
    if len(authorization) == 1:
        scheme, _, token = authorization[0].partition(" ")
        if scheme.lower() == "bearer":
            upstream = request.app.state.upstreams.get(token.strip())
            if upstream is not None:
                return upstream

    raise HTTPException(
        status_code=401,
        detail={"error": {"message": "Invalid API Key", "type": "authentication_error"}},
        headers={"WWW-Authenticate": "Bearer"},
    )


async def read_body(request: Request, limit: int) -> bytes:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            size = int(content_length)
        except ValueError:
            raise HTTPException(400, "Invalid Content-Length") from None
        if size < 0:
            raise HTTPException(400, "Invalid Content-Length")
        if size > limit:
            raise HTTPException(413, "Request too large")

    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > limit:
            raise HTTPException(413, "Request too large")
        body.extend(chunk)

    return bytes(body)


def proxy_headers(headers, excluded=frozenset()):
    connection_options = {
        option.strip().lower()
        for key, value in headers
        if key.lower() == b"connection"
        for option in value.split(b",")
    }
    excluded = HOP_HEADERS | connection_options | excluded
    return [(key, value) for key, value in headers if key.lower() not in excluded]


class ProxyURL(httpx.URL):
    def __init__(self, origin: httpx.URL, target: bytes):
        super().__init__(origin)
        self.target = target

    @property
    def raw_path(self) -> bytes:
        # HTTPX normalizes dot segments when given a path. The transport can
        # send the original request target directly.
        return self.target


async def proxy(scope, receive, send):
    if scope["type"] != "http":
        await app.router.not_found(scope, receive, send)
        return

    request = Request(scope, receive)
    upstream = select_upstream(request)
    body = await read_body(request, upstream.max_body_size)
    target = scope["raw_path"] or b"/"
    if scope["query_string"]:
        target += b"?" + scope["query_string"]

    headers = proxy_headers(
        request.headers.raw, {b"host", b"content-length", b"authorization"},
    )
    if upstream.api_key:
        headers.append((b"authorization", b"Bearer " + upstream.api_key.encode("ascii")))

    upstream_request = httpx.Request(
        request.method, upstream.url, content=body, headers=headers,
    )
    upstream_request.url = ProxyURL(upstream.url, target)
    upstream_request.method = request.method

    try:
        response = await request.app.state.http.send(upstream_request, stream=True)
    except httpx.TimeoutException:
        raise HTTPException(504, "Upstream timeout") from None
    except httpx.RequestError:
        raise HTTPException(502, "Upstream unavailable") from None

    try:
        result = StreamingResponse(response.aiter_raw(), status_code=response.status_code)
        result.raw_headers = [
            (key.lower(), value) for key, value in proxy_headers(response.headers.raw)
        ]
        await result(scope, receive, send)
    finally:
        await response.aclose()


app.router.default = proxy


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=LOCAL_HOST,
        port=LOCAL_PORT,
        log_level="info",
        access_log=True,
    )
