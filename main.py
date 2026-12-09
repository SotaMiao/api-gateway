import asyncio
import base64
import json
import logging
import math
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from http.cookiejar import CookieJar, DefaultCookiePolicy
from pathlib import Path
from typing import Optional
from uuid import uuid4

import httpx
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

load_dotenv(interpolate=False)

LOCAL_HOST = os.getenv("LOCAL_HOST", "127.0.0.1")
LOCAL_PORT = int(os.getenv("LOCAL_PORT", "8321"))
MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", "1048576"))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "600"))
MODEL_DISCOVERY_TIMEOUT = 5.0
FORWARD_LOG = Path(__file__).resolve().with_name("forwarding.log")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("llm-gateway")

HOP_HEADERS = {
    b"connection", b"keep-alive", b"proxy-authenticate", b"proxy-authorization",
    b"proxy-connection", b"te", b"trailer", b"transfer-encoding", b"upgrade",
}
SENSITIVE_HEADERS = {
    b"authorization", b"proxy-authorization", b"cookie", b"set-cookie",
    b"api-key", b"x-api-key", b"x-goog-api-key",
}


def log_headers(headers):
    return [
        (key.decode("latin-1"), "[REDACTED]" if key.lower() in SENSITIVE_HEADERS else value.decode("latin-1"))
        for key, value in headers
    ]


def log_body(body: bytes):
    try:
        return {"encoding": "utf-8", "data": body.decode("utf-8")}
    except UnicodeDecodeError:
        return {"encoding": "base64", "data": base64.b64encode(body).decode("ascii")}


def append_forward_log(request_id: str, event: str, **fields):
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "request_id": request_id,
        "event": event,
        **fields,
    }
    try:
        fd = os.open(FORWARD_LOG, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a", encoding="utf-8") as log:
            log.write(json.dumps(record, ensure_ascii=False) + "\n")
    except OSError:
        logger.exception("Could not write forwarding log for request %s", request_id)


@dataclass(frozen=True)
class Upstream:
    url: httpx.URL
    api_key: str
    max_body_size: int
    system_messages_first: bool = False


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

        system_messages_first = entry.get("SYSTEM_MESSAGES_FIRST", False)
        if not isinstance(system_messages_first, bool):
            raise RuntimeError(f"{location} SYSTEM_MESSAGES_FIRST must be a JSON boolean")

        upstreams[client_key] = Upstream(url, upstream_key, limit, system_messages_first)

    return upstreams


async def discover_models(client: httpx.AsyncClient, upstream: Upstream, index: int):
    headers = {"Authorization": f"Bearer {upstream.api_key}"} if upstream.api_key else {}
    try:
        response = await asyncio.wait_for(
            client.get(upstream.url.copy_with(path="/v1/models"), headers=headers),
            timeout=MODEL_DISCOVERY_TIMEOUT,
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or payload.get("object", "list") != "list":
            raise ValueError
        models = payload.get("data")
        if not isinstance(models, list) or any(
            not isinstance(model, dict)
            or not isinstance(model.get("id"), str)
            or not model["id"].strip()
            for model in models
        ):
            raise ValueError
        return models
    except httpx.HTTPStatusError as exc:
        logger.warning("UPSTREAMS entry %d /v1/models returned HTTP %d", index, exc.response.status_code)
    except (asyncio.TimeoutError, httpx.TimeoutException):
        logger.warning("UPSTREAMS entry %d /v1/models timed out", index)
    except httpx.HTTPError as exc:
        logger.warning("UPSTREAMS entry %d /v1/models failed (%s)", index, type(exc).__name__)
    except (ValueError, RecursionError):
        logger.warning("UPSTREAMS entry %d returned an invalid model list", index)
    return []


async def load_model_routes(client: httpx.AsyncClient, upstreams: list[Upstream]):
    discovered = await asyncio.gather(*(
        discover_models(client, upstream, index)
        for index, upstream in enumerate(upstreams, start=1)
    ))
    routes = {}
    models = []
    for index, (upstream, upstream_models) in enumerate(zip(upstreams, discovered), start=1):
        for model in upstream_models:
            model_id = model["id"]
            if model_id in routes:
                logger.warning("UPSTREAMS entry %d skipped duplicate model ID %r", index, model_id)
                continue
            routes[model_id] = upstream
            created = model.get("created")
            owned_by = model.get("owned_by")
            models.append({
                "id": model_id,
                "object": "model",
                "created": created if type(created) is int else 0,
                "owned_by": owned_by if isinstance(owned_by, str) else "unknown",
            })
    return routes, models


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.upstreams = load_upstreams()
    universal_key = os.getenv("UNIVERSAL_API_KEY", "")
    if universal_key and (not is_bearer_token(universal_key) or universal_key in app.state.upstreams):
        raise RuntimeError("UNIVERSAL_API_KEY must be a unique ASCII API key without whitespace")
    app.state.universal_key = universal_key or None
    timeout = httpx.Timeout(connect=10.0, read=UPSTREAM_TIMEOUT, write=30.0, pool=10.0)

    # Each caller owns its cookies. The shared HTTP client only manages connections.
    cookie_jar = CookieJar(policy=DefaultCookiePolicy(allowed_domains=()))
    async with httpx.AsyncClient(
        timeout=timeout,
        trust_env=False,
        cookies=cookie_jar,
    ) as client:
        app.state.http = client
        if universal_key:
            routes, models = await load_model_routes(client, list(app.state.upstreams.values()))
            app.state.model_routes = routes
            app.state.models = models
            app.state.model_body_limit = max(
                (upstream.max_body_size for upstream in routes.values()), default=MAX_BODY_SIZE,
            )
            logger.info("Universal API key can route %d models", len(routes))
        logger.info("Gateway started with %d upstreams", len(app.state.upstreams))
        yield


app = FastAPI(
    title="HTTP API Gateway",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


def bearer_token(request: Request) -> Optional[str]:
    authorization = request.headers.getlist("authorization")
    if len(authorization) == 1:
        scheme, _, token = authorization[0].partition(" ")
        if scheme.lower() == "bearer":
            return token.strip()
    return None


def model_error(status_code: int, message: str, code: str) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={"error": {"message": message, "type": "invalid_request_error", "code": code}},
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


def merge_system_messages(body: bytes, payload: Optional[dict]) -> bytes:
    try:
        if payload is None:
            payload = json.loads(body)
        messages = payload.get("messages") if isinstance(payload, dict) else None
        if not isinstance(messages, list) or any(not isinstance(message, dict) for message in messages):
            return body

        system_messages = [message for message in messages if message.get("role") == "system"]
        if not system_messages or (len(system_messages) == 1 and messages[0] is system_messages[0]):
            return body
        first = system_messages[0]
        if len(system_messages) > 1:
            contents = [message.get("content") for message in system_messages]
            if all(isinstance(content, str) for content in contents):
                merged = "\n\n".join(contents)
            else:
                merged = []
                for index, content in enumerate(contents):
                    if isinstance(content, str):
                        content = [{"type": "text", "text": content}]
                    if not isinstance(content, list) or any(
                        not isinstance(part, dict)
                        or part.get("type") != "text"
                        or not isinstance(part.get("text"), str)
                        for part in content
                    ):
                        return body
                    if index:
                        merged.append({"type": "text", "text": "\n\n"})
                    merged.extend(content)
            first = {**first, "content": merged}

        remaining = [message for message in messages if message.get("role") != "system"]
        return json.dumps(
            {**payload, "messages": [first, *remaining]},
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (ValueError, RecursionError):
        return body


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
    state = request.app.state
    token = bearer_token(request)
    payload = None
    if token and token == state.universal_key:
        if request.method == "GET" and scope["path"] == "/v1/models":
            await JSONResponse({"object": "list", "data": state.models})(scope, receive, send)
            return
        if request.method != "POST" or scope["path"] != "/v1/chat/completions":
            await model_error(404, "Unsupported API endpoint", "not_found")(scope, receive, send)
            return

        body = await read_body(request, state.model_body_limit)
        try:
            payload = json.loads(body)
            model = payload.get("model") if isinstance(payload, dict) else None
        except (ValueError, RecursionError):
            await model_error(400, "Invalid JSON request body", "invalid_json")(scope, receive, send)
            return
        if not isinstance(model, str) or not model.strip():
            await model_error(400, "A nonempty model is required", "invalid_model")(scope, receive, send)
            return
        upstream = state.model_routes.get(model)
        if upstream is None:
            await model_error(404, "Model not found", "model_not_found")(scope, receive, send)
            return
        if len(body) > upstream.max_body_size:
            raise HTTPException(413, "Request too large")
    else:
        upstream = state.upstreams.get(token)
        if upstream is None:
            raise HTTPException(
                status_code=401,
                detail={"error": {"message": "Invalid API Key", "type": "authentication_error"}},
                headers={"WWW-Authenticate": "Bearer"},
            )
        body = await read_body(request, upstream.max_body_size)

    if (
        upstream.system_messages_first
        and request.headers.get("content-encoding", "identity").lower() == "identity"
    ):
        body = merge_system_messages(body, payload)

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

    request_id = uuid4().hex
    append_forward_log(
        request_id, "request",
        method=upstream_request.method,
        upstream=str(upstream.url),
        target=target.decode("latin-1"),
        headers=log_headers(upstream_request.headers.raw),
        body=log_body(body),
    )

    try:
        response = await state.http.send(upstream_request, stream=True)
    except httpx.TimeoutException as exc:
        append_forward_log(request_id, "error", status_code=504, error=type(exc).__name__)
        raise HTTPException(504, "Upstream timeout") from None
    except httpx.RequestError as exc:
        append_forward_log(request_id, "error", status_code=502, error=type(exc).__name__)
        raise HTTPException(502, "Upstream unavailable") from None

    complete = False

    async def stream_response():
        nonlocal complete
        async for chunk in response.aiter_raw():
            append_forward_log(request_id, "response_chunk", body=log_body(chunk))
            yield chunk
        complete = True

    try:
        result = StreamingResponse(stream_response(), status_code=response.status_code)
        result.raw_headers = [(key.lower(), value) for key, value in proxy_headers(response.headers.raw)]
        append_forward_log(
            request_id, "response",
            status_code=result.status_code, headers=log_headers(result.raw_headers),
        )
        await result(scope, receive, send)
    finally:
        try:
            await response.aclose()
        finally:
            append_forward_log(request_id, "response_end", complete=complete)


app.router.default = proxy


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=LOCAL_HOST,
        port=LOCAL_PORT,
        log_level="info",
        access_log=True,
    )
