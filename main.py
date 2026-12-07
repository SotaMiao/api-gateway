
import os
import json
import hmac
import logging
from contextlib import asynccontextmanager

import httpx
import uvicorn
from dotenv import load_dotenv
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse

# ============================================================
# 1. 配置
# ============================================================

load_dotenv()

LOCAL_HOST = os.getenv("LOCAL_HOST", "127.0.0.1")
LOCAL_PORT = int(os.getenv("LOCAL_PORT", "8321"))

CLIENT_API_KEY = os.environ["CLIENT_API_KEY"]

UPSTREAM_URL = os.getenv(
    "UPSTREAM_URL", "http://127.0.0.1:15444"
).rstrip("/")
UPSTREAM_API_KEY = os.getenv("UPSTREAM_API_KEY", "EMPTY")

PUBLIC_MODEL_NAME = os.getenv(
    "PUBLIC_MODEL_NAME", "Qwen3.8-27B"
)
UPSTREAM_MODEL_NAME = os.getenv(
    "UPSTREAM_MODEL_NAME", PUBLIC_MODEL_NAME
)
UPSTREAM_URL_ASR = os.getenv("UPSTREAM_URL_ASR", "http://127.0.0.1:11444").rstrip("/")
UPSTREAM_API_KEY_ASR = os.getenv("UPSTREAM_API_KEY_ASR", "EMPTY")
PUBLIC_NAME_ASR = os.getenv("PUBLIC_NAME_ASR", "qwen-asr")
UPSTREAM_NAME_ASR = os.getenv("UPSTREAM_NAME_ASR", "qwen")
UPSTREAM_URL_RAGFLOW = os.getenv("UPSTREAM_URL_RAGFLOW", "http://127.0.0.1:9385").rstrip("/")

MAX_BODY_SIZE = int(os.getenv("MAX_BODY_SIZE", "1048576"))
MAX_UPLOAD_SIZE = int(os.getenv("MAX_UPLOAD_SIZE", "104857600"))
UPSTREAM_TIMEOUT = float(os.getenv("UPSTREAM_TIMEOUT", "600"))

if (
    not CLIENT_API_KEY.startswith("sk-")
    or len(CLIENT_API_KEY) < 32
    or CLIENT_API_KEY == "sk-replace-with-your-random-key"
):
    raise RuntimeError("Please configure a strong CLIENT_API_KEY")

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("llm-gateway")


# ============================================================
# 2. HTTP 客户端生命周期
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    timeout = httpx.Timeout(
        connect=10.0,
        read=UPSTREAM_TIMEOUT,
        write=30.0,
        pool=10.0,
    )

    async with httpx.AsyncClient(
        timeout=timeout,
        trust_env=False,
    ) as client:
        app.state.http = client
        logger.info("Gateway started")
        yield
        logger.info("Gateway stopped")


app = FastAPI(
    title="OpenAI Compatible API Gateway",
    version="1.0.0",
    lifespan=lifespan,
    docs_url=None,
    redoc_url=None,
    openapi_url=None,
)


# ============================================================
# 3. API Key 鉴权
# ============================================================

def authenticate(request: Request):
    authorization = request.headers.get("authorization", "")
    scheme, separator, token = authorization.partition(" ")

    if (
        not separator
        or scheme.lower() != "bearer"
        or not hmac.compare_digest(token, CLIENT_API_KEY)
    ):
        raise HTTPException(
            status_code=401,
            detail={
                "error": {
                    "message": "Invalid API Key",
                    "type": "authentication_error",
                }
            },
            headers={"WWW-Authenticate": "Bearer"},
        )


# ============================================================
# 4. 健康检查
# ============================================================

@app.get("/health")
async def health():
    return {
        "status": "ok",
        "service": "llm-gateway",
    }


# ============================================================
# 5. 模型列表
# ============================================================

@app.get("/v1/models")
async def list_models(request: Request):
    authenticate(request)

    return {
        "object": "list",
        "data": [
            {
                "id": PUBLIC_MODEL_NAME,
                "object": "model",
                "owned_by": "gateway",
            },
            {
                "id": PUBLIC_NAME_ASR,
                "object": "model",
                "owned_by": "gateway",
            },
        ],
    }


@app.get("/v1/models/{model_id}")
async def get_model(model_id: str, request: Request):
    authenticate(request)

    if model_id not in (PUBLIC_MODEL_NAME, PUBLIC_NAME_ASR):
        raise HTTPException(404, "Model not found")

    return {
        "id": model_id,
        "object": "model",
        "owned_by": "gateway",
    }


# ============================================================
# 6. 请求体读取与验证
# ============================================================

async def read_body(request: Request, limit: int):
    content_length = request.headers.get("content-length")

    if content_length:
        try:
            size = int(content_length)
        except ValueError:
            raise HTTPException(400, "Invalid Content-Length")

        if size < 0:
            raise HTTPException(400, "Invalid Content-Length")
        if size > limit:
            raise HTTPException(413, "Request too large")

    chunks = []
    total_size = 0

    async for chunk in request.stream():
        total_size += len(chunk)

        if total_size > limit:
            raise HTTPException(413, "Request too large")

        chunks.append(chunk)

    return b"".join(chunks)


async def read_payload(request: Request):
    body = await read_body(request, max(MAX_BODY_SIZE, MAX_UPLOAD_SIZE))
    try:
        payload = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        raise HTTPException(400, "Invalid JSON")

    if not isinstance(payload, dict):
        raise HTTPException(400, "Expected JSON object")

    public_model = payload.get("model")
    if public_model not in (PUBLIC_MODEL_NAME, PUBLIC_NAME_ASR):
        raise HTTPException(
            400,
            f"Unsupported model: {payload.get('model')}",
        )

    if not isinstance(payload.get("stream", False), bool):
        raise HTTPException(400, "Invalid stream value")

    if public_model == PUBLIC_NAME_ASR:
        upstream_url, upstream_model = UPSTREAM_URL_ASR, UPSTREAM_NAME_ASR
        limit = MAX_UPLOAD_SIZE
    else:
        upstream_url, upstream_model = UPSTREAM_URL, UPSTREAM_MODEL_NAME
        limit = MAX_BODY_SIZE
    if len(body) > limit:
        raise HTTPException(413, "Request too large")

    # 对外模型名 -> 所选上游的真实模型名。
    payload["model"] = upstream_model
    return payload, public_model, upstream_url


# ============================================================
# 7. SSE 流式响应模型名称映射
# ============================================================

def rewrite_sse_event(event: bytes, public_model: str) -> bytes:
    """
    处理一个完整 SSE 事件。
    将 data JSON 中的 model 字段替换成对外模型名称。
    保留 [DONE]、event、id 等其他字段。
    """
    normalized = event.replace(b"\r\n", b"\n").replace(b"\r", b"\n")
    output_lines = []

    for line in normalized.split(b"\n"):
        if not line.startswith(b"data:"):
            output_lines.append(line)
            continue

        raw = line[5:].strip()

        if raw == b"[DONE]" or not raw:
            output_lines.append(line)
            continue

        try:
            data = json.loads(raw)

            if isinstance(data, dict) and "model" in data:
                data["model"] = public_model
                encoded = json.dumps(
                    data,
                    ensure_ascii=False,
                    separators=(",", ":"),
                ).encode("utf-8")

                output_lines.append(b"data: " + encoded)
            else:
                output_lines.append(line)

        except (ValueError, UnicodeDecodeError):
            output_lines.append(line)

    return b"\n".join(output_lines) + b"\n\n"


async def stream_upstream(response: httpx.Response, public_model: str):
    """
    增量读取上游 SSE。
    支持事件被拆分到多个网络数据块的情况。
    """
    buffer = bytearray()

    try:
        async for chunk in response.aiter_bytes():
            buffer.extend(chunk)

            while True:
                # SSE 事件通常使用两个换行符分隔
                normalized = bytes(buffer).replace(
                    b"\r\n", b"\n"
                ).replace(b"\r", b"\n")

                separator = normalized.find(b"\n\n")

                if separator < 0:
                    if len(buffer) > MAX_BODY_SIZE:
                        raise ValueError("SSE event too large")
                    break

                event = normalized[:separator]
                remaining = normalized[separator + 2:]
                buffer = bytearray(remaining)

                if event:
                    yield rewrite_sse_event(event, public_model)

        # 处理最后没有双换行符的事件
        if buffer.strip():
            yield rewrite_sse_event(bytes(buffer).strip(), public_model)

    except (httpx.HTTPError, ValueError) as exc:
        logger.warning("Upstream stream interrupted: %s", type(exc).__name__)
        # HTTP 响应已经开始，无法再修改状态码
    finally:
        await response.aclose()


# ============================================================
# 8. Chat Completions
# ============================================================

@app.post("/v1/chat/completions")
async def chat_completions(request: Request):
    # 先鉴权，再读取请求体
    authenticate(request)

    payload, public_model, upstream_url = await read_payload(request)
    upstream_api_key = (
        UPSTREAM_API_KEY_ASR if public_model == PUBLIC_NAME_ASR else UPSTREAM_API_KEY
    )
    streaming = payload.get("stream", False)

    client = request.app.state.http

    upstream_request = client.build_request(
        method="POST",
        url=f"{upstream_url}/v1/chat/completions",
        json=payload,
        headers={
            "Authorization": f"Bearer {upstream_api_key}",
            "Content-Type": "application/json",
        },
    )

    try:
        response = await client.send(
            upstream_request,
            stream=True,
        )

    except httpx.TimeoutException:
        logger.warning("Upstream timeout")
        return JSONResponse(
            status_code=504,
            content={"error": {"message": "Upstream timeout"}},
        )

    except httpx.RequestError:
        logger.exception("Upstream connection failed")
        return JSONResponse(
            status_code=502,
            content={"error": {"message": "Upstream unavailable"}},
        )

    # 上游返回错误
    if response.status_code >= 400:
        try:
            error_body = await response.aread()
        except httpx.HTTPError:
            error_body = b""
        finally:
            await response.aclose()

        logger.warning(
            "Upstream returned HTTP %s",
            response.status_code,
        )

        return JSONResponse(
            status_code=response.status_code,
            content={
                "error": {
                    "message": "Upstream request failed",
                    "upstream_status": response.status_code,
                    "detail": error_body.decode(
                        "utf-8", errors="replace"
                    )[:2000],
                }
            },
        )

    # 流式响应
    if streaming:
        return StreamingResponse(
            stream_upstream(response, public_model),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
            },
        )

    # 非流式响应
    try:
        body = await response.aread()
        result = json.loads(body)

        if not isinstance(result, dict):
            raise ValueError("Expected JSON object")

        # 内部模型名 -> 对外模型名
        if "model" in result:
            result["model"] = public_model

        return JSONResponse(
            status_code=response.status_code,
            content=result,
        )

    except (ValueError, httpx.HTTPError):
        logger.exception("Invalid upstream response")
        return JSONResponse(
            status_code=502,
            content={
                "error": {
                    "message": "Invalid upstream response"
                }
            },
        )

    finally:
        await response.aclose()


# ============================================================
# 9. RAGFlow 转发（置于网关专用路由之后）
# ============================================================

HOP_HEADERS = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailer", "transfer-encoding", "upgrade",
}


def proxy_headers(headers):
    excluded = HOP_HEADERS | {
        item.strip().lower()
        for item in headers.get("connection", "").split(",")
    }
    items = headers.multi_items() if isinstance(headers, httpx.Headers) else headers.items()
    return [
        (key, value) for key, value in items
        if key.lower() not in excluded | {"host", "content-length"}
    ]


async def forward_response(client, upstream_request):
    try:
        response = await client.send(upstream_request, stream=True)
    except httpx.TimeoutException:
        raise HTTPException(504, "Upstream timeout")
    except httpx.RequestError:
        raise HTTPException(502, "Upstream unavailable")

    async def chunks():
        try:
            async for chunk in response.aiter_raw():
                yield chunk
        except httpx.HTTPError as exc:
            logger.warning("Upstream stream interrupted: %s", type(exc).__name__)
        finally:
            await response.aclose()

    result = StreamingResponse(chunks(), status_code=response.status_code)
    # 保留重复的 Set-Cookie 等响应头；原样转发字节以兼容压缩和流式响应。
    result.raw_headers = [
        (key.encode("latin-1"), value.encode("latin-1"))
        for key, value in proxy_headers(response.headers)
    ]
    return result


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"])
async def ragflow_proxy(request: Request, path: str = ""):
    # RAGFlow 按配置不进行网关鉴权，也不注入 LLM/ASR 密钥。
    body = await read_body(request, MAX_UPLOAD_SIZE)
    raw_path = request.scope["raw_path"] or b"/"
    url = httpx.URL(UPSTREAM_URL_RAGFLOW + "/").copy_with(
        raw_path=raw_path
    ).copy_with(query=request.scope.get("query_string") or None)
    client = request.app.state.http
    upstream_request = client.build_request(
        request.method, url, content=body,
        headers=proxy_headers(request.headers),
    )
    return await forward_response(client, upstream_request)


# ============================================================
# 10. 启动入口
# ============================================================

if __name__ == "__main__":
    uvicorn.run(
        app,
        host=LOCAL_HOST,
        port=LOCAL_PORT,
        log_level="info",
        access_log=True,
    )

