---
name: 本项目文件夹说明
author: 张恒苗
time: 2026.11.24
---

本项目是LLM后端API鉴权使用，通过鉴权key来获得本地大模型的运行
监听端口：127.0.0.1:8321
转发端口：127.0.0.1:15444

本项目是配合
```bash
autossh -M 0 -N -R 8000:127.0.0.1:8321 ShouEr
```
来使用的，目的是将ShouEr的8443端口接收https请求，并转发到本地的8000，通过 ssh 反向代理传送到本机8321进行鉴

网关现支持以下接口（本地地址为 `http://127.0.0.1:8321`）：

| 服务 | 网关路径 | 上游 | 网关鉴权 |
| --- | --- | --- | --- |
| LLM | `/v1/chat/completions` | `127.0.0.1:15444` | `Bearer CLIENT_API_KEY` |
| ASR | `/v1/chat/completions` | `127.0.0.1:11444` | 同一个 `CLIENT_API_KEY` |
| RAGFlow | `/...` | `127.0.0.1:9386/...` | 不校验、不注入密钥 |

LLM 使用 `.env` 的 `UPSTREAM_API_KEY`，ASR 使用独立的 `UPSTREAM_API_KEY_ASR`（默认 `EMPTY`）访问上游；两者对外仍共用 `CLIENT_API_KEY`。`/v1/models` 返回两者的对外模型名称。
LLM 和 ASR 的 Base URL 均为 `http://127.0.0.1:8321/v1`，完整接口为 `/v1/chat/completions`。
网关按 JSON 请求体的 `model` 分流：`Qwen3.8-27B` 转发到 LLM，`qwen-asr` 转发到 ASR，并映射为各自的上游模型名。
ASR 使用上游支持的聊天格式音频输入，`messages` 等字段原样保留；流式与非流式响应中的模型名均映射回请求使用的对外名称。

RAGFlow 的入口为 `http://127.0.0.1:8321`，无需 `/ragflow` 前缀。例如 `/api/v1/datasets` 原样转发至 `http://127.0.0.1:9386/api/v1/datasets`。
除网关的 `/health`、`/v1/models`、`/v1/models/{model_id}` 和 `POST /v1/chat/completions` 外，其他 HTTP 路径均转发至 RAGFlow，包括根路径 `/`。
保留请求方法、查询参数、请求体、Cookie 和上游响应，支持 HTTP 流式响应；不添加网关密钥校验，也不注入 LLM/ASR 密钥。上游自身的鉴权仍由上游处理。
原 `/v1/audio/transcriptions` 专用接口已移除，ASR 请使用统一的聊天接口。

`MAX_BODY_SIZE` 限制 LLM JSON 请求（默认 1 MiB），`MAX_UPLOAD_SIZE` 限制 ASR JSON（包括 Base64 音频）和 RAGFlow 请求体（默认 100 MiB）。修改后需重启网关。

运行本地模拟上游测试：

```bash
.venv/bin/python -m unittest discover -s tests -v
```
