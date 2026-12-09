# HTTP API 网关

网关根据客户端的 `Authorization: Bearer <API_KEY>` 选择上游服务。使用通用密钥时，网关根据 OpenAI 聊天请求中的 `model` 选择上游。网关按配置设置上游请求的 `Authorization` 头，保留请求方法、路径和查询参数，并转发上游的状态码、响应头和流式响应。请求体默认原样转发，可按上游配置将所有 `system` 消息合并为开头的一条。

[快速开始](#快速开始) · [配置](#配置) · [调用示例](#调用示例) · [SSH 反向转发](#ssh-反向转发)

```mermaid
flowchart LR
    client[客户端] -->|网关密钥| gateway[HTTP API 网关]
    gateway -->|按密钥选择上游| upstream[上游服务]
    upstream -->|普通或流式响应| gateway
    gateway -->|转发响应| client
```

## 快速开始

在项目目录下复制配置模板，然后编辑 `.env`，填写上游地址和密钥。

```bash
cp .env.example .env
```

配置完成后运行启动脚本。

```bash
./start.sh
```

首次运行会创建并激活 `.venv`，安装依赖后启动网关。已有 `.venv` 时，脚本会激活它并直接启动网关。

> [!NOTE]
> 网关默认监听 `127.0.0.1:8321`。真实密钥保存在本地 `.env`。

### 手动启动

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python main.py
```

## 配置


| 环境变量           | 程序默认值         | 用途                           |
| -------------------- | -------------------- | -------------------------------- |
| `LOCAL_HOST`       | `127.0.0.1`        | 网关监听地址。                 |
| `LOCAL_PORT`       | `8321`             | 网关监听端口。                 |
| `MAX_BODY_SIZE`    | `1048576`（1 MiB） | 请求体大小上限，单位为字节。   |
| `UPSTREAM_TIMEOUT` | `600`              | 读取上游响应的超时，单位为秒。 |
| `UPSTREAMS`        | `[]`               | 上游服务列表，使用 JSON 数组。 |
| `UNIVERSAL_API_KEY` | 空                 | 可选的 OpenAI 通用密钥，必须与各上游的 `API_KEY` 不同。留空时关闭通用路由。 |

`UPSTREAMS` 中的每个对象对应一个上游服务。修改 `.env` 后重启网关以应用配置。


| 字段               | 是否必填 | 用途                                                                                        |
| -------------------- | ---------- | --------------------------------------------------------------------------------------------- |
| `NAME`             | 否       | 用于识别配置项的服务名称。                                                                  |
| `API_KEY`          | 是       | 客户端用此密钥选择上游。每个上游的密钥必须唯一。                                            |
| `UPSTREAM_URL`     | 是       | 上游服务地址，只需填协议、主机和可选端口，例如 `https://api.example.com`。                  |
| `UPSTREAM_API_KEY` | 是       | 网关用此密钥向上游发送 `Authorization: Bearer <UPSTREAM_API_KEY>`。填 `""` 时省略此请求头。 |
| `MAX_BODY_SIZE`    | 否       | 指定该上游的请求体大小上限，单位为字节，须为正整数。省略时沿用全局设置，超限返回 `413`。    |
| `SYSTEM_MESSAGES_FIRST` | 否 | 使用 JSON 布尔值 `true` 或 `false`，默认 `false`。启用时将所有 `system` 消息合并为 `messages` 数组开头的一条。 |

开关对指定上游密钥和通用密钥均生效。开启后，网关检查未压缩的 JSON 请求体中顶层的 `messages` 数组。例如，`system → user → system → assistant → user` 会调整为 `system → user → assistant → user`。合并时按原顺序拼接 `system` 内容，各段之间插入空行。支持字符串和文本内容块，且保留第一条 `system` 的其他字段。其余消息的内容与顺序保持原样。关闭开关或无需调整时，请求体按原始字节转发。

下面是一条 `.env` 示例。地址和密钥均为占位值。

```dotenv
UPSTREAMS='[{"NAME":"Example API","API_KEY":"replace-with-gateway-key","UPSTREAM_URL":"https://api.example.com","UPSTREAM_API_KEY":"replace-with-upstream-key","SYSTEM_MESSAGES_FIRST":true}]'
```

## 转发日志

网关将每次向上游发送的请求及转发的响应追加到项目目录下的 `forwarding.log`。每行是一条 JSON 记录，使用 `request_id` 将请求、响应状态和响应正文分块关联起来。日志记录实际转发的请求体和响应正文，能按 UTF-8 解码的部分以文本保存，其余以 Base64 保存。响应中途断开时，已记录的分块仍会保留，`response_end` 中的 `complete` 为 `false`。

认证和 Cookie 头的值会脱敏。日志仍包含查询参数和完整正文，请按其中的数据敏感程度管理文件。`.gitignore` 已忽略所有 `.log` 文件。

## 调用示例

### 使用 OpenAI 通用密钥

在网关的 `.env` 中设置 `UNIVERSAL_API_KEY`，然后重启。网关在启动时用各上游的 `UPSTREAM_API_KEY` 并行请求 `GET /v1/models`。每个上游探测最多等待 5 秒，失败时记录日志并跳过该上游。模型 ID 重复时，使用 `UPSTREAMS` 中最靠前且返回该模型的上游。重启网关会重新发现模型。

在客户端将 Base URL 设为 `http://127.0.0.1:8321/v1`，API key 设为通用密钥。先从 `GET /v1/models` 获取模型 ID，再用 `POST /v1/chat/completions` 调用所选模型。

```bash
curl -H "Authorization: Bearer ${UNIVERSAL_API_KEY}" \
  'http://127.0.0.1:8321/v1/models'

curl -H "Authorization: Bearer ${UNIVERSAL_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"model":"replace-with-model-id","messages":[{"role":"user","content":"你好"}]}' \
  'http://127.0.0.1:8321/v1/chat/completions'
```

通用密钥的模型列表来自上游声明。聊天调用是否可用，由选中的上游决定。请求未知模型时，网关返回 `404` 和 `model_not_found`。

### 使用指定上游的密钥

将 `GATEWAY_API_KEY` 设为所选上游配置中的 `API_KEY`，并使用该上游支持的路径和参数。

```bash
curl -H "Authorization: Bearer ${GATEWAY_API_KEY}" \
  'http://127.0.0.1:8321/v1/models'
```

例如，上游地址为 `https://api.example.com` 时，此请求转发到 `https://api.example.com/v1/models`。`/health` 等路径也由所选上游处理。缺少有效的网关密钥时，网关返回 `401`。

```bash
autossh -M 0 -N -R 8000:127.0.0.1:8321 user@ssh.example.com
```
