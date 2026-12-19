# Karat 全英文模拟面试模块部署与运维指南

## 1. 启动自建多语言 Docker 代码执行沙箱

沙箱镜像（`sandbox/Dockerfile`）内置 **Python 3.11、Node.js、TypeScript (tsx)、Java (OpenJDK)、Go**，完整兼容 Piston v2 API，不依赖 `ghcr.io` 或 GitHub Releases 在线装包，一条命令即可在本地和生产 VM 秒级构建启动：

```bash
cd shl-solver-backend
docker compose -f docker-compose.karat.yml up -d --build piston
```

验证在线状态与已内置运行时：

```bash
curl http://127.0.0.1:2000/api/v2/runtimes
```

> 安全说明：`docker-compose.karat.yml` 使用非 root 用户（UID 10001）、`cap_drop: ALL`、`no-new-privileges`、`pids_limit: 128`、`mem_limit: 1g`，且仅绑定 `127.0.0.1:2000`（生产环境也可仅挂在内网 Docker Network 中，通过 `KARAT_PISTON_BASE_URL=http://piston:2000` 访问，切勿对公网暴露 2000 端口）。

## 2. 数据库迁移

```bash
python -m alembic upgrade head
```

首次请求 `/api_v1/karat/options` 或创建场次时，系统会自动幂等初始化内置的 6 套前/后端种子题单（3 套后端 + 3 套前端，覆盖 Junior/Mid/Senior）。

## 3. 环境变量配置（`.env`）

以下变量均已提供默认值，可按需覆盖：

```env
# Piston 代码沙箱地址（Docker 同网段部署时设为 http://piston:2000）
KARAT_PISTON_BASE_URL=http://127.0.0.1:2000
KARAT_PISTON_TIMEOUT_SECONDS=15.0

# 语音识别（STT）：openai_whisper（默认 gpt-4o-transcribe）| gemini_audio | faster_whisper
KARAT_STT_PROVIDER=openai_whisper
KARAT_STT_MODEL=gpt-4o-transcribe
KARAT_FASTER_WHISPER_URL=http://127.0.0.1:8001

# 语音合成（TTS）：openai_tts（默认 gpt-4o-mini-tts）| edge_tts | none
KARAT_TTS_PROVIDER=openai_tts
KARAT_TTS_MODEL=gpt-4o-mini-tts

# 内部备考默认不扣除钱包积分（仍自动记录 token_record 与 PostHog 用量）
KARAT_BILLING_ENABLED=false
```

如未来希望完全离线零成本运行 STT，可启用可选的 Docker `faster-whisper` 容器：

```bash
docker compose -f docker-compose.karat.yml --profile stt up -d
# 并将 .env 中设为 KARAT_STT_PROVIDER=faster_whisper
```

## 4. 验证接口健康状态

- `GET /api_v1/karat/sandbox/health`：确认 Piston 连通性与已安装的语言运行时列表。
- 前端访问 `/karat` 进入备考大厅，点击“测试麦克风”确认拾音，即可开始全英文模拟考试。
