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

后端推送到 `main` 后，`.github/workflows/deploy.yml` 会在 VM 重建后端容器并执行 `alembic upgrade head`。数据迁移 `a62bd70e913f` 将 10 套数据分析与数据工程题写入 `karat_question_sets`，无需先访问备考大厅。相同 `slug` 的记录会跳过插入，已有场次和自定义题目不受影响。回退迁移时保留题目，避免破坏历史场次引用。

这批题的发布版本在 `app/services/karat/seed_data_v1/`。迁移和应用共用这一份数据。后续新增题包请单独建版本。访问 `/api_v1/karat/options` 或创建场次时，应用仍会补齐缺失的内置套题。

| 新增套题 | Junior | Mid-Level | Senior |
| --- | --- | --- | --- |
| SQL | 咖啡店小票、配送时效 | 实验转化、库存流水 | 订阅区间 |
| Python | 客户问卷、回款对账 | 冷链监测、商品变更 | 套餐历史归因 |

在原有两套数据题的环境中，迁移后有 12 套已验证的内置数据题。SQL 和 Python 各 6 套。以下查询可核对结果，不计入 AI 生成的套题。

```sql
SELECT blueprint_json -> 'supported_languages' ->> 0 AS language, level, COUNT(*) AS sets
FROM karat_question_sets
WHERE domain = 'data' AND is_seeded AND verification_status = 'verified' AND deleted_at IS NULL
GROUP BY 1, 2 ORDER BY 1, 2;
```

每种语言应有 Junior 2 套、Mid-Level 3 套、Senior 1 套。开发环境可用以下命令在 Piston 沙箱验证数据、QA 和 ML 题包的参考答案及排错代码。

```bash
python scripts/verify_debug_variants.py --pack extended --check-ref
```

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
