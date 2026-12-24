"""Karat mock interview model & exam configuration aligned with SHL model routing."""
from dataclasses import dataclass
from typing import Literal

from app.core.shl_models import DEFAULT_SHL_MODEL, SHL_MODELS, get_shl_model_config


DEFAULT_KARAT_INTERVIEWER_MODEL = "gpt-6.1-terra"
DEFAULT_KARAT_EVALUATOR_MODEL = "gpt-6.2-sol"
DEFAULT_KARAT_GENERATOR_MODEL = "gpt-6.2-sol"

# Beta cost-control switch: only allow XPC GPT models for new Karat sessions/generation.
# Set to False once credit billing is enabled to re-open Gemini models in Karat.
KARAT_BETA_GPT_ONLY = True

KaratDomain = Literal["backend", "frontend", "data", "devops", "qa", "ml_ai"]
KaratLevel = Literal["junior", "mid", "senior"]
KaratTemplateType = Literal[
    "coding_1",
    "coding_2",
    "coding_3",
    "standard_60",
    "coding_50",
    "sprint_30",
]
DEFAULT_KARAT_TEMPLATE: KaratTemplateType = "coding_1"
KaratInterviewLanguage = Literal["en", "zh"]
KaratMode = Literal["practice", "exam"]
KaratCodingStyle = Literal["greenfield", "debug_modify"]
KaratCodingStylePreference = Literal["random", "greenfield", "debug_modify"]
KaratAccent = Literal["us", "uk", "in", "au"]
KaratSpeechRate = Literal["slow", "normal", "fast"]
KaratLanguage = Literal["python", "javascript", "typescript", "java", "go", "sql"]


@dataclass(frozen=True)
class KaratTemplateConfig:
    key: KaratTemplateType
    label: str
    max_coding_parts: int
    duration_seconds: int
    discussion_minutes: int
    coding_minutes: int
    has_discussion: bool
    description: str


# Active templates exposed in the Lobby ("代码题数量": 1~3 道，默认 1 道)
KARAT_TEMPLATES: dict[str, KaratTemplateConfig] = {
    "coding_1": KaratTemplateConfig(
        key="coding_1",
        label="1 道代码题（默认 · 45 分钟）",
        max_coding_parts=1,
        duration_seconds=2700,
        discussion_minutes=15,
        coding_minutes=30,
        has_discussion=True,
        description="贴近真实单题 Karat 节奏：约 15 分钟跨题池混抽 3 道技术问答 + 从本套题 Part 1/2/3 与双代码题型中交叉随机抽 1 道（单套题 6 种组合不重样）。",
    ),
    "coding_2": KaratTemplateConfig(
        key="coding_2",
        label="2 道递进代码题（55 分钟）",
        max_coding_parts=2,
        duration_seconds=3300,
        discussion_minutes=15,
        coding_minutes=40,
        has_discussion=True,
        description="进阶模拟：约 15 分钟跨题池混抽 3 道技术问答 + 从 Part 1/2/3 中随机组合 2 道递进编程题，兼顾广度与深度。",
    ),
    "coding_3": KaratTemplateConfig(
        key="coding_3",
        label="3 道递进代码题（60 分钟）",
        max_coding_parts=3,
        duration_seconds=3600,
        discussion_minutes=15,
        coding_minutes=45,
        has_discussion=True,
        description="高强度拉满模拟：约 15 分钟跨题池混抽 3 道技术问答 + Part 1 → Part 2 → Part 3 全三阶段递进实操编码。",
    ),
}

# Backwards-compatible legacy templates for existing historical sessions in DB
LEGACY_KARAT_TEMPLATES: dict[str, KaratTemplateConfig] = {
    "standard_60": KaratTemplateConfig(
        key="standard_60",
        label="标准全真 60 分钟（3 道递进代码题）",
        max_coding_parts=3,
        duration_seconds=3600,
        discussion_minutes=15,
        coding_minutes=45,
        has_discussion=True,
        description="兼容历史 60 分钟模板：15 分钟技术问答 + 3 阶段递进编程。",
    ),
    "coding_50": KaratTemplateConfig(
        key="coding_50",
        label="纯编程 50 分钟（3 道递进代码题）",
        max_coding_parts=3,
        duration_seconds=3000,
        discussion_minutes=0,
        coding_minutes=47,
        has_discussion=False,
        description="兼容历史纯编程模板：跳过技术问答，直接进入 3 阶段递进实操编码。",
    ),
    "sprint_30": KaratTemplateConfig(
        key="sprint_30",
        label="快速演练 30 分钟（2 道代码题）",
        max_coding_parts=2,
        duration_seconds=1800,
        discussion_minutes=8,
        coding_minutes=20,
        has_discussion=True,
        description="兼容历史 30 分钟快速模板：8 分钟技术问答 + 前 2 个编码子问。",
    ),
}


def get_karat_template(template_type: str | None) -> KaratTemplateConfig | None:
    if not template_type:
        return KARAT_TEMPLATES[DEFAULT_KARAT_TEMPLATE]
    return KARAT_TEMPLATES.get(template_type) or LEGACY_KARAT_TEMPLATES.get(template_type)

KARAT_DOMAINS = [
    {
        "key": "backend",
        "label": "后端工程 / Backend SWE",
        "subtitle": "系统设计问答 + 递进算法与高并发工程编码",
        "default_language": "python",
        "languages": ["python", "javascript", "typescript", "java", "go"],
    },
    {
        "key": "frontend",
        "label": "前端工程 / Frontend",
        "subtitle": "浏览器/React 原理问答 + 异步并发/状态机/DOM 树实操",
        "default_language": "javascript",
        "languages": ["javascript", "typescript"],
    },
    {
        "key": "data",
        "label": "数据分析 & 数据工程 / Data",
        "subtitle": "数仓/指标/A/B 问答 + 真实 SQL 查询实战与 Python ETL 管道",
        "default_language": "sql",
        "languages": ["sql", "python"],
    },
    {
        "key": "devops",
        "label": "DevOps / SRE / 云运维",
        "subtitle": "生产故障排查问答 + 日志告警收敛、K8s 滚动发布与容量调度",
        "default_language": "python",
        "languages": ["python", "javascript", "typescript", "go"],
    },
    {
        "key": "qa",
        "label": "测试开发 / QA & SDET",
        "subtitle": "测试策略/契约测试问答 + JSON 契约校验、Flaky 归因与发布门禁",
        "default_language": "python",
        "languages": ["python", "javascript", "typescript"],
    },
    {
        "key": "ml_ai",
        "label": "AI / 算法工程 / ML & LLM",
        "subtitle": "RAG/推理优化/指标问答 + 向量 Top-K 检索、切块与特征漂移监控",
        "default_language": "python",
        "languages": ["python"],
    },
]

KARAT_LANGUAGES_BY_DOMAIN = {track["key"]: track["languages"] for track in KARAT_DOMAINS}

KARAT_LEVELS = [
    {"key": "junior", "label": "Junior (0-2 年)"},
    {"key": "mid", "label": "Mid-Level (2-5 年)"},
    {"key": "senior", "label": "Senior (5+ 年)"},
]

KARAT_ACCENTS: dict[str, dict[str, str]] = {
    "us": {"label": "美式英语 (US)", "edge_voice": "en-US-AndrewNeural", "zh_edge_voice": "zh-CN-YunxiNeural", "openai_voice": "alloy"},
    "uk": {"label": "英式英语 (UK)", "edge_voice": "en-GB-RyanNeural", "zh_edge_voice": "zh-CN-YunjianNeural", "openai_voice": "echo"},
    "in": {"label": "印度英语 (IN - 真实 Karat 常见)", "edge_voice": "en-IN-PrabhatNeural", "zh_edge_voice": "zh-CN-YunyangNeural", "openai_voice": "onyx"},
    "au": {"label": "澳式英语 (AU)", "edge_voice": "en-AU-WilliamNeural", "zh_edge_voice": "zh-CN-XiaoxiaoNeural", "openai_voice": "nova"},
}

KARAT_INTERVIEW_LANGUAGES = [
    {
        "key": "en",
        "label": "全英文模拟（真实 Karat 标准）",
        "subtitle": "全英文语音对话 + 原生长英文题干，对标真实海外 Karat 面试",
    },
    {
        "key": "zh",
        "label": "全中文模拟（新手流程熟悉 / 调试）",
        "subtitle": "全中文语音问答 + 中文题干，先跑通 60 分钟 Karat 节奏再进阶英文版",
    },
]

KARAT_CODING_STYLES = [
    {
        "key": "random",
        "label": "随机抽签（贴近真实盲抽）",
        "short_label": "随机抽签",
        "subtitle": "开考时 50/50 随机抽取「从零实现」或「已有代码排错改造」，真实还原 Karat 盲抽考场",
    },
    {
        "key": "greenfield",
        "label": "从零递进实现（Greenfield）",
        "short_label": "从零实现",
        "subtitle": "空白模板起步，从 0 到 1 递进实现 Part 1 → Part 2 → Part 3",
    },
    {
        "key": "debug_modify",
        "label": "已有代码排错与改造（Debug & Modify）",
        "short_label": "排错与改造",
        "subtitle": "编辑器预置含缺陷的遗留业务代码，考察读码理解、跑测排错与增量改造",
    },
]

KARAT_SPEECH_RATES: dict[str, dict[str, str | float]] = {
    "slow": {"label": "偏慢 (0.88x，适合热身)", "edge_rate": "-12%", "openai_speed": 0.9},
    "normal": {"label": "标准 (1.0x)", "edge_rate": "+0%", "openai_speed": 1.0},
    "fast": {"label": "偏快 (1.12x，贴近高压考场)", "edge_rate": "+12%", "openai_speed": 1.12},
}

KARAT_RECOMMENDATION_TIERS = [
    "Fast Track",
    "Invite to Next Round",
    "Requires Further Review",
    "Do Not Pursue",
]


KARAT_GPT_MODELS: list[dict[str, str]] = [
    {"key": "gpt-6.1-terra", "name": "GPT-6.1 Terra", "tag": "GPT"},
    {"key": "gpt-5.6-sol", "name": "GPT-5.6 Sol", "tag": "GPT"},
    {"key": "gpt-6.1-sol", "name": "GPT-6.1 Sol", "tag": "GPT"},
    {"key": "gpt-6.2-sol", "name": "GPT-6.2 Sol", "tag": "GPT"},
    {"key": "gpt-6.3-astra", "name": "GPT-6.3 Astra", "tag": "GPT"},
]
KARAT_GPT_MODEL_KEYS: set[str] = {m["key"] for m in KARAT_GPT_MODELS}


def resolve_karat_model_key(requested_key: str | None, fallback: str) -> str:
    """Resolve model key using Karat GPT registry + shared Gemini SHL_MODELS registry."""
    if not requested_key:
        return fallback
    if requested_key in KARAT_GPT_MODEL_KEYS:
        return requested_key
    if requested_key in SHL_MODELS:
        if KARAT_BETA_GPT_ONLY:
            raise ValueError("内测阶段暂仅开放 GPT 系列模型，其他模型将在后续开放")
        return requested_key
    raise ValueError(f"Unsupported Karat model: {requested_key}")


def get_karat_model_provider(model_key: str) -> Literal["gemini", "openai"]:
    if model_key in KARAT_GPT_MODEL_KEYS:
        return "openai"
    return get_shl_model_config(model_key).provider
