"""Additional DevOps / SRE / Cloud Infrastructure Karat bilingual (EN + ZH) seed question sets.

Exports:
    DEVOPS_EXTRA_SEED_SETS: list[dict]
        8 high-fidelity progressive Karat interview blueprints (1 junior, 4 mid, 3 senior),
        each with 2 bilingual technical discussion questions and 3 progressive coding parts
        supporting Python, JavaScript, and TypeScript.
"""
from __future__ import annotations

DEVOPS_EXTRA_SEED_SETS: list[dict] = [
    # =========================================================================
    # DEVOPS 1 (Junior): Multi-Environment Config Merger, Secret Redactor & Diff Auditor
    # =========================================================================
    {
        "slug": "devops-env-config-junior",
        "title": "Multi-Environment Config Merger, Secret Redactor & Diff Auditor",
        "domain": "devops",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Multi-Environment Config Merger, Secret Redactor & Diff Auditor",
            "title_zh": "多环境配置合并、敏感密钥脱敏与变更审计",
            "domain": "devops",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a layered multi-environment config loader with placeholder interpolation, recursive secret redaction for CI logs, and a redacted structured config diff auditor.",
            "summary_zh": "实现多层级环境配置合并与环境变量占位符解析、面向 CI 日志的敏感密钥递归脱敏，以及脱敏后的结构化配置变更审计工具。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "12-Factor Config Management & Immutable Releases",
                    "topic_zh": "12-Factor 配置管理与不可变发布制品",
                    "prompt_en": "A team currently builds separate Docker images for dev, staging, and prod by baking environment-specific JSON config files directly into each image. What operational and reliability problems does this cause, and how would you redesign it following 12-Factor principles and immutable releases?",
                    "prompt_zh": "某团队目前为 dev、staging 和 prod 分别构建不同的 Docker 镜像，将各环境的 JSON 配置文件直接打进镜像里。这会引发哪些运维与稳定性风险？如何按照 12-Factor 原则与不可变发布理念进行重构？",
                    "key_points": [
                        "Build once, promote the exact same immutable artifact digest (SHA256) across dev -> staging -> prod so tested bytes match deployed bytes",
                        "Externalize environment-specific configuration via environment variables, mounted ConfigMaps/Secrets, or runtime config services",
                        "Version configuration independently from code to enable fast rollbacks and clear audit trails",
                        "Validate required config keys at application startup (fail-fast) rather than crashing lazily mid-request",
                    ],
                    "follow_ups": [
                        "If a bad config change breaks production while the container image is unchanged, how do you roll back safely without triggering a full code rebuild?",
                        "Why should sensitive credentials be mounted as in-memory tmpfs files or fetched via CSI drivers instead of plain env vars in some security-sensitive setups?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Preventing Secret Leakage in CI/CD Logs & Git Repositories",
                    "topic_zh": "防止 CI/CD 日志与代码仓库泄露敏感密钥",
                    "prompt_en": "During a failed deployment, a junior engineer added `env` and `cat config.json` to a GitHub Actions debug step, exposing a production database password and third-party API token in CI logs. What immediate incident steps and long-term guardrails should you put in place?",
                    "prompt_zh": "一次发布失败排查时，工程师在 GitHub Actions 调试步骤中执行了 `env` 和 `cat config.json`，导致生产数据库密码和第三方 API Token 暴露在 CI 日志中。你会采取哪些应急响应与长期防线？",
                    "key_points": [
                        "Immediate response: rotate/revoke exposed credentials first (treating them as permanently compromised), purge CI logs, and inspect access audit logs for unauthorized use",
                        "Preventive controls: use CI secret masking, structured log redactors, and secret-scanning pre-commit / push-protection hooks (e.g., gitleaks, GitHub Secret Scanning)",
                        "Eliminate long-lived static secrets via OIDC workload identity federation and short-lived dynamic credentials (e.g., Vault)",
                        "Restrict production secret access to protected deployment environments with required reviewers",
                    ],
                    "follow_ups": [
                        "Why is deleting a CI log or force-pushing Git history never sufficient after a secret has been printed or committed?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Layered Config Merge & Placeholder Resolution",
                    "title_zh": "Part 1：多层级配置覆盖合并与环境变量占位符解析",
                    "prompt_markdown_en": """### Background
Your deployment pipeline loads application configuration in layers—such as `base -> env -> local`—and then injects runtime secrets and endpoints through `${VAR_NAME}` environment variable placeholders.

### Problem Statement
Write `merge_and_resolve_config(layers, env_vars)` (JS/TS: `mergeAndResolveConfig(layers, envVars)`):
1. **Layered deep merge**: Merge the dictionaries in `layers` from first to last (later layers take precedence):
   - If both the accumulated value and the incoming value for a key are plain objects/dicts, **recursively deep-merge** them.
   - Otherwise (scalars, lists, `null`/`None`, or mismatched types such as dict vs list), the later layer's value **completely replaces** the earlier value.
2. **Placeholder resolution**: After merging all layers, recursively traverse all string values (inside dicts and lists at any depth) and replace every `${VAR_NAME}` placeholder (where `VAR_NAME` matches `[A-Za-z0-9_]+`):
   - If `VAR_NAME` exists in `env_vars`, substitute `env_vars[VAR_NAME]`.
   - If `VAR_NAME` is **not** in `env_vars`, leave `${VAR_NAME}` unchanged in the string AND record `VAR_NAME` in `missing_vars`.
3. Return `{"config": resolved_config, "missing_vars": sorted_unique_missing_vars}`.

### Constraints & Notes
- Placeholders in earlier layers that are overridden by later layers must **NOT** be reported in `missing_vars`.
- `missing_vars` must be deduplicated and sorted alphabetically.
- If `layers` is empty, return `{"config": {}, "missing_vars": []}`.
- Do not mutate input dictionaries or lists.

### Example
```text
layers = [
  {"db": {"host": "${DB_HOST}", "port": 5432, "password": "${DB_PASS}"}, "tags": ["base"]},
  {"db": {"host": "db.staging.internal"}, "tags": ["staging", "${REGION}"]}
]
env_vars = {"REGION": "us-west-2"}

Output:
{
  "config": {
    "db": {"host": "db.staging.internal", "port": 5432, "password": "${DB_PASS}"},
    "tags": ["staging", "us-west-2"]
  },
  "missing_vars": ["DB_PASS"]
}
```""",
                    "prompt_markdown_zh": """### 背景
你的发布流水线按层级加载应用配置（例如 `base -> env -> local`），随后通过 `${VAR_NAME}` 占位符注入运行时环境变量与密钥。

### 题目要求
实现 `merge_and_resolve_config(layers, env_vars)`（JS/TS 为 `mergeAndResolveConfig(layers, envVars)`）：
1. **多层级深度合并**：按顺序从前到后合并 `layers` 中的配置字典（后一层覆盖前一层）：
   - 若某键的旧值与新值均为普通字典/对象，则**递归深度合并**。
   - 其他情况（标量、列表、`None`/`null` 或类型不一致如字典与列表冲突），后一层的值**整体替换**前一层。
2. **占位符解析**：在所有层级合并完成后，递归遍历配置中任意深度的所有字符串（包括字典和列表中的字符串），匹配所有 `${VAR_NAME}`（其中 `VAR_NAME` 仅含 `[A-Za-z0-9_]+`）：
   - 若 `VAR_NAME` 存在于 `env_vars`，用 `env_vars[VAR_NAME]` 替换。
   - 若不存在，保留原字符串中的 `${VAR_NAME}` 不变，并将 `VAR_NAME` 记入 `missing_vars`。
3. 返回 `{"config": resolved_config, "missing_vars": sorted_unique_missing_vars}`。

### 约束与说明
- 若前一层中的占位符被后一层覆盖，**不得**将其报告在 `missing_vars` 中。
- `missing_vars` 必须去重并按字母序升序排列。
- 若 `layers` 为空，返回 `{"config": {}, "missing_vars": []}`。
- 不应原地修改输入数据。

### 示例
```text
layers = [
  {"db": {"host": "${DB_HOST}", "port": 5432, "password": "${DB_PASS}"}, "tags": ["base"]},
  {"db": {"host": "db.staging.internal"}, "tags": ["staging", "${REGION}"]}
]
env_vars = {"REGION": "us-west-2"}

输出:
{
  "config": {
    "db": {"host": "db.staging.internal", "port": 5432, "password": "${DB_PASS}"},
    "tags": ["staging", "us-west-2"]
  },
  "missing_vars": ["DB_PASS"]
}
```""",
                    "glossary_en": {
                        "deep merge": "Recursively combining nested key-value maps instead of overwriting the entire parent object.",
                        "placeholder interpolation": "Replacing template tokens such as `${VAR}` with runtime environment values.",
                        "override precedence": "Order in which later configuration layers supersede earlier defaults.",
                    },
                    "glossary_zh": {
                        "深度合并": "对嵌套字典逐层递归合并键，而不是直接覆盖整个父对象。",
                        "占位符插值": "将配置字符串中的 `${VAR}` 模板标记替换为运行时环境变量值。",
                        "覆盖优先级": "后加载的配置层覆盖先加载默认层的顺序规则。",
                    },
                    "reading_traps": [
                        "Resolve placeholders AFTER merging all layers so overridden base placeholders do not trigger false missing_vars",
                        "Lists are replaced wholesale by later layers, NOT concatenated, yet string elements inside lists must still be resolved",
                        "A single string can contain multiple placeholders (e.g., postgres://${USER}:${PASS}@${HOST})",
                    ],
                    "entry_function": {
                        "python": "merge_and_resolve_config",
                        "javascript": "mergeAndResolveConfig",
                        "typescript": "mergeAndResolveConfig",
                    },
                    "starter_code": {
                        "python": """def merge_and_resolve_config(layers: list[dict], env_vars: dict[str, str]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function mergeAndResolveConfig(layers, envVars) {
  // Write your solution here
}
""",
                        "typescript": """function mergeAndResolveConfig(
  layers: Record<string, any>[],
  envVars: Record<string, string>
): { config: Record<string, any>; missing_vars: string[] } {
  return { config: {}, missing_vars: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """import copy
import re

_VAR_RE = re.compile(r"\\$\\{([A-Za-z0-9_]+)\\}")


def merge_and_resolve_config(layers: list[dict], env_vars: dict[str, str]) -> dict:
    def deep_merge(base: dict, override: dict) -> dict:
        out = copy.deepcopy(base)
        for k, v in override.items():
            if k in out and isinstance(out[k], dict) and isinstance(v, dict):
                out[k] = deep_merge(out[k], v)
            else:
                out[k] = copy.deepcopy(v)
        return out

    merged: dict = {}
    for layer in layers:
        merged = deep_merge(merged, layer)

    missing: set[str] = set()

    def resolve(val):
        if isinstance(val, dict):
            return {k: resolve(v) for k, v in val.items()}
        if isinstance(val, list):
            return [resolve(item) for item in val]
        if isinstance(val, str):
            def repl(match: re.Match) -> str:
                name = match.group(1)
                if name in env_vars:
                    return str(env_vars[name])
                missing.add(name)
                return match.group(0)
            return _VAR_RE.sub(repl, val)
        return val

    resolved = resolve(merged)
    return {"config": resolved, "missing_vars": sorted(missing)}
""",
                        "javascript": """function mergeAndResolveConfig(layers, envVars) {
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const deepClone = (v) => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));

  const deepMerge = (base, override) => {
    const out = deepClone(base);
    for (const [k, v] of Object.entries(override)) {
      if (isPlainObj(out[k]) && isPlainObj(v)) {
        out[k] = deepMerge(out[k], v);
      } else {
        out[k] = deepClone(v);
      }
    }
    return out;
  };

  let merged = {};
  for (const layer of layers) {
    merged = deepMerge(merged, layer);
  }

  const missing = new Set();
  const varRe = /\\$\\{([A-Za-z0-9_]+)\\}/g;

  const resolve = (val) => {
    if (Array.isArray(val)) return val.map(resolve);
    if (isPlainObj(val)) {
      const res = {};
      for (const [k, v] of Object.entries(val)) {
        res[k] = resolve(v);
      }
      return res;
    }
    if (typeof val === "string") {
      return val.replace(varRe, (full, name) => {
        if (Object.prototype.hasOwnProperty.call(envVars, name)) {
          return String(envVars[name]);
        }
        missing.add(name);
        return full;
      });
    }
    return val;
  };

  return { config: resolve(merged), missing_vars: [...missing].sort() };
}
""",
                        "typescript": """function mergeAndResolveConfig(
  layers: Record<string, any>[],
  envVars: Record<string, string>
): { config: Record<string, any>; missing_vars: string[] } {
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const deepClone = (v: any): any => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));

  const deepMerge = (base: Record<string, any>, override: Record<string, any>): Record<string, any> => {
    const out = deepClone(base);
    for (const [k, v] of Object.entries(override)) {
      if (isPlainObj(out[k]) && isPlainObj(v)) {
        out[k] = deepMerge(out[k], v);
      } else {
        out[k] = deepClone(v);
      }
    }
    return out;
  };

  let merged: Record<string, any> = {};
  for (const layer of layers) {
    merged = deepMerge(merged, layer);
  }

  const missing = new Set<string>();
  const varRe = /\\$\\{([A-Za-z0-9_]+)\\}/g;

  const resolve = (val: any): any => {
    if (Array.isArray(val)) return val.map(resolve);
    if (isPlainObj(val)) {
      const res: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        res[k] = resolve(v);
      }
      return res;
    }
    if (typeof val === "string") {
      return val.replace(varRe, (full: string, name: string) => {
        if (Object.prototype.hasOwnProperty.call(envVars, name)) {
          return String(envVars[name]);
        }
        missing.add(name);
        return full;
      });
    }
    return val;
  };

  return { config: resolve(merged), missing_vars: [...missing].sort() };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "three_layer_merge_and_multi_placeholder",
                            "args": [
                                [
                                    {"db": {"url": "postgres://${DB_USER}:${DB_PASS}@${DB_HOST}:5432", "pool": 5}, "tags": ["base"]},
                                    {"db": {"pool": 20}, "tags": ["staging", "${REGION}"]},
                                    {"debug": False},
                                ],
                                {"DB_USER": "app", "DB_HOST": "db.internal", "REGION": "us-east-1"},
                            ],
                            "expected": {
                                "config": {
                                    "db": {"url": "postgres://app:${DB_PASS}@db.internal:5432", "pool": 20},
                                    "tags": ["staging", "us-east-1"],
                                    "debug": False,
                                },
                                "missing_vars": ["DB_PASS"],
                            },
                        },
                        {
                            "name": "overridden_placeholder_not_reported_missing",
                            "args": [
                                [
                                    {"db": {"host": "${UNUSED_BASE_HOST}", "port": 5432}},
                                    {"db": {"host": "localhost"}},
                                ],
                                {},
                            ],
                            "expected": {
                                "config": {"db": {"host": "localhost", "port": 5432}},
                                "missing_vars": [],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_layers_and_nested_list_objects",
                            "args": [
                                [
                                    {"endpoints": [{"url": "https://${HOST_B}/v1"}, {"url": "https://${HOST_A}/${HOST_B}"}]},
                                ],
                                {},
                            ],
                            "expected": {
                                "config": {"endpoints": [{"url": "https://${HOST_B}/v1"}, {"url": "https://${HOST_A}/${HOST_B}"}]},
                                "missing_vars": ["HOST_A", "HOST_B"],
                            },
                        },
                        {
                            "name": "type_conflict_dict_replaced_by_scalar_and_empty_layers",
                            "args": [
                                [
                                    {"cache": {"host": "${REDIS_HOST}", "ttl": 60}, "feature": "off"},
                                    {"cache": "disabled", "feature": {"enabled": True, "owner": "${OWNER}"}},
                                ],
                                {"OWNER": "sre"},
                            ],
                            "expected": {
                                "config": {"cache": "disabled", "feature": {"enabled": True, "owner": "sre"}},
                                "missing_vars": [],
                            },
                        },
                        {
                            "name": "empty_layers_returns_empty_result",
                            "args": [[], {"ANY": "1"}],
                            "expected": {"config": {}, "missing_vars": []},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Implement deep-merge first: only recurse when BOTH existing and incoming values for a key are plain dicts.",
                        "Run placeholder substitution in a second recursive pass over the merged tree (handling dicts, lists, and strings).",
                        "Use regex `\\$\\{([A-Za-z0-9_]+)\\}` and collect unresolved variable names in a Set before sorting.",
                    ],
                    "hint_ladder_zh": [
                        "先实现深度合并：仅当旧值与新值均为普通字典时递归合并，其余情况直接覆盖。",
                        "合并完成后再做一次递归遍历，处理字典、列表与字符串中的占位符。",
                        "使用正则 `\\$\\{([A-Za-z0-9_]+)\\}` 替换已存在变量，并将缺失变量名存入集合后排序输出。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Recursive Secret Redactor for Safe CI Logging",
                    "title_zh": "Part 2：面向 CI 日志安全输出的递归密钥脱敏器",
                    "prompt_markdown_en": """### Problem Statement
Before printing the merged configuration to CI/CD build logs, you must scrub all sensitive values.

Write `redact_secrets(config)` (JS/TS: `redactSecrets(config)`) that returns a **new** redacted copy of `config`:
- A dictionary key is considered **sensitive** if its lowercase name contains **any** of these substrings:
  `"password"`, `"secret"`, `"token"`, `"api_key"`.
- For any sensitive key, replace its **entire value** with `"[REDACTED]"` (regardless of whether the original value was a string, number, boolean, list, or nested dict).
- For non-sensitive keys, keep scalar values unchanged and recursively redact nested dicts and lists (including dicts inside lists or nested lists).
- Do **not** mutate the original `config`.

### Constraints & Notes
- Substring matching is case-insensitive: e.g., `"DB_PASSWORD"`, `"clientSecret"`, `"auth_token_ttl"`, and `"stripeApi_key"` all match and become `"[REDACTED]"`.
- Keys that do not contain any of the 4 keywords (e.g., `"host"`, `"port"`, `"username"`) are preserved.

### Example
```text
config = {
  "db": {"host": "db.internal", "DB_PASSWORD": "s3cr3t"},
  "webhooks": [{"url": "https://a.io", "signingSecret": "whsec_123"}],
  "secrets": {"jwt": "abc"}
}

Output:
{
  "db": {"host": "db.internal", "DB_PASSWORD": "[REDACTED]"},
  "webhooks": [{"url": "https://a.io", "signingSecret": "[REDACTED]"}],
  "secrets": "[REDACTED]"
}
```""",
                    "prompt_markdown_zh": """### 题目要求
在将合并后的配置打印到 CI/CD 构建日志前，必须对所有敏感字段执行脱敏处理。

实现 `redact_secrets(config)`（JS/TS 为 `redactSecrets(config)`），返回脱敏后的**新配置副本**：
- 若字典键名转为小写后**包含**以下任一子串，则判定为敏感键：
  `"password"`、`"secret"`、`"token"`、`"api_key"`。
- 对于敏感键，将其**整个值**替换为 `"[REDACTED]"`（无论原值是字符串、数字、布尔值、列表还是嵌套字典）。
- 对于非敏感键，保留标量原值，并对嵌套字典与列表（含列表内的字典或嵌套列表）继续递归脱敏。
- **不得**原地修改原始输入 `config`。

### 约束与说明
- 子串匹配不区分大小写，例如 `"DB_PASSWORD"`、`"clientSecret"`、`"auth_token_ttl"`、`"stripeApi_key"` 均需替换为 `"[REDACTED]"`。
- 不包含上述 4 个关键词的键（如 `"host"`、`"port"`、`"username"`）保持不变。

### 示例
```text
config = {
  "db": {"host": "db.internal", "DB_PASSWORD": "s3cr3t"},
  "webhooks": [{"url": "https://a.io", "signingSecret": "whsec_123"}],
  "secrets": {"jwt": "abc"}
}

输出:
{
  "db": {"host": "db.internal", "DB_PASSWORD": "[REDACTED]"},
  "webhooks": [{"url": "https://a.io", "signingSecret": "[REDACTED]"}],
  "secrets": "[REDACTED]"
}
```""",
                    "glossary_en": {
                        "secret redaction": "Replacing sensitive credential values with a safe placeholder before logging or auditing.",
                        "case-insensitive substring match": "Checking whether a keyword appears anywhere inside a lowercased key name.",
                    },
                    "glossary_zh": {
                        "密钥脱敏": "在日志输出或审计前，将敏感凭据值替换为安全占位符的处理。",
                        "不区分大小写子串匹配": "将键名转为小写后检查是否包含目标敏感关键词。",
                    },
                    "reading_traps": [
                        "A sensitive key whose value is a nested dict (e.g. 'secrets') has its entire value replaced with '[REDACTED]'",
                        "Must recurse into lists because dicts can live inside arrays (e.g., webhooks or nested lists)",
                        "Substring matching also catches keys like 'token_ttl' or 'clientSecret'",
                    ],
                    "entry_function": {
                        "python": "redact_secrets",
                        "javascript": "redactSecrets",
                        "typescript": "redactSecrets",
                    },
                    "starter_code": {
                        "python": """def redact_secrets(config: dict) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function redactSecrets(config) {
  // Write your solution here
}
""",
                        "typescript": """function redactSecrets(config: Record<string, any>): Record<string, any> {
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """_SENSITIVE_KEYWORDS = ("password", "secret", "token", "api_key")


def redact_secrets(config: dict) -> dict:
    def is_sensitive(key: str) -> bool:
        low = key.lower()
        return any(kw in low for kw in _SENSITIVE_KEYWORDS)

    def scrub(val):
        if isinstance(val, dict):
            return {
                k: ("[REDACTED]" if is_sensitive(k) else scrub(v))
                for k, v in val.items()
            }
        if isinstance(val, list):
            return [scrub(item) for item in val]
        return val

    return scrub(config)
""",
                        "javascript": """function redactSecrets(config) {
  const keywords = ["password", "secret", "token", "api_key"];
  const isSensitive = (key) => {
    const low = key.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const scrub = (val) => {
    if (Array.isArray(val)) return val.map(scrub);
    if (val !== null && typeof val === "object") {
      const out = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : scrub(v);
      }
      return out;
    }
    return val;
  };
  return scrub(config);
}
""",
                        "typescript": """function redactSecrets(config: Record<string, any>): Record<string, any> {
  const keywords = ["password", "secret", "token", "api_key"];
  const isSensitive = (key: string): boolean => {
    const low = key.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const scrub = (val: any): any => {
    if (Array.isArray(val)) return val.map(scrub);
    if (val !== null && typeof val === "object") {
      const out: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : scrub(v);
      }
      return out;
    }
    return val;
  };
  return scrub(config);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mixed_case_keywords_and_safe_fields",
                            "args": [
                                {
                                    "db": {"host": "db.prod", "port": 5432, "DB_PASSWORD": "p1"},
                                    "auth": {"clientSecret": "s1", "access_token": "t1", "stripeApi_key": "k1", "issuer": "okta"},
                                }
                            ],
                            "expected": {
                                "db": {"host": "db.prod", "port": 5432, "DB_PASSWORD": "[REDACTED]"},
                                "auth": {
                                    "clientSecret": "[REDACTED]",
                                    "access_token": "[REDACTED]",
                                    "stripeApi_key": "[REDACTED]",
                                    "issuer": "okta",
                                },
                            },
                        },
                        {
                            "name": "list_of_objects_and_nested_secret_dict",
                            "args": [
                                {
                                    "webhooks": [{"url": "https://hook.io", "signing_secret": "wh1"}],
                                    "secrets": {"jwt": "raw_jwt", "kms": "raw_kms"},
                                    "enabled": True,
                                }
                            ],
                            "expected": {
                                "webhooks": [{"url": "https://hook.io", "signing_secret": "[REDACTED]"}],
                                "secrets": "[REDACTED]",
                                "enabled": True,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "substring_match_and_nested_lists",
                            "args": [
                                {
                                    "matrix": [[{"token_ttl": 3600, "name": "a"}]],
                                    "nullable": None,
                                    "empty": "",
                                }
                            ],
                            "expected": {
                                "matrix": [[{"token_ttl": "[REDACTED]", "name": "a"}]],
                                "nullable": None,
                                "empty": "",
                            },
                        },
                        {
                            "name": "empty_config",
                            "args": [{}],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Write a helper `is_sensitive(key)` checking whether any keyword in `('password', 'secret', 'token', 'api_key')` is a substring of `key.lower()`.",
                        "Write a recursive helper `scrub(val)` that handles dicts, lists, and scalars separately.",
                        "When a dict key is sensitive, immediately assign `'[REDACTED]'` without recursing into its value.",
                    ],
                    "hint_ladder_zh": [
                        "先写辅助函数 `is_sensitive(key)`，判断 `key.lower()` 是否包含 4 个敏感关键词之一。",
                        "再写递归函数 `scrub(val)`，分别处理字典、列表与标量。",
                        "遇到敏感键时直接将值设为 `'[REDACTED]'`，无需继续展开其内部结构。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Redacted Structured Config Diff Auditor",
                    "title_zh": "Part 3：脱敏后的结构化配置变更审计",
                    "prompt_markdown_en": """### Problem Statement
Before applying a release configuration change, your deployment gate generates a structured audit diff between `old_config` and `new_config`, while ensuring no raw secret values ever leak into the diff report.

Write `audit_config_diff(old_config, new_config)` (JS/TS: `auditConfigDiff(oldConfig, newConfig)`) returning a list of change entries sorted lexicographically by `"path"`:
- Traverse matching dict keys recursively using dot-separated paths (e.g., `"db.host"`, `"db.password"`).
- **Important**: Compare **raw (unredacted)** values to decide whether a change occurred (so rotating a password from `"p1"` to `"p2"` IS detected as `"changed"`, whereas keeping `"p1"` unchanged emits nothing!).
- Classification rules for each key `k` at path `path`:
  1. Only in `new_config`: emit `{"path": path, "type": "added", "old": None, "new": masked_new}` (do not split newly added dicts into leaf paths).
  2. Only in `old_config`: emit `{"path": path, "type": "removed", "old": masked_old, "new": None}`.
  3. In both and **both values are dicts**: recurse into their keys.
  4. In both and **not both dicts**: if raw values differ (strictly, e.g. `1` vs `True` differ), emit `{"path": path, "type": "changed", "old": masked_old, "new": masked_new}`.
- **Redaction rule** (same 4 case-insensitive keywords: `password`, `secret`, `token`, `api_key`):
  - If key `k` or **any ancestor key** along `path` is sensitive, output `"[REDACTED]"` for `"old"`/`"new"` (for the side(s) that exist).
  - Otherwise, recursively redact any sensitive keys nested inside `"old"` / `"new"` (using Part 2's redaction rule).

### Example
```text
old_config = {"db": {"host": "a", "password": "old"}, "legacy": True}
new_config = {"db": {"host": "a", "password": "new"}, "auth": {"api_key": "k1", "region": "us"}}

Output:
[
  {"path": "auth", "type": "added", "old": None, "new": {"api_key": "[REDACTED]", "region": "us"}},
  {"path": "db.password", "type": "changed", "old": "[REDACTED]", "new": "[REDACTED]"},
  {"path": "legacy", "type": "removed", "old": True, "new": None}
]
```""",
                    "prompt_markdown_zh": """### 题目要求
在应用配置变更前，发布门禁需要生成 `old_config` 与 `new_config` 的结构化审计差异报告，同时确保报告中绝不泄露任何原始密钥。

实现 `audit_config_diff(old_config, new_config)`（JS/TS 为 `auditConfigDiff(oldConfig, newConfig)`），返回按 `"path"` 字典序升序排列的变更条目列表：
- 当新旧值均为字典时，按点分路径递归比较（如 `"db.host"`、`"db.password"`）。
- **关键要求**：必须基于**脱敏前的原始值**判断是否发生变更（因此密码从 `"p1"` 轮换为 `"p2"` 必须检测为 `"changed"`；若密码未变则不应产生变更记录）。
- 路径 `path` 处键 `k` 的分类规则：
  1. 仅在 `new_config` 中存在：输出 `{"path": path, "type": "added", "old": None, "new": masked_new}`（整个新增子树作为一条记录，不继续拆分）。
  2. 仅在 `old_config` 中存在：输出 `{"path": path, "type": "removed", "old": masked_old, "new": None}`。
  3. 两侧均存在且**均为字典**：继续递归比较子键。
  4. 两侧均存在但**非同为字典**：若原始值不相等（注意严格类型区分，如 `1` 与 `True` 不相等），输出 `{"path": path, "type": "changed", "old": masked_old, "new": masked_new}`。
- **脱敏规则**（沿用 Part 2 的 4 个不区分大小写关键词：`password`、`secret`、`token`、`api_key`）：
  - 若当前键 `k` 或 `path` 中的**任意祖先键**为敏感键，则存在的一侧（或两侧）的值输出 `"[REDACTED]"`。
  - 否则，对输出的 `"old"` / `"new"` 值应用 Part 2 的递归脱敏规则（防止新增/删除的字典或列表中夹带敏感键）。

### 示例
```text
old_config = {"db": {"host": "a", "password": "old"}, "legacy": True}
new_config = {"db": {"host": "a", "password": "new"}, "auth": {"api_key": "k1", "region": "us"}}

输出:
[
  {"path": "auth", "type": "added", "old": None, "new": {"api_key": "[REDACTED]", "region": "us"}},
  {"path": "db.password", "type": "changed", "old": "[REDACTED]", "new": "[REDACTED]"},
  {"path": "legacy", "type": "removed", "old": True, "new": None}
]
```""",
                    "glossary_en": {
                        "dotted path": "Hierarchical key locator joining nested object keys with periods (e.g. `db.password`).",
                        "secret rotation": "Changing a credential's value while keeping its config key unchanged.",
                    },
                    "glossary_zh": {
                        "点分路径": "使用英文句点连接各级嵌套键名形成的定位路径（如 `db.password`）。",
                        "密钥轮换": "保持配置键名不变、仅更新其敏感凭据值的操作。",
                    },
                    "reading_traps": [
                        "Do NOT redact before comparing—redacting first hides secret rotations where old != new!",
                        "Propagate an inherited_sensitive boolean down recursive calls so keys inside a sensitive dict (e.g. 'secrets.jwt') are redacted",
                        "Sort the final list by full dotted path string (not just local key order, because '.' vs '-' can differ)",
                    ],
                    "entry_function": {
                        "python": "audit_config_diff",
                        "javascript": "auditConfigDiff",
                        "typescript": "auditConfigDiff",
                    },
                    "starter_code": {
                        "python": """def audit_config_diff(old_config: dict, new_config: dict) -> list[dict]:
    # Write your solution here
    pass
""",
                        "javascript": """function auditConfigDiff(oldConfig, newConfig) {
  // Write your solution here
}
""",
                        "typescript": """function auditConfigDiff(
  oldConfig: Record<string, any>,
  newConfig: Record<string, any>
): Array<{ path: string; type: string; old: any; new: any }> {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """_SENSITIVE_KW = ("password", "secret", "token", "api_key")


def audit_config_diff(old_config: dict, new_config: dict) -> list[dict]:
    def is_sensitive(key: str) -> bool:
        low = key.lower()
        return any(kw in low for kw in _SENSITIVE_KW)

    def redact_val(val):
        if isinstance(val, dict):
            return {k: ("[REDACTED]" if is_sensitive(k) else redact_val(v)) for k, v in val.items()}
        if isinstance(val, list):
            return [redact_val(x) for x in val]
        return val

    def deep_equal(a, b) -> bool:
        if type(a) is not type(b):
            return False
        if isinstance(a, dict):
            if a.keys() != b.keys():
                return False
            return all(deep_equal(a[k], b[k]) for k in a)
        if isinstance(a, list):
            if len(a) != len(b):
                return False
            return all(deep_equal(x, y) for x, y in zip(a, b))
        return a == b

    changes: list[dict] = []

    def walk(old_obj: dict, new_obj: dict, prefix: str, inherited_sens: bool) -> None:
        for k in sorted(set(old_obj.keys()) | set(new_obj.keys())):
            path = f"{prefix}.{k}" if prefix else k
            sens = inherited_sens or is_sensitive(k)
            in_old = k in old_obj
            in_new = k in new_obj
            if not in_old:
                nv = "[REDACTED]" if sens else redact_val(new_obj[k])
                changes.append({"path": path, "type": "added", "old": None, "new": nv})
            elif not in_new:
                ov = "[REDACTED]" if sens else redact_val(old_obj[k])
                changes.append({"path": path, "type": "removed", "old": ov, "new": None})
            elif isinstance(old_obj[k], dict) and isinstance(new_obj[k], dict):
                walk(old_obj[k], new_obj[k], path, sens)
            elif not deep_equal(old_obj[k], new_obj[k]):
                ov = "[REDACTED]" if sens else redact_val(old_obj[k])
                nv = "[REDACTED]" if sens else redact_val(new_obj[k])
                changes.append({"path": path, "type": "changed", "old": ov, "new": nv})

    walk(old_config, new_config, "", False)
    changes.sort(key=lambda item: item["path"])
    return changes
""",
                        "javascript": """function auditConfigDiff(oldConfig, newConfig) {
  const keywords = ["password", "secret", "token", "api_key"];
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const isSensitive = (k) => {
    const low = k.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const redactVal = (val) => {
    if (Array.isArray(val)) return val.map(redactVal);
    if (isPlainObj(val)) {
      const out = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : redactVal(v);
      }
      return out;
    }
    return val;
  };
  const deepEqual = (a, b) => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) {
      return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    }
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return ka.length === kb.length && ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]));
    }
    return false;
  };

  const changes = [];
  const walk = (oldObj, newObj, prefix, inheritedSens) => {
    const keys = [...new Set([...Object.keys(oldObj), ...Object.keys(newObj)])].sort();
    for (const k of keys) {
      const path = prefix ? `${prefix}.${k}` : k;
      const sens = inheritedSens || isSensitive(k);
      const inOld = Object.prototype.hasOwnProperty.call(oldObj, k);
      const inNew = Object.prototype.hasOwnProperty.call(newObj, k);
      if (!inOld) {
        changes.push({ path, type: "added", old: null, new: sens ? "[REDACTED]" : redactVal(newObj[k]) });
      } else if (!inNew) {
        changes.push({ path, type: "removed", old: sens ? "[REDACTED]" : redactVal(oldObj[k]), new: null });
      } else if (isPlainObj(oldObj[k]) && isPlainObj(newObj[k])) {
        walk(oldObj[k], newObj[k], path, sens);
      } else if (!deepEqual(oldObj[k], newObj[k])) {
        changes.push({
          path,
          type: "changed",
          old: sens ? "[REDACTED]" : redactVal(oldObj[k]),
          new: sens ? "[REDACTED]" : redactVal(newObj[k]),
        });
      }
    }
  };

  walk(oldConfig, newConfig, "", false);
  changes.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  return changes;
}
""",
                        "typescript": """function auditConfigDiff(
  oldConfig: Record<string, any>,
  newConfig: Record<string, any>
): Array<{ path: string; type: string; old: any; new: any }> {
  const keywords = ["password", "secret", "token", "api_key"];
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const isSensitive = (k: string): boolean => {
    const low = k.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const redactVal = (val: any): any => {
    if (Array.isArray(val)) return val.map(redactVal);
    if (isPlainObj(val)) {
      const out: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : redactVal(v);
      }
      return out;
    }
    return val;
  };
  const deepEqual = (a: any, b: any): boolean => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) {
      return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    }
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return (
        ka.length === kb.length &&
        ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]))
      );
    }
    return false;
  };

  const changes: Array<{ path: string; type: string; old: any; new: any }> = [];
  const walk = (
    oldObj: Record<string, any>,
    newObj: Record<string, any>,
    prefix: string,
    inheritedSens: boolean
  ): void => {
    const keys = [...new Set([...Object.keys(oldObj), ...Object.keys(newObj)])].sort();
    for (const k of keys) {
      const path = prefix ? `${prefix}.${k}` : k;
      const sens = inheritedSens || isSensitive(k);
      const inOld = Object.prototype.hasOwnProperty.call(oldObj, k);
      const inNew = Object.prototype.hasOwnProperty.call(newObj, k);
      if (!inOld) {
        changes.push({ path, type: "added", old: null, new: sens ? "[REDACTED]" : redactVal(newObj[k]) });
      } else if (!inNew) {
        changes.push({ path, type: "removed", old: sens ? "[REDACTED]" : redactVal(oldObj[k]), new: null });
      } else if (isPlainObj(oldObj[k]) && isPlainObj(newObj[k])) {
        walk(oldObj[k], newObj[k], path, sens);
      } else if (!deepEqual(oldObj[k], newObj[k])) {
        changes.push({
          path,
          type: "changed",
          old: sens ? "[REDACTED]" : redactVal(oldObj[k]),
          new: sens ? "[REDACTED]" : redactVal(newObj[k]),
        });
      }
    }
  };

  walk(oldConfig, newConfig, "", false);
  changes.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  return changes;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "added_removed_and_rotated_secret",
                            "args": [
                                {"db": {"host": "a", "password": "old"}, "legacy": True},
                                {"db": {"host": "a", "password": "new"}, "auth": {"api_key": "k1", "region": "us"}},
                            ],
                            "expected": [
                                {"path": "auth", "type": "added", "old": None, "new": {"api_key": "[REDACTED]", "region": "us"}},
                                {"path": "db.password", "type": "changed", "old": "[REDACTED]", "new": "[REDACTED]"},
                                {"path": "legacy", "type": "removed", "old": True, "new": None},
                            ],
                        },
                        {
                            "name": "unchanged_secret_emits_no_diff",
                            "args": [
                                {"db": {"password": "same", "port": 5432}},
                                {"db": {"password": "same", "port": 5433}},
                            ],
                            "expected": [
                                {"path": "db.port", "type": "changed", "old": 5432, "new": 5433},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "inherited_sensitive_parent_and_type_change",
                            "args": [
                                {"secrets": {"jwt": "v1", "kms": "same"}, "cache": {"token": "t1"}},
                                {"secrets": {"jwt": "v2", "kms": "same"}, "cache": "disabled"},
                            ],
                            "expected": [
                                {"path": "cache", "type": "changed", "old": {"token": "[REDACTED]"}, "new": "disabled"},
                                {"path": "secrets.jwt", "type": "changed", "old": "[REDACTED]", "new": "[REDACTED]"},
                            ],
                        },
                        {
                            "name": "strict_bool_vs_int_and_identical_configs",
                            "args": [
                                {"flag": 1, "tags": ["a", "b"]},
                                {"flag": True, "tags": ["a", "b"]},
                            ],
                            "expected": [
                                {"path": "flag", "type": "changed", "old": 1, "new": True},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + D log D)", "space": "O(N)"},
                    "hint_ladder": [
                        "Recurse only when a key exists in BOTH dicts and BOTH values are plain dicts.",
                        "Compare raw values first; only redact the values placed into the emitted diff entry.",
                        "Pass an `inherited_sensitive` boolean into recursive calls so nested keys under a sensitive parent key are also redacted.",
                    ],
                    "hint_ladder_zh": [
                        "仅当键在两侧均存在且值同为字典时继续递归，否则直接作为叶子差异处理。",
                        "务必先比对原始值是否相等，再对需要输出到差异报告里的 `old`/`new` 做脱敏。",
                        "递归时向下传递 `inherited_sensitive` 布尔标记，确保敏感父键下的所有子路径也被脱敏。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 2 (Mid): CI/CD Pipeline DAG Scheduler, Caching & Critical Path
    # =========================================================================
    {
        "slug": "devops-ci-dag-runner-mid",
        "title": "CI/CD Pipeline DAG Scheduler, Caching & Critical Path",
        "domain": "devops",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "CI/CD Pipeline DAG Scheduler, Caching & Critical Path",
            "title_zh": "CI/CD 流水线 DAG 并发调度、缓存命中与关键路径",
            "domain": "devops",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Schedule CI/CD DAG jobs into topological waves, compute deterministic critical paths, and simulate concurrency-limited runner pools with build caching.",
            "summary_zh": "实现 CI/CD 流水线 DAG 拓扑分层编排与环检测、确定性关键路径计算，以及带构建缓存加速的并发 Runner 调度仿真。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Build Caching, Artifact Immutability & Cache Security",
                    "topic_zh": "构建缓存设计、制品不可变性与供应链安全",
                    "prompt_en": "Your monorepo CI pipeline takes 28 minutes on every PR. How would you design remote build/dependency caching (e.g., Docker layer cache, Bazel/Turborepo remote cache) without allowing an untrusted PR branch to poison the cache used by `main` release builds?",
                    "prompt_zh": "公司 Monorepo 的 CI 流水线每次 PR 构建耗时 28 分钟。你如何设计远程构建缓存（如 Docker Layer Cache、Bazel/Turborepo Remote Cache），同时防止不受信任的 PR 分支污染 `main` 主干发布构建所使用的缓存？",
                    "key_points": [
                        "Key caches by content hashes (lockfile + compiler version + target arch + source tree hash), never mutable branch names alone",
                        "Scope cache write permissions by trust boundary: PRs get read-only access to main caches and write only to isolated PR-scoped namespaces",
                        "Promote immutable build artifacts by cryptographic digest (SHA256) with SLSA provenance / SBOM rather than rebuilding on deploy",
                        "Monitor cache hit ratio and remote cache network transfer overhead (downloading giant caches can be slower than rebuilding)",
                    ],
                    "follow_ups": [
                        "Why can a shared mutable `npm_modules` cache cause non-reproducible 'works on CI, fails in prod' incidents?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Flaky CI Jobs, Trunk-Based Development & Merge Queues",
                    "topic_zh": "不稳定 CI 用例治理、主干开发与合并队列",
                    "prompt_en": "With 60 engineers merging to `main` daily, PRs pass CI individually yet still break `main` after merge, and 15% of builds fail randomly due to flaky integration tests. How do merge queues and flaky-test management solve this?",
                    "prompt_zh": "60 名工程师每天向 `main` 提交代码：每个 PR 单独跑 CI 都是绿的，但合并后仍频繁破坏 `main`，且 15% 的构建因不稳定（flaky）集成测试随机失败。合并队列与 flaky 测试治理该如何解决这些问题？",
                    "key_points": [
                        "Merge queues serialize and test each PR rebased onto the latest `main` + preceding queued PRs (speculative batching + binary bisection on batch failure)",
                        "Track per-test flake rate automatically; quarantine repeat offenders out of the blocking gate with SLA tickets rather than masking with blind retries",
                        "Root-cause common flake sources: shared external state, wall-clock sleeps, port collisions, non-deterministic ordering",
                        "Trunk-based development with short-lived branches + feature flags keeps merge queue batches small and fast",
                    ],
                    "follow_ups": [
                        "What is the trade-off between speculative batching size in a merge queue and time-to-merge when flake rate is high?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Topological Stage Grouping & Cycle Detection",
                    "title_zh": "Part 1：拓扑分层编排与循环依赖检测",
                    "prompt_markdown_en": """### Background
A CI/CD pipeline is defined as a directed acyclic graph (DAG) of jobs where each job lists the prerequisite job IDs (`deps`) that must finish before it can start.

### Problem Statement
Write `group_pipeline_stages(jobs)` (JS/TS: `groupPipelineStages(jobs)`) where each item in `jobs` is `{"id": str, "deps": list[str]}`:
- Group jobs into parallel execution **waves (stages)** using Kahn's topological layering:
  - Stage 0 contains all jobs with no dependencies.
  - Stage `k` contains all jobs that become ready once all jobs in Stages `0 .. k-1` have completed.
- Sort job IDs **alphabetically** within each stage.
- If the dependency graph contains a **cycle** (including a self-dependency), return `[]`.
- If `jobs` is empty, return `[]`.

### Constraints & Notes
- All job IDs in `jobs` are unique, and every ID referenced in `deps` exists in `jobs`.
- A job's `deps` list may contain duplicate entries; deduplicate them before computing in-degrees.

### Example
```text
jobs = [
  {"id": "deploy", "deps": ["build", "test"]},
  {"id": "build", "deps": ["lint"]},
  {"id": "test", "deps": ["lint"]},
  {"id": "lint", "deps": []},
  {"id": "security", "deps": []}
]
Output: [["lint", "security"], ["build", "test"], ["deploy"]]
```""",
                    "prompt_markdown_zh": """### 背景
CI/CD 流水线由一组存在依赖关系的任务（DAG）组成，每个任务的 `deps` 列出了它开始前必须完成的前置任务 ID。

### 题目要求
实现 `group_pipeline_stages(jobs)`（JS/TS 为 `groupPipelineStages(jobs)`），其中每个任务为 `{"id": str, "deps": list[str]}`：
- 使用 Kahn 拓扑分层算法将任务划分为并行执行波次（Stage）：
  - 第 0 层为所有无前置依赖的任务。
  - 第 `k` 层为所有依赖已在第 `0 .. k-1` 层全部完成的任务。
- 每一层内的任务 ID 必须按**字母序升序**排列。
- 若依赖图中存在**循环依赖**（包括自环），返回 `[]`。
- 若 `jobs` 为空，返回 `[]`。

### 约束与说明
- `jobs` 中所有任务 `id` 唯一，且 `deps` 中引用的 ID 均存在于 `jobs` 中。
- 单个任务的 `deps` 中可能出现重复依赖项，计算入度前需先去重。

### 示例
```text
jobs = [
  {"id": "deploy", "deps": ["build", "test"]},
  {"id": "build", "deps": ["lint"]},
  {"id": "test", "deps": ["lint"]},
  {"id": "lint", "deps": []},
  {"id": "security", "deps": []}
]
输出: [["lint", "security"], ["build", "test"], ["deploy"]]
```""",
                    "glossary_en": {
                        "DAG (Directed Acyclic Graph)": "A graph of directed dependencies containing no cycles.",
                        "topological wave": "A stage of jobs whose prerequisites all belong to strictly earlier stages and can run in parallel.",
                        "in-degree": "The number of distinct unfinished prerequisite dependencies for a job.",
                    },
                    "glossary_zh": {
                        "有向无环图 (DAG)": "不存在循环依赖的有向依赖关系图。",
                        "拓扑波次": "所有前置依赖均在更早阶段完成、本阶段内可完全并行执行的任务集合。",
                        "入度": "一个任务当前尚未完成的去重前置依赖数量。",
                    },
                    "reading_traps": [
                        "Deduplicate each job's deps list before counting in-degrees",
                        "Even if some nodes have in-degree 0, a partial cycle elsewhere in the graph must return []",
                        "Process wave-by-wave (snapshot current stage) so newly unlocked jobs enter the NEXT stage, not the current one",
                    ],
                    "entry_function": {
                        "python": "group_pipeline_stages",
                        "javascript": "groupPipelineStages",
                        "typescript": "groupPipelineStages",
                    },
                    "starter_code": {
                        "python": """def group_pipeline_stages(jobs: list[dict]) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function groupPipelineStages(jobs) {
  // Write your solution here
}
""",
                        "typescript": """function groupPipelineStages(jobs: Array<{ id: string; deps: string[] }>): string[][] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def group_pipeline_stages(jobs: list[dict]) -> list[list[str]]:
    if not jobs:
        return []
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}
    for j in jobs:
        jid = j["id"]
        unique_deps = set(j.get("deps", []))
        indeg[jid] = len(unique_deps)
        adj.setdefault(jid, [])
        for dep in unique_deps:
            adj.setdefault(dep, []).append(jid)

    waves: list[list[str]] = []
    ready = sorted(jid for jid, d in indeg.items() if d == 0)
    visited = 0
    while ready:
        waves.append(ready)
        visited += len(ready)
        nxt: list[str] = []
        for u in ready:
            for v in adj.get(u, []):
                indeg[v] -= 1
                if indeg[v] == 0:
                    nxt.append(v)
        ready = sorted(nxt)

    return waves if visited == len(jobs) else []
""",
                        "javascript": """function groupPipelineStages(jobs) {
  if (!jobs.length) return [];
  const indeg = new Map();
  const adj = new Map();
  for (const j of jobs) {
    const uniqueDeps = [...new Set(j.deps || [])];
    indeg.set(j.id, uniqueDeps.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const dep of uniqueDeps) {
      if (!adj.has(dep)) adj.set(dep, []);
      adj.get(dep).push(j.id);
    }
  }
  const waves = [];
  let ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([id]) => id).sort();
  let visited = 0;
  while (ready.length) {
    waves.push(ready);
    visited += ready.length;
    const nxt = [];
    for (const u of ready) {
      for (const v of adj.get(u) || []) {
        indeg.set(v, indeg.get(v) - 1);
        if (indeg.get(v) === 0) nxt.push(v);
      }
    }
    ready = nxt.sort();
  }
  return visited === jobs.length ? waves : [];
}
""",
                        "typescript": """function groupPipelineStages(jobs: Array<{ id: string; deps: string[] }>): string[][] {
  if (!jobs.length) return [];
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();
  for (const j of jobs) {
    const uniqueDeps = [...new Set(j.deps || [])];
    indeg.set(j.id, uniqueDeps.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const dep of uniqueDeps) {
      if (!adj.has(dep)) adj.set(dep, []);
      adj.get(dep)!.push(j.id);
    }
  }
  const waves: string[][] = [];
  let ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([id]) => id).sort();
  let visited = 0;
  while (ready.length) {
    waves.push(ready);
    visited += ready.length;
    const nxt: string[] = [];
    for (const u of ready) {
      for (const v of adj.get(u) || []) {
        const nextDeg = indeg.get(v)! - 1;
        indeg.set(v, nextDeg);
        if (nextDeg === 0) nxt.push(v);
      }
    }
    ready = nxt.sort();
  }
  return visited === jobs.length ? waves : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "diamond_with_parallel_roots",
                            "args": [
                                [
                                    {"id": "deploy", "deps": ["build", "test"]},
                                    {"id": "build", "deps": ["lint"]},
                                    {"id": "test", "deps": ["lint"]},
                                    {"id": "lint", "deps": []},
                                    {"id": "security", "deps": []},
                                ]
                            ],
                            "expected": [["lint", "security"], ["build", "test"], ["deploy"]],
                        },
                        {
                            "name": "partial_cycle_returns_empty",
                            "args": [
                                [
                                    {"id": "init", "deps": []},
                                    {"id": "a", "deps": ["b"]},
                                    {"id": "b", "deps": ["a"]},
                                ]
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "duplicate_deps_and_disconnected_chains",
                            "args": [
                                [
                                    {"id": "pkg", "deps": ["compile", "compile"]},
                                    {"id": "compile", "deps": []},
                                    {"id": "docs", "deps": []},
                                ]
                            ],
                            "expected": [["compile", "docs"], ["pkg"]],
                        },
                        {
                            "name": "self_loop_and_empty",
                            "args": [[{"id": "loop", "deps": ["loop"]}]],
                            "expected": [],
                        },
                        {
                            "name": "empty_pipeline",
                            "args": [[]],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(V log V + E)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Deduplicate each job's `deps` into a set before building the adjacency list (`dep -> job`) and `indegree` map.",
                        "In each while-loop iteration, all nodes in the current `ready` list form one stage; decrement neighbors to collect `next_ready`.",
                        "Track total visited count; if `visited != len(jobs)` at the end, a cycle exists so return `[]`.",
                    ],
                    "hint_ladder_zh": [
                        "建图前先对每个任务的 `deps` 去重，构建 `dep -> job` 邻接表和 `indegree` 入度表。",
                        "按波次推进：当前所有入度为 0 的节点排序后构成一层，减少后继节点入度得到下一层。",
                        "统计累计出队节点数；若最终不等于总任务数说明存在环，返回 `[]`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Pipeline Critical Path & Minimum Build Duration",
                    "title_zh": "Part 2：流水线关键路径与最短理论构建耗时",
                    "prompt_markdown_en": """### Problem Statement
Even with unlimited CI runners, a pipeline cannot finish faster than its longest weighted dependency chain (the **critical path**).

Given `jobs` where each item is `{"id": str, "duration": int, "deps": list[str]}` (with `duration >= 1`), write `find_critical_path(jobs)` (JS/TS: `findCriticalPath(jobs)`) returning:
`{"total_duration": int, "path": list[str]}`
- `total_duration`: the maximum cumulative duration along any dependency path in the DAG (minimum total build time with infinite parallelism).
- `path`: the ordered list of job IDs from a root job (0 deps) to the finishing job achieving `total_duration`.
- **Deterministic tie-breaking**: If multiple paths achieve the exact same maximum `total_duration`, return the **lexicographically smallest** path (comparing job IDs element-by-element from index 0 onward, e.g., `["a", "z"] < ["b", "a"]`).
- If `jobs` is empty or contains a cycle, return `{"total_duration": 0, "path": []}`.

### Example
```text
jobs = [
  {"id": "lint", "duration": 2, "deps": []},
  {"id": "build", "duration": 8, "deps": ["lint"]},
  {"id": "unit", "duration": 5, "deps": ["lint"]},
  {"id": "deploy", "duration": 3, "deps": ["build", "unit"]}
]
Output: {"total_duration": 13, "path": ["lint", "build", "deploy"]}
```""",
                    "prompt_markdown_zh": """### 题目要求
即便拥有无限多的并行 CI Runner，一条流水线的最短完成时间依然受限于加权最长的依赖链（即**关键路径**）。

给定任务列表 `jobs`，每项为 `{"id": str, "duration": int, "deps": list[str]}`（满足 `duration >= 1`），实现 `find_critical_path(jobs)`（JS/TS 为 `findCriticalPath(jobs)`），返回：
`{"total_duration": int, "path": list[str]}`
- `total_duration`：DAG 中最长加权路径的总耗时（无限并行下的最短总耗时）。
- `path`：从无依赖起点到终点构成该最长总耗时的任务 ID 序列。
- **确定性平局规则**：若存在多条总耗时相同的最长路径，返回**字典序最小**的路径（从第 0 个元素起逐位按字符串比较，例如 `["a", "z"] < ["b", "a"]`）。
- 若 `jobs` 为空或包含循环依赖，返回 `{"total_duration": 0, "path": []}`。

### 示例
```text
jobs = [
  {"id": "lint", "duration": 2, "deps": []},
  {"id": "build", "duration": 8, "deps": ["lint"]},
  {"id": "unit", "duration": 5, "deps": ["lint"]},
  {"id": "deploy", "duration": 3, "deps": ["build", "unit"]}
]
输出: {"total_duration": 13, "path": ["lint", "build", "deploy"]}
```""",
                    "glossary_en": {
                        "critical path": "The longest-duration sequence of dependent jobs that dictates the minimum total pipeline runtime.",
                        "lexicographical order": "Element-by-element alphabetical comparison of two path lists from start to finish.",
                    },
                    "glossary_zh": {
                        "关键路径": "决定流水线最短总耗时的最长加权依赖任务链。",
                        "字典序": "从路径第 0 项开始逐元素比较字符串大小的排序方式。",
                    },
                    "reading_traps": [
                        "Remember to return {total_duration: 0, path: []} when a cycle exists",
                        "A standalone job with no dependents can be the critical path if its duration exceeds longer chains",
                        "When breaking ties on equal predecessor duration, compare the full path list lexicographically (not just the immediate predecessor ID)",
                    ],
                    "entry_function": {
                        "python": "find_critical_path",
                        "javascript": "findCriticalPath",
                        "typescript": "findCriticalPath",
                    },
                    "starter_code": {
                        "python": """def find_critical_path(jobs: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function findCriticalPath(jobs) {
  // Write your solution here
}
""",
                        "typescript": """function findCriticalPath(
  jobs: Array<{ id: string; duration: number; deps: string[] }>
): { total_duration: number; path: string[] } {
  return { total_duration: 0, path: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque


def find_critical_path(jobs: list[dict]) -> dict:
    if not jobs:
        return {"total_duration": 0, "path": []}

    dur: dict[str, int] = {}
    deps_map: dict[str, list[str]] = {}
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}

    for j in jobs:
        jid = j["id"]
        dur[jid] = j["duration"]
        ud = list(set(j.get("deps", [])))
        deps_map[jid] = ud
        indeg[jid] = len(ud)
        adj.setdefault(jid, [])
        for d in ud:
            adj.setdefault(d, []).append(jid)

    q = deque(jid for jid, deg in indeg.items() if deg == 0)
    topo: list[str] = []
    while q:
        u = q.popleft()
        topo.append(u)
        for v in adj.get(u, []):
            indeg[v] -= 1
            if indeg[v] == 0:
                q.append(v)

    if len(topo) != len(jobs):
        return {"total_duration": 0, "path": []}

    best_dur: dict[str, int] = {}
    best_path: dict[str, list[str]] = {}

    for u in topo:
        if not deps_map[u]:
            best_dur[u] = dur[u]
            best_path[u] = [u]
        else:
            best_p_dur = -1
            best_p_path: list[str] = []
            for p in deps_map[u]:
                cand_d = best_dur[p]
                cand_path = best_path[p]
                if cand_d > best_p_dur or (cand_d == best_p_dur and cand_path < best_p_path):
                    best_p_dur = cand_d
                    best_p_path = cand_path
            best_dur[u] = best_p_dur + dur[u]
            best_path[u] = best_p_path + [u]

    ans_dur = -1
    ans_path: list[str] = []
    for u in topo:
        if best_dur[u] > ans_dur or (best_dur[u] == ans_dur and best_path[u] < ans_path):
            ans_dur = best_dur[u]
            ans_path = best_path[u]

    return {"total_duration": ans_dur, "path": ans_path}
""",
                        "javascript": """function findCriticalPath(jobs) {
  if (!jobs.length) return { total_duration: 0, path: [] };
  const dur = new Map();
  const depsMap = new Map();
  const indeg = new Map();
  const adj = new Map();

  for (const j of jobs) {
    dur.set(j.id, j.duration);
    const ud = [...new Set(j.deps || [])];
    depsMap.set(j.id, ud);
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d).push(j.id);
    }
  }

  const queue = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) queue.push(id);
  }
  const topo = [];
  for (let head = 0; head < queue.length; head++) {
    const u = queue[head];
    topo.push(u);
    for (const v of adj.get(u) || []) {
      const nd = indeg.get(v) - 1;
      indeg.set(v, nd);
      if (nd === 0) queue.push(v);
    }
  }
  if (topo.length !== jobs.length) return { total_duration: 0, path: [] };

  const lexLess = (a, b) => {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i];
    }
    return a.length < b.length;
  };

  const bestDur = new Map();
  const bestPath = new Map();
  for (const u of topo) {
    const deps = depsMap.get(u);
    if (!deps.length) {
      bestDur.set(u, dur.get(u));
      bestPath.set(u, [u]);
    } else {
      let bd = -1;
      let bp = [];
      for (const p of deps) {
        const cd = bestDur.get(p);
        const cp = bestPath.get(p);
        if (cd > bd || (cd === bd && lexLess(cp, bp))) {
          bd = cd;
          bp = cp;
        }
      }
      bestDur.set(u, bd + dur.get(u));
      bestPath.set(u, [...bp, u]);
    }
  }

  let ansDur = -1;
  let ansPath = [];
  for (const u of topo) {
    const cd = bestDur.get(u);
    const cp = bestPath.get(u);
    if (cd > ansDur || (cd === ansDur && lexLess(cp, ansPath))) {
      ansDur = cd;
      ansPath = cp;
    }
  }
  return { total_duration: ansDur, path: ansPath };
}
""",
                        "typescript": """function findCriticalPath(
  jobs: Array<{ id: string; duration: number; deps: string[] }>
): { total_duration: number; path: string[] } {
  if (!jobs.length) return { total_duration: 0, path: [] };
  const dur = new Map<string, number>();
  const depsMap = new Map<string, string[]>();
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();

  for (const j of jobs) {
    dur.set(j.id, j.duration);
    const ud = [...new Set(j.deps || [])];
    depsMap.set(j.id, ud);
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d)!.push(j.id);
    }
  }

  const queue: string[] = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) queue.push(id);
  }
  const topo: string[] = [];
  for (let head = 0; head < queue.length; head++) {
    const u = queue[head];
    topo.push(u);
    for (const v of adj.get(u) || []) {
      const nd = indeg.get(v)! - 1;
      indeg.set(v, nd);
      if (nd === 0) queue.push(v);
    }
  }
  if (topo.length !== jobs.length) return { total_duration: 0, path: [] };

  const lexLess = (a: string[], b: string[]): boolean => {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i];
    }
    return a.length < b.length;
  };

  const bestDur = new Map<string, number>();
  const bestPath = new Map<string, string[]>();
  for (const u of topo) {
    const deps = depsMap.get(u)!;
    if (!deps.length) {
      bestDur.set(u, dur.get(u)!);
      bestPath.set(u, [u]);
    } else {
      let bd = -1;
      let bp: string[] = [];
      for (const p of deps) {
        const cd = bestDur.get(p)!;
        const cp = bestPath.get(p)!;
        if (cd > bd || (cd === bd && lexLess(cp, bp))) {
          bd = cd;
          bp = cp;
        }
      }
      bestDur.set(u, bd + dur.get(u)!);
      bestPath.set(u, [...bp, u]);
    }
  }

  let ansDur = -1;
  let ansPath: string[] = [];
  for (const u of topo) {
    const cd = bestDur.get(u)!;
    const cp = bestPath.get(u)!;
    if (cd > ansDur || (cd === ansDur && lexLess(cp, ansPath))) {
      ansDur = cd;
      ansPath = cp;
    }
  }
  return { total_duration: ansDur, path: ansPath };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "diamond_picks_slower_branch",
                            "args": [
                                [
                                    {"id": "lint", "duration": 2, "deps": []},
                                    {"id": "build", "duration": 8, "deps": ["lint"]},
                                    {"id": "unit", "duration": 5, "deps": ["lint"]},
                                    {"id": "deploy", "duration": 3, "deps": ["build", "unit"]},
                                ]
                            ],
                            "expected": {"total_duration": 13, "path": ["lint", "build", "deploy"]},
                        },
                        {
                            "name": "tie_broken_lexicographically_by_full_path",
                            "args": [
                                [
                                    {"id": "a", "duration": 4, "deps": []},
                                    {"id": "b", "duration": 4, "deps": []},
                                    {"id": "y", "duration": 6, "deps": ["a"]},
                                    {"id": "x", "duration": 6, "deps": ["b"]},
                                    {"id": "end", "duration": 2, "deps": ["y", "x"]},
                                ]
                            ],
                            "expected": {"total_duration": 12, "path": ["a", "y", "end"]},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "standalone_heavy_job_wins",
                            "args": [
                                [
                                    {"id": "s1", "duration": 3, "deps": []},
                                    {"id": "s2", "duration": 4, "deps": ["s1"]},
                                    {"id": "e2e", "duration": 15, "deps": []},
                                ]
                            ],
                            "expected": {"total_duration": 15, "path": ["e2e"]},
                        },
                        {
                            "name": "cycle_and_empty_return_zero",
                            "args": [
                                [
                                    {"id": "a", "duration": 5, "deps": ["b"]},
                                    {"id": "b", "duration": 5, "deps": ["a"]},
                                ]
                            ],
                            "expected": {"total_duration": 0, "path": []},
                        },
                    ],
                    "expected_complexity": {"time": "O((V + E) * L)", "space": "O(V * L)"},
                    "hint_ladder": [
                        "First compute a topological order via Kahn's algorithm and return `{total_duration: 0, path: []}` if a cycle is detected.",
                        "Process nodes in topological order: `best_dur[u] = duration[u] + max(best_dur[p] for p in deps[u])`.",
                        "Store `best_path[u]` alongside `best_dur[u]` so equal-duration ties compare full path lists lexicographically.",
                    ],
                    "hint_ladder_zh": [
                        "先用 Kahn 算法求拓扑序；若存在环则直接返回 `{total_duration: 0, path: []}`。",
                        "按拓扑序做动态规划：`best_dur[u] = duration[u] + max(best_dur[p])`。",
                        "同步维护 `best_path[u]`，遇到耗时相等的前驱时按完整路径字典序取较小者。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Concurrency-Limited Runner Scheduling & Cache Hits",
                    "title_zh": "Part 3：并发 Worker 受限调度与缓存加速耗时模拟",
                    "prompt_markdown_en": """### Problem Statement
In production, your CI pool has at most `max_workers` concurrent runners, and jobs that hit the remote build cache run much faster.

Write `simulate_runner_makespan(jobs, max_workers, cache_hits)` (JS/TS: `simulateRunnerMakespan(jobs, maxWorkers, cacheHits)`):
- Each job in `jobs` is `{"id": str, "duration": int, "cached_duration": int, "deps": list[str]}` (both durations `>= 1`).
- A job's **effective duration** is `cached_duration` if its `id` appears in `cache_hits`, otherwise `duration`.
- Scheduling policy (non-preemptive Longest-Processing-Time-First):
  - Whenever one or more workers are free at the current time `t` and jobs are ready (all their dependencies have finished at or before `t`), dispatch ready jobs in order of:
    1. **Largest effective duration first** (descending),
    2. Tie-break by **alphabetically smallest `id`**.
  - When advancing `t` to the next completion timestamp, finish **all** jobs completing at `t` and unlock their ready dependents **before** dispatching the next batch at `t`.
- Return the total wall-clock makespan (completion time of the last finished job):
  - If `jobs` is empty, return `0`.
  - If `max_workers <= 0` or the graph contains a cycle, return `-1`.

### Example
```text
jobs = [
  {"id": "a", "duration": 10, "cached_duration": 2, "deps": []},
  {"id": "b", "duration": 6, "cached_duration": 1, "deps": []},
  {"id": "c", "duration": 5, "cached_duration": 2, "deps": []},
  {"id": "d", "duration": 4, "cached_duration": 1, "deps": ["a", "b"]}
]
max_workers = 2, cache_hits = ["a"]

Effective durations: a=2, b=6, c=5, d=4.
t=0: ready=[b(6), c(5), a(2)] -> dispatch b (ends 6) and c (ends 5).
t=5: c finishes -> dispatch a (ends 7).
t=6: b finishes -> d still waits for a.
t=7: a finishes -> d becomes ready -> dispatch d (ends 11).
Output: 11
```""",
                    "prompt_markdown_zh": """### 题目要求
生产环境的 CI Runner 池最多只有 `max_workers` 个并发槽位，且命中远程构建缓存的任务会显著加速。

实现 `simulate_runner_makespan(jobs, max_workers, cache_hits)`（JS/TS 为 `simulateRunnerMakespan(jobs, maxWorkers, cacheHits)`）：
- `jobs` 中每个任务为 `{"id": str, "duration": int, "cached_duration": int, "deps": list[str]}`（两者均 `>= 1`）。
- 若任务 `id` 在 `cache_hits` 列表中，其**有效耗时**为 `cached_duration`，否则为 `duration`。
- 调度策略（不可抢占、最长有效耗时优先 LPT）：
  - 在当前时刻 `t`，只要存在空闲 Worker 且有就绪任务（全部依赖均在 `<= t` 时刻完成），按如下优先级依次派发：
    1. **有效耗时越大越优先**（降序）；
    2. 并列时按任务 `id` **字母序升序**。
  - 时间推进到下一个最早完成时刻 `t` 时，先将所有在 `t` 时刻完成的任务全部结算并解锁后继任务，**然后再**在时刻 `t` 统一派发新任务。
- 返回整个流水线的总完成时刻（Makespan）：
  - 若 `jobs` 为空，返回 `0`。
  - 若 `max_workers <= 0` 或存在循环依赖，返回 `-1`。

### 示例
```text
jobs = [
  {"id": "a", "duration": 10, "cached_duration": 2, "deps": []},
  {"id": "b", "duration": 6, "cached_duration": 1, "deps": []},
  {"id": "c", "duration": 5, "cached_duration": 2, "deps": []},
  {"id": "d", "duration": 4, "cached_duration": 1, "deps": ["a", "b"]}
]
max_workers = 2, cache_hits = ["a"]

有效耗时: a=2, b=6, c=5, d=4。
t=0: 就绪 [b(6), c(5), a(2)] -> 派发 b(结束于6)、c(结束于5)。
t=5: c 完成 -> 派发 a(结束于7)。
t=6: b 完成 -> d 仍等待 a。
t=7: a 完成 -> 解锁并派发 d(结束于11)。
输出: 11
```""",
                    "glossary_en": {
                        "makespan": "Total elapsed wall-clock time from pipeline start (`t=0`) until the very last job finishes.",
                        "LPT scheduling": "Longest Processing Time first heuristic that schedules heavier ready tasks earlier to reduce tail latency.",
                    },
                    "glossary_zh": {
                        "总完工时间 (Makespan)": "从流水线启动（`t=0`）到最后一个任务完成的总墙钟时间。",
                        "LPT 调度": "优先派发有效耗时最长就绪任务的启发式调度策略，以减少长尾等待。",
                    },
                    "reading_traps": [
                        "Use effective duration (post-cache-hit), NOT raw duration, for the LPT dispatch priority",
                        "When multiple running jobs finish at the exact same timestamp t, pop ALL of them and unlock dependents before dispatching again",
                        "Return 0 for empty jobs, and -1 for cycles or max_workers <= 0",
                    ],
                    "entry_function": {
                        "python": "simulate_runner_makespan",
                        "javascript": "simulateRunnerMakespan",
                        "typescript": "simulateRunnerMakespan",
                    },
                    "starter_code": {
                        "python": """def simulate_runner_makespan(jobs: list[dict], max_workers: int, cache_hits: list[str]) -> int:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateRunnerMakespan(jobs, maxWorkers, cacheHits) {
  // Write your solution here
}
""",
                        "typescript": """function simulateRunnerMakespan(
  jobs: Array<{ id: string; duration: number; cached_duration: number; deps: string[] }>,
  maxWorkers: number,
  cacheHits: string[]
): number {
  return 0;
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq


def simulate_runner_makespan(jobs: list[dict], max_workers: int, cache_hits: list[str]) -> int:
    if not jobs:
        return 0
    if max_workers <= 0:
        return -1

    hits = set(cache_hits)
    eff: dict[str, int] = {}
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}

    for j in jobs:
        jid = j["id"]
        eff[jid] = j["cached_duration"] if jid in hits else j["duration"]
        ud = set(j.get("deps", []))
        indeg[jid] = len(ud)
        adj.setdefault(jid, [])
        for d in ud:
            adj.setdefault(d, []).append(jid)

    ready_heap: list[tuple[int, str]] = []
    for jid, deg in indeg.items():
        if deg == 0:
            heapq.heappush(ready_heap, (-eff[jid], jid))

    running_heap: list[tuple[int, str]] = []
    now = 0
    completed = 0

    while ready_heap or running_heap:
        while ready_heap and len(running_heap) < max_workers:
            _, jid = heapq.heappop(ready_heap)
            heapq.heappush(running_heap, (now + eff[jid], jid))

        if not running_heap:
            break

        now = running_heap[0][0]
        while running_heap and running_heap[0][0] == now:
            _, finished = heapq.heappop(running_heap)
            completed += 1
            for nxt in adj.get(finished, []):
                indeg[nxt] -= 1
                if indeg[nxt] == 0:
                    heapq.heappush(ready_heap, (-eff[nxt], nxt))

    return now if completed == len(jobs) else -1
""",
                        "javascript": """function simulateRunnerMakespan(jobs, maxWorkers, cacheHits) {
  if (!jobs.length) return 0;
  if (maxWorkers <= 0) return -1;

  const hits = new Set(cacheHits);
  const eff = new Map();
  const indeg = new Map();
  const adj = new Map();

  for (const j of jobs) {
    eff.set(j.id, hits.has(j.id) ? j.cached_duration : j.duration);
    const ud = [...new Set(j.deps || [])];
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d).push(j.id);
    }
  }

  const ready = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) ready.push(id);
  }
  const sortReady = () => {
    ready.sort((a, b) => {
      const diff = eff.get(b) - eff.get(a);
      if (diff !== 0) return diff;
      return a < b ? -1 : a > b ? 1 : 0;
    });
  };

  let running = [];
  let now = 0;
  let completed = 0;

  while (ready.length || running.length) {
    sortReady();
    while (ready.length && running.length < maxWorkers) {
      const jid = ready.shift();
      running.push({ end: now + eff.get(jid), id: jid });
    }
    if (!running.length) break;
    now = Math.min(...running.map((r) => r.end));
    const stillRunning = [];
    for (const r of running) {
      if (r.end === now) {
        completed += 1;
        for (const nxt of adj.get(r.id) || []) {
          const nd = indeg.get(nxt) - 1;
          indeg.set(nxt, nd);
          if (nd === 0) ready.push(nxt);
        }
      } else {
        stillRunning.push(r);
      }
    }
    running = stillRunning;
  }

  return completed === jobs.length ? now : -1;
}
""",
                        "typescript": """function simulateRunnerMakespan(
  jobs: Array<{ id: string; duration: number; cached_duration: number; deps: string[] }>,
  maxWorkers: number,
  cacheHits: string[]
): number {
  if (!jobs.length) return 0;
  if (maxWorkers <= 0) return -1;

  const hits = new Set<string>(cacheHits);
  const eff = new Map<string, number>();
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();

  for (const j of jobs) {
    eff.set(j.id, hits.has(j.id) ? j.cached_duration : j.duration);
    const ud = [...new Set(j.deps || [])];
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d)!.push(j.id);
    }
  }

  const ready: string[] = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) ready.push(id);
  }
  const sortReady = (): void => {
    ready.sort((a, b) => {
      const diff = eff.get(b)! - eff.get(a)!;
      if (diff !== 0) return diff;
      return a < b ? -1 : a > b ? 1 : 0;
    });
  };

  let running: Array<{ end: number; id: string }> = [];
  let now = 0;
  let completed = 0;

  while (ready.length || running.length) {
    sortReady();
    while (ready.length && running.length < maxWorkers) {
      const jid = ready.shift()!;
      running.push({ end: now + eff.get(jid)!, id: jid });
    }
    if (!running.length) break;
    now = Math.min(...running.map((r) => r.end));
    const stillRunning: Array<{ end: number; id: string }> = [];
    for (const r of running) {
      if (r.end === now) {
        completed += 1;
        for (const nxt of adj.get(r.id) || []) {
          const nd = indeg.get(nxt)! - 1;
          indeg.set(nxt, nd);
          if (nd === 0) ready.push(nxt);
        }
      } else {
        stillRunning.push(r);
      }
    }
    running = stillRunning;
  }

  return completed === jobs.length ? now : -1;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "two_workers_with_cache_hit_changes_lpt_order",
                            "args": [
                                [
                                    {"id": "a", "duration": 10, "cached_duration": 2, "deps": []},
                                    {"id": "b", "duration": 6, "cached_duration": 1, "deps": []},
                                    {"id": "c", "duration": 5, "cached_duration": 2, "deps": []},
                                    {"id": "d", "duration": 4, "cached_duration": 1, "deps": ["a", "b"]},
                                ],
                                2,
                                ["a"],
                            ],
                            "expected": 11,
                        },
                        {
                            "name": "single_worker_sequential_with_cache",
                            "args": [
                                [
                                    {"id": "build", "duration": 8, "cached_duration": 2, "deps": []},
                                    {"id": "test", "duration": 6, "cached_duration": 3, "deps": ["build"]},
                                    {"id": "deploy", "duration": 4, "cached_duration": 4, "deps": ["test"]},
                                ],
                                1,
                                ["build", "test"],
                            ],
                            "expected": 9,
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "simultaneous_completion_unlocks_heavier_job_first",
                            "args": [
                                [
                                    {"id": "r1", "duration": 3, "cached_duration": 1, "deps": []},
                                    {"id": "r2", "duration": 3, "cached_duration": 1, "deps": []},
                                    {"id": "short", "duration": 2, "cached_duration": 1, "deps": ["r1"]},
                                    {"id": "mid", "duration": 4, "cached_duration": 1, "deps": ["r1"]},
                                    {"id": "long", "duration": 7, "cached_duration": 2, "deps": ["r2"]},
                                    {"id": "tail", "duration": 5, "cached_duration": 2, "deps": ["long"]},
                                ],
                                2,
                                [],
                            ],
                            "expected": 15,
                        },
                        {
                            "name": "cycle_returns_minus_one_and_empty_returns_zero",
                            "args": [
                                [
                                    {"id": "x", "duration": 3, "cached_duration": 1, "deps": ["y"]},
                                    {"id": "y", "duration": 3, "cached_duration": 1, "deps": ["x"]},
                                ],
                                2,
                                [],
                            ],
                            "expected": -1,
                        },
                        {
                            "name": "empty_jobs_returns_zero",
                            "args": [[], 2, []],
                            "expected": 0,
                        },
                    ],
                    "expected_complexity": {"time": "O((V + E) log V)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Precompute each job's effective duration using `cached_duration` if its ID is in `cache_hits`, else `duration`.",
                        "Use a priority queue (min-heap on `(-eff_dur, id)`) for ready jobs and a min-heap on `(finish_time, id)` for running jobs.",
                        "At each step, jump `now` to the earliest `finish_time`, pop all jobs finishing at `now`, unlock their dependents, and refill idle workers.",
                    ],
                    "hint_ladder_zh": [
                        "先根据 `cache_hits` 算出每个任务的有效耗时，建好入度表与后继邻接表。",
                        "维护两个结构：就绪队列（按有效耗时降序、ID 升序）与运行中队列（按最早结束时刻升序）。",
                        "每次将时钟推进到最早结束时刻，结算所有该时刻完成的任务并解锁依赖后，再填满空闲 Worker。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 3 (Mid): Log Ingestion Sampler, Error Burst Detector & Cost Quota
    # =========================================================================
    {
        "slug": "devops-log-quota-mid",
        "title": "Log Ingestion Sampler, Error Burst Detector & Cost Quota",
        "domain": "devops",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Log Ingestion Sampler, Error Burst Detector & Cost Quota",
            "title_zh": "日志采集动态采样、错误突刺检测与租户配额",
            "domain": "devops",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a severity-aware log ingestion sampler, a sliding-window error burst detector, and a priority-retaining per-tenant byte quota enforcer.",
            "summary_zh": "实现基于日志级别的确定性采样器、滑动窗口错误突刺检测器，以及按严重级别优先保留的租户字节配额裁剪器。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Observability Cost Explosion & High-Cardinality Labels",
                    "topic_zh": "可观测性成本失控与高基数标签治理",
                    "prompt_en": "Your observability bill tripled overnight after a new microservice shipped. Investigation shows engineers added `user_id` and `request_id` as Prometheus metric labels and left verbose `DEBUG` JSON logging enabled in production. How do you diagnose and control both metric cardinality and log ingestion costs?",
                    "prompt_zh": "新微服务上线后，一夜之间可观测性账单暴涨三倍。排查发现研发把 `user_id` 和 `request_id` 写进了 Prometheus 指标标签，并在生产开启了冗长的 `DEBUG` JSON 日志。你如何治理高基数指标与日志采集成本？",
                    "key_points": [
                        "High-cardinality labels (`user_id`, `request_id`, raw URL paths) create unbounded time-series explosions in TSDB memory/index; keep unique IDs in logs/traces, never metric labels",
                        "Enforce cardinality guardrails at scrape/ingest (relabel drop rules, series limits per namespace, CI linter for metric definitions)",
                        "Reduce log volume via dynamic runtime log-level toggles, log-to-metric rollups at edge collectors, and tiered retention (hot/warm/cold S3)",
                        "Attribute observability spend back to owning teams via per-tenant/per-service ingestion dashboards and soft/hard quotas",
                    ],
                    "follow_ups": [
                        "How can you still debug a single customer's slow request if `user_id` is banned from Prometheus labels?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Head vs Tail Sampling & Backpressure in Log Pipelines",
                    "topic_zh": "头部采样与尾部采样权衡及日志管道背压处理",
                    "prompt_en": "Compare head-based sampling vs tail-based sampling in an observability pipeline, and explain how edge agents like Fluent Bit or Vector should handle backpressure when downstream Elasticsearch/ClickHouse slows down during an outage.",
                    "prompt_zh": "对比可观测性管道中头部采样（Head Sampling）与尾部采样（Tail Sampling）的优缺点；当下游 Elasticsearch/ClickHouse 在故障期间变慢时，Fluent Bit/Vector 等边缘采集器应如何应对背压？",
                    "key_points": [
                        "Head sampling decides immediately with O(1) memory but may drop rare errors/high-latency outliers; tail sampling retains 100% of errors/slow traces but requires stateful buffering and trace-ID affinity routing",
                        "Backpressure protection: bounded memory + disk-backed ring buffers (`storage.type filesystem`) so collectors never OOM-kill the application node",
                        "Explicit load-shedding priority: drop `DEBUG` and sampled `INFO` before dropping `ERROR`/`FATAL` audit events, and decouple spikes with Kafka/buffer queues",
                        "Monitor collector drop counters and buffer utilization as first-class alerts so silent telemetry blindness never goes unnoticed",
                    ],
                    "follow_ups": [
                        "What happens to application latency if container stdout blocks because the log collector stopped draining the pipe?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Severity-Aware Deterministic Log Sampler",
                    "title_zh": "Part 1：基于日志级别的确定性采样器",
                    "prompt_markdown_en": """### Background
To cut observability ingestion costs without missing incidents, your log forwarder applies deterministic severity-aware sampling at the edge.

### Problem Statement
Write `sample_logs(logs, sample_every)` (JS/TS: `sampleLogs(logs, sampleEvery)`):
- Each log in `logs` is a dict `{"id": str, "service": str, "level": str}`, where `level` is one of `"DEBUG"`, `"INFO"`, `"ERROR"`, `"FATAL"`.
- Retention rules:
  1. Always keep **100%** of `"ERROR"` and `"FATAL"` logs.
  2. For `"INFO"` and `"DEBUG"` logs, maintain an independent **per-service** 1-based counter (counting combined `INFO` + `DEBUG` logs seen for that service so far):
     - Increment that service's counter by 1.
     - If `sample_every > 0` and `count % sample_every == 0`, keep the log; otherwise drop it.
     - (For example, when `sample_every = 3`, keep the 3rd, 6th, 9th... `INFO`/`DEBUG` log for each service. When `sample_every = 1`, keep every `INFO`/`DEBUG` log. When `sample_every <= 0`, drop all `INFO`/`DEBUG` logs.)
- Return the list of kept log `id`s in their **original input order**.

### Example
```text
logs = [
  {"id": "l1", "service": "api", "level": "INFO"},
  {"id": "l2", "service": "api", "level": "ERROR"},
  {"id": "l3", "service": "api", "level": "DEBUG"},
  {"id": "l4", "service": "auth", "level": "INFO"},
  {"id": "l5", "service": "auth", "level": "FATAL"},
  {"id": "l6", "service": "auth", "level": "INFO"}
]
sample_every = 2

api low-sev count: l1(1-drop), l3(2-keep); l2 ERROR always kept.
auth low-sev count: l4(1-drop), l6(2-keep); l5 FATAL always kept.
Output: ["l2", "l3", "l5", "l6"]
```""",
                    "prompt_markdown_zh": """### 背景
为了在不漏掉线上故障的前提下降低日志采集成本，边缘日志转发器需要按严重级别执行确定性采样。

### 题目要求
实现 `sample_logs(logs, sample_every)`（JS/TS 为 `sampleLogs(logs, sampleEvery)`）：
- `logs` 中每条记录为 `{"id": str, "service": str, "level": str}`，`level` 为 `"DEBUG"`、`"INFO"`、`"ERROR"` 或 `"FATAL"`。
- 保留规则：
  1. **100% 保留**所有 `"ERROR"` 和 `"FATAL"` 日志。
  2. 对于 `"INFO"` 和 `"DEBUG"` 日志，为**每个服务独立维护**一个从 1 开始的低级别计数器（同一服务的 `INFO` 与 `DEBUG` 共用该计数器）：
     - 将该服务的计数器加 1；
     - 若 `sample_every > 0` 且 `count % sample_every == 0`，则保留该日志，否则丢弃。
     - （例如 `sample_every = 3` 时保留每个服务的第 3、6、9… 条 `INFO`/`DEBUG` 日志；`sample_every = 1` 时全部保留；`sample_every <= 0` 时丢弃全部 `INFO`/`DEBUG`。）
- 按**原始输入顺序**返回所有保留日志的 `id` 列表。

### 示例
```text
logs = [
  {"id": "l1", "service": "api", "level": "INFO"},
  {"id": "l2", "service": "api", "level": "ERROR"},
  {"id": "l3", "service": "api", "level": "DEBUG"},
  {"id": "l4", "service": "auth", "level": "INFO"},
  {"id": "l5", "service": "auth", "level": "FATAL"},
  {"id": "l6", "service": "auth", "level": "INFO"}
]
sample_every = 2

输出: ["l2", "l3", "l5", "l6"]
```""",
                    "glossary_en": {
                        "deterministic sampling": "Keeping every N-th matching event without randomness so replay and testing are reproducible.",
                        "severity-aware": "Applying different retention policies based on log level (e.g., never dropping ERROR/FATAL).",
                    },
                    "glossary_zh": {
                        "确定性采样": "不依赖随机数、严格按固定间隔保留第 N 条事件的采样策略，便于测试与复现。",
                        "级别感知": "根据日志严重级别应用不同的保留策略（如永不丢弃 ERROR/FATAL）。",
                    },
                    "reading_traps": [
                        "ERROR and FATAL logs must NOT increment the per-service INFO/DEBUG counter",
                        "INFO and DEBUG share the same per-service counter (not separate counters per level)",
                        "Handle sample_every <= 0 without division-by-zero (keep only ERROR/FATAL)",
                    ],
                    "entry_function": {
                        "python": "sample_logs",
                        "javascript": "sampleLogs",
                        "typescript": "sampleLogs",
                    },
                    "starter_code": {
                        "python": """def sample_logs(logs: list[dict], sample_every: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function sampleLogs(logs, sampleEvery) {
  // Write your solution here
}
""",
                        "typescript": """function sampleLogs(
  logs: Array<{ id: string; service: string; level: string }>,
  sampleEvery: number
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def sample_logs(logs: list[dict], sample_every: int) -> list[str]:
    counts: dict[str, int] = {}
    kept: list[str] = []
    for log in logs:
        lvl = log["level"]
        if lvl in ("ERROR", "FATAL"):
            kept.append(log["id"])
        else:
            svc = log["service"]
            counts[svc] = counts.get(svc, 0) + 1
            if sample_every > 0 and counts[svc] % sample_every == 0:
                kept.append(log["id"])
    return kept
""",
                        "javascript": """function sampleLogs(logs, sampleEvery) {
  const counts = new Map();
  const kept = [];
  for (const log of logs) {
    if (log.level === "ERROR" || log.level === "FATAL") {
      kept.push(log.id);
    } else {
      const next = (counts.get(log.service) || 0) + 1;
      counts.set(log.service, next);
      if (sampleEvery > 0 && next % sampleEvery === 0) {
        kept.push(log.id);
      }
    }
  }
  return kept;
}
""",
                        "typescript": """function sampleLogs(
  logs: Array<{ id: string; service: string; level: string }>,
  sampleEvery: number
): string[] {
  const counts = new Map<string, number>();
  const kept: string[] = [];
  for (const log of logs) {
    if (log.level === "ERROR" || log.level === "FATAL") {
      kept.push(log.id);
    } else {
      const next = (counts.get(log.service) || 0) + 1;
      counts.set(log.service, next);
      if (sampleEvery > 0 && next % sampleEvery === 0) {
        kept.push(log.id);
      }
    }
  }
  return kept;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mixed_services_and_levels_every_2",
                            "args": [
                                [
                                    {"id": "l1", "service": "api", "level": "INFO"},
                                    {"id": "l2", "service": "api", "level": "ERROR"},
                                    {"id": "l3", "service": "api", "level": "DEBUG"},
                                    {"id": "l4", "service": "auth", "level": "INFO"},
                                    {"id": "l5", "service": "auth", "level": "FATAL"},
                                    {"id": "l6", "service": "auth", "level": "INFO"},
                                ],
                                2,
                            ],
                            "expected": ["l2", "l3", "l5", "l6"],
                        },
                        {
                            "name": "sample_every_one_keeps_all",
                            "args": [
                                [
                                    {"id": "a", "service": "web", "level": "DEBUG"},
                                    {"id": "b", "service": "web", "level": "INFO"},
                                    {"id": "c", "service": "web", "level": "ERROR"},
                                ],
                                1,
                            ],
                            "expected": ["a", "b", "c"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "sample_every_zero_drops_all_low_severity",
                            "args": [
                                [
                                    {"id": "d1", "service": "api", "level": "DEBUG"},
                                    {"id": "i1", "service": "api", "level": "INFO"},
                                    {"id": "e1", "service": "api", "level": "ERROR"},
                                    {"id": "f1", "service": "db", "level": "FATAL"},
                                ],
                                0,
                            ],
                            "expected": ["e1", "f1"],
                        },
                        {
                            "name": "service_below_sample_stride_and_empty",
                            "args": [
                                [
                                    {"id": "s1", "service": "pay", "level": "INFO"},
                                    {"id": "s2", "service": "pay", "level": "DEBUG"},
                                    {"id": "s3", "service": "cart", "level": "INFO"},
                                    {"id": "s4", "service": "cart", "level": "INFO"},
                                    {"id": "s5", "service": "cart", "level": "DEBUG"},
                                ],
                                3,
                            ],
                            "expected": ["s5"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(S)"},
                    "hint_ladder": [
                        "Keep a hash map `counts[service]` tracking only `INFO` and `DEBUG` logs.",
                        "Emit `ERROR` and `FATAL` immediately without modifying `counts`.",
                        "Guard `sample_every > 0` before checking `counts[service] % sample_every == 0`.",
                    ],
                    "hint_ladder_zh": [
                        "用哈希表 `counts[service]` 仅统计每个服务的 `INFO` 与 `DEBUG` 次数。",
                        "遇到 `ERROR` 和 `FATAL` 直接保留，不累加该计数器。",
                        "取模前先判断 `sample_every > 0`，避免除零异常。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Sliding-Window Error Burst Detector",
                    "title_zh": "Part 2：滑动窗口错误突刺检测",
                    "prompt_markdown_en": """### Problem Statement
Log events arrive out-of-order from distributed Fluent Bit collectors. You need to flag any service that experienced a sudden burst of errors.

Write `detect_error_bursts(logs, window_sec, threshold)` (JS/TS: `detectErrorBursts(logs, windowSec, threshold)`):
- Each log in `logs` is `{"service": str, "level": str, "timestamp": int}` (timestamps in seconds, **not guaranteed to be sorted**).
- Only logs with `level` in `{"ERROR", "FATAL"}` count as errors; ignore `"INFO"` and `"DEBUG"`.
- A service is flagged if there exists any timestamp `t` such that the number of error logs for that service in the **closed interval `[t - window_sec, t]`** (inclusive on both endpoints) is **`>= threshold`**.
- Return a **sorted list of unique flagged service names**.
- If `threshold <= 0` or `logs` is empty, return `[]`.

### Example
```text
logs = [
  {"service": "pay", "level": "ERROR", "timestamp": 110},
  {"service": "pay", "level": "FATAL", "timestamp": 100},
  {"service": "pay", "level": "ERROR", "timestamp": 105},
  {"service": "api", "level": "ERROR", "timestamp": 100},
  {"service": "api", "level": "INFO",  "timestamp": 102},
  {"service": "api", "level": "ERROR", "timestamp": 105},
  {"service": "api", "level": "ERROR", "timestamp": 111}
]
window_sec = 10, threshold = 3

pay errors sorted: [100, 105, 110] -> [100, 110] spans 10s (inclusive) with 3 errors -> burst!
api errors sorted: [100, 105, 111] -> max in any 10s window is 2 -> no burst.
Output: ["pay"]
```""",
                    "prompt_markdown_zh": """### 题目要求
分布式采集器上报的日志可能**乱序到达**。你需要识别出发生错误突刺的所有服务。

实现 `detect_error_bursts(logs, window_sec, threshold)`（JS/TS 为 `detectErrorBursts(logs, windowSec, threshold)`）：
- `logs` 中每条记录为 `{"service": str, "level": str, "timestamp": int}`（秒级时间戳，**不保证有序**）。
- 仅 `"ERROR"` 和 `"FATAL"` 计入错误；忽略 `"INFO"` 和 `"DEBUG"`。
- 若存在任意时刻 `t`，使得某服务在**闭区间 `[t - window_sec, t]`**（两端均包含）内的错误日志数 **`>= threshold`**，则判定该服务触发错误突刺。
- 返回**去重且按字母序升序排列**的告警服务名列表。
- 若 `threshold <= 0` 或 `logs` 为空，返回 `[]`。

### 示例
```text
logs = [
  {"service": "pay", "level": "ERROR", "timestamp": 110},
  {"service": "pay", "level": "FATAL", "timestamp": 100},
  {"service": "pay", "level": "ERROR", "timestamp": 105},
  {"service": "api", "level": "ERROR", "timestamp": 100},
  {"service": "api", "level": "INFO",  "timestamp": 102},
  {"service": "api", "level": "ERROR", "timestamp": 105},
  {"service": "api", "level": "ERROR", "timestamp": 111}
]
window_sec = 10, threshold = 3

pay 错误时间戳 [100, 105, 110] 在闭区间 [100, 110] 内有 3 条 -> 触发突刺！
api 错误时间戳 [100, 105, 111] 任意 10 秒闭区间最多 2 条 -> 未触发。
输出: ["pay"]
```""",
                    "glossary_en": {
                        "sliding window": "Two-pointer technique moving `[left, right]` across sorted timestamps in linear time.",
                        "closed interval": "Time range `[t - window, t]` where timestamps exactly `window` seconds apart both count inside the window.",
                    },
                    "glossary_zh": {
                        "滑动窗口": "在排序后的时间戳上用左右双指针线性扫描最大区间计数的经典算法。",
                        "闭区间": "时间范围 `[t - window, t]`，起止端点恰好相距 `window` 秒的两条日志同时计入窗口。",
                    },
                    "reading_traps": [
                        "Input logs are NOT sorted by timestamp—sort error timestamps per service first (numeric sort in JS/TS!)",
                        "Interval [t - window_sec, t] is INCLUSIVE on both ends: shrink left only while ts[right] - ts[left] > window_sec",
                        "Duplicate identical timestamps belong to the same window and must NOT be deduplicated",
                    ],
                    "entry_function": {
                        "python": "detect_error_bursts",
                        "javascript": "detectErrorBursts",
                        "typescript": "detectErrorBursts",
                    },
                    "starter_code": {
                        "python": """def detect_error_bursts(logs: list[dict], window_sec: int, threshold: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function detectErrorBursts(logs, windowSec, threshold) {
  // Write your solution here
}
""",
                        "typescript": """function detectErrorBursts(
  logs: Array<{ service: string; level: string; timestamp: number }>,
  windowSec: number,
  threshold: number
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def detect_error_bursts(logs: list[dict], window_sec: int, threshold: int) -> list[str]:
    if threshold <= 0 or not logs:
        return []
    by_service: dict[str, list[int]] = {}
    for log in logs:
        if log["level"] in ("ERROR", "FATAL"):
            by_service.setdefault(log["service"], []).append(log["timestamp"])

    flagged: list[str] = []
    for svc, times in by_service.items():
        times.sort()
        left = 0
        for right, t in enumerate(times):
            while t - times[left] > window_sec:
                left += 1
            if right - left + 1 >= threshold:
                flagged.append(svc)
                break
    return sorted(flagged)
""",
                        "javascript": """function detectErrorBursts(logs, windowSec, threshold) {
  if (threshold <= 0 || !logs.length) return [];
  const byService = new Map();
  for (const log of logs) {
    if (log.level === "ERROR" || log.level === "FATAL") {
      if (!byService.has(log.service)) byService.set(log.service, []);
      byService.get(log.service).push(log.timestamp);
    }
  }
  const flagged = [];
  for (const [svc, times] of byService.entries()) {
    times.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < times.length; right++) {
      while (times[right] - times[left] > windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(svc);
        break;
      }
    }
  }
  return flagged.sort();
}
""",
                        "typescript": """function detectErrorBursts(
  logs: Array<{ service: string; level: string; timestamp: number }>,
  windowSec: number,
  threshold: number
): string[] {
  if (threshold <= 0 || !logs.length) return [];
  const byService = new Map<string, number[]>();
  for (const log of logs) {
    if (log.level === "ERROR" || log.level === "FATAL") {
      if (!byService.has(log.service)) byService.set(log.service, []);
      byService.get(log.service)!.push(log.timestamp);
    }
  }
  const flagged: string[] = [];
  for (const [svc, times] of byService.entries()) {
    times.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < times.length; right++) {
      while (times[right] - times[left] > windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(svc);
        break;
      }
    }
  }
  return flagged.sort();
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "unsorted_inclusive_window_and_ignores_info",
                            "args": [
                                [
                                    {"service": "pay", "level": "ERROR", "timestamp": 110},
                                    {"service": "pay", "level": "FATAL", "timestamp": 100},
                                    {"service": "pay", "level": "ERROR", "timestamp": 105},
                                    {"service": "api", "level": "ERROR", "timestamp": 100},
                                    {"service": "api", "level": "INFO", "timestamp": 102},
                                    {"service": "api", "level": "ERROR", "timestamp": 105},
                                    {"service": "api", "level": "ERROR", "timestamp": 111},
                                ],
                                10,
                                3,
                            ],
                            "expected": ["pay"],
                        },
                        {
                            "name": "simultaneous_timestamps_and_sorted_output",
                            "args": [
                                [
                                    {"service": "zeta", "level": "ERROR", "timestamp": 50},
                                    {"service": "zeta", "level": "ERROR", "timestamp": 50},
                                    {"service": "alpha", "level": "FATAL", "timestamp": 200},
                                    {"service": "alpha", "level": "ERROR", "timestamp": 200},
                                ],
                                0,
                                2,
                            ],
                            "expected": ["alpha", "zeta"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "numeric_sort_not_lexicographical_in_js",
                            "args": [
                                [
                                    {"service": "svc", "level": "ERROR", "timestamp": 100},
                                    {"service": "svc", "level": "ERROR", "timestamp": 95},
                                    {"service": "svc", "level": "ERROR", "timestamp": 99},
                                ],
                                5,
                                3,
                            ],
                            "expected": ["svc"],
                        },
                        {
                            "name": "no_errors_and_empty_input",
                            "args": [
                                [
                                    {"service": "api", "level": "INFO", "timestamp": 1},
                                    {"service": "api", "level": "DEBUG", "timestamp": 2},
                                ],
                                60,
                                1,
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Group timestamps of only `ERROR` and `FATAL` logs by `service`.",
                        "Sort each service's timestamp list numerically (in JS/TS pass `(a, b) => a - b`).",
                        "Use a two-pointer sliding window advancing `left` while `times[right] - times[left] > window_sec`.",
                    ],
                    "hint_ladder_zh": [
                        "先过滤出 `ERROR` 与 `FATAL` 日志，按 `service` 分组收集时间戳。",
                        "对每个服务的时间戳列表做数值升序排序（JS/TS 务必传 `(a, b) => a - b`）。",
                        "使用双指针滑窗：当 `times[right] - times[left] > window_sec` 时右移 `left`，检查窗口长度是否 `>= threshold`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Priority-Aware Per-Tenant Daily Byte Quota",
                    "title_zh": "Part 3：按优先级保留的租户每日字节配额裁剪",
                    "prompt_markdown_en": """### Problem Statement
In a multi-tenant logging platform, each tenant has a daily byte quota. When a tenant exceeds its quota, the ingestion pipeline sheds lower-severity logs (`DEBUG`, then `INFO`) before sacrificing high-severity logs (`ERROR`, `FATAL`).

Write `enforce_tenant_quota(logs, tenant_quotas)` (JS/TS: `enforceTenantQuota(logs, tenantQuotas)`):
- Each log in `logs` is `{"id": str, "tenant": str, "level": str, "bytes": int}` (given in chronological order `0 .. n-1`).
- `tenant_quotas` maps `{tenant_id: max_bytes}`. If a tenant is not in `tenant_quotas`, treat its quota as `0`.
- Retention priority (highest first): `"FATAL"` (4) > `"ERROR"` (3) > `"INFO"` (2) > `"DEBUG"` (1).
- For **each tenant independently**:
  1. Sort its logs by **priority descending**, breaking ties by **original input index ascending** (earliest first).
  2. Walk this sorted list with `used_bytes = 0`: if `used_bytes + log["bytes"] <= quota`, keep the log and increment `used_bytes`; otherwise drop it and keep checking remaining logs (smaller subsequent logs may still fit).
- Return a list of all kept log `id`s across all tenants, restored to their **original input order**.

### Example
```text
logs = [
  {"id": "1", "tenant": "t1", "level": "DEBUG", "bytes": 40},
  {"id": "2", "tenant": "t1", "level": "INFO",  "bytes": 60},
  {"id": "3", "tenant": "t1", "level": "ERROR", "bytes": 70},
  {"id": "4", "tenant": "t1", "level": "INFO",  "bytes": 25}
]
tenant_quotas = {"t1": 100}

Sorted for t1: #3 ERROR(70, keep -> used=70), #2 INFO(60, 70+60>100 drop), #4 INFO(25, 70+25<=100 keep -> used=95), #1 DEBUG(40, drop).
Restored to original order -> ["3", "4"]
```""",
                    "prompt_markdown_zh": """### 题目要求
在多租户日志平台中，每个租户拥有每日字节配额。超额时，采集管道需优先丢弃低级别日志（先丢 `DEBUG`，再丢 `INFO`），尽量保留高严重级别日志（`ERROR`、`FATAL`）。

实现 `enforce_tenant_quota(logs, tenant_quotas)`（JS/TS 为 `enforceTenantQuota(logs, tenantQuotas)`）：
- `logs` 中每条记录为 `{"id": str, "tenant": str, "level": str, "bytes": int}`（按时间顺序排列）。
- `tenant_quotas` 为 `{tenant_id: max_bytes}`；未出现在字典中的租户视为配额 `0`。
- 保留优先级（从高到低）：`"FATAL"` (4) > `"ERROR"` (3) > `"INFO"` (2) > `"DEBUG"` (1)。
- 对**每个租户独立执行**：
  1. 将该租户的日志按**优先级降序**排序，同级别按**原始出现下标升序**（先到优先）。
  2. 维护 `used_bytes = 0` 依次扫描：若 `used_bytes + log["bytes"] <= quota`，则保留该日志并累加 `used_bytes`；否则跳过丢弃，并继续检查后续可能能装下的较小日志。
- 将所有租户保留下来的日志 `id` 汇总，并按**原始输入顺序**返回。

### 示例
```text
logs = [
  {"id": "1", "tenant": "t1", "level": "DEBUG", "bytes": 40},
  {"id": "2", "tenant": "t1", "level": "INFO",  "bytes": 60},
  {"id": "3", "tenant": "t1", "level": "ERROR", "bytes": 70},
  {"id": "4", "tenant": "t1", "level": "INFO",  "bytes": 25}
]
tenant_quotas = {"t1": 100}

t1 优先级序: #3 ERROR(70, 保留->70), #2 INFO(60, 超额丢弃), #4 INFO(25, 保留->95), #1 DEBUG(40, 丢弃)。
恢复原始顺序 -> ["3", "4"]
```""",
                    "glossary_en": {
                        "load shedding": "Intentionally dropping lower-priority traffic or telemetry when capacity or quota limits are reached.",
                        "multi-tenant quota": "Per-customer resource cap preventing one noisy tenant from starving others or blowing up costs.",
                    },
                    "glossary_zh": {
                        "负载削峰 / 降级丢弃": "在容量或配额受限时主动丢弃低优先级数据以保障核心数据的机制。",
                        "多租户配额": "按租户隔离的资源上限，防止单个异常租户挤占预算或拖垮共享集群。",
                    },
                    "reading_traps": [
                        "Final output must be restored to original chronological input order, NOT priority order or grouped by tenant",
                        "Do not stop scanning a tenant as soon as one oversized log fails to fit—later smaller logs may still fit within remaining quota",
                        "Missing tenant in tenant_quotas defaults to quota 0 (drops all non-zero-byte logs)",
                    ],
                    "entry_function": {
                        "python": "enforce_tenant_quota",
                        "javascript": "enforceTenantQuota",
                        "typescript": "enforceTenantQuota",
                    },
                    "starter_code": {
                        "python": """def enforce_tenant_quota(logs: list[dict], tenant_quotas: dict[str, int]) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function enforceTenantQuota(logs, tenantQuotas) {
  // Write your solution here
}
""",
                        "typescript": """function enforceTenantQuota(
  logs: Array<{ id: string; tenant: string; level: string; bytes: number }>,
  tenantQuotas: Record<string, number>
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def enforce_tenant_quota(logs: list[dict], tenant_quotas: dict[str, int]) -> list[str]:
    prio = {"FATAL": 4, "ERROR": 3, "INFO": 2, "DEBUG": 1}
    by_tenant: dict[str, list[tuple[int, int, int, str]]] = {}
    for idx, log in enumerate(logs):
        by_tenant.setdefault(log["tenant"], []).append(
            (-prio.get(log["level"], 0), idx, log["bytes"], log["id"])
        )

    kept_indices: set[int] = set()
    for tenant, items in by_tenant.items():
        quota = tenant_quotas.get(tenant, 0)
        items.sort()
        used = 0
        for _, idx, size, _ in items:
            if used + size <= quota:
                used += size
                kept_indices.add(idx)

    return [log["id"] for idx, log in enumerate(logs) if idx in kept_indices]
""",
                        "javascript": """function enforceTenantQuota(logs, tenantQuotas) {
  const prio = { FATAL: 4, ERROR: 3, INFO: 2, DEBUG: 1 };
  const byTenant = new Map();
  logs.forEach((log, idx) => {
    if (!byTenant.has(log.tenant)) byTenant.set(log.tenant, []);
    byTenant.get(log.tenant).push({
      p: prio[log.level] || 0,
      idx,
      bytes: log.bytes,
    });
  });

  const keptIdx = new Set();
  for (const [tenant, items] of byTenant.entries()) {
    const quota = Object.prototype.hasOwnProperty.call(tenantQuotas, tenant) ? tenantQuotas[tenant] : 0;
    items.sort((a, b) => (b.p !== a.p ? b.p - a.p : a.idx - b.idx));
    let used = 0;
    for (const item of items) {
      if (used + item.bytes <= quota) {
        used += item.bytes;
        keptIdx.add(item.idx);
      }
    }
  }

  const res = [];
  for (let i = 0; i < logs.length; i++) {
    if (keptIdx.has(i)) res.push(logs[i].id);
  }
  return res;
}
""",
                        "typescript": """function enforceTenantQuota(
  logs: Array<{ id: string; tenant: string; level: string; bytes: number }>,
  tenantQuotas: Record<string, number>
): string[] {
  const prio: Record<string, number> = { FATAL: 4, ERROR: 3, INFO: 2, DEBUG: 1 };
  const byTenant = new Map<string, Array<{ p: number; idx: number; bytes: number }>>();
  logs.forEach((log, idx) => {
    if (!byTenant.has(log.tenant)) byTenant.set(log.tenant, []);
    byTenant.get(log.tenant)!.push({
      p: prio[log.level] || 0,
      idx,
      bytes: log.bytes,
    });
  });

  const keptIdx = new Set<number>();
  for (const [tenant, items] of byTenant.entries()) {
    const quota = Object.prototype.hasOwnProperty.call(tenantQuotas, tenant) ? tenantQuotas[tenant] : 0;
    items.sort((a, b) => (b.p !== a.p ? b.p - a.p : a.idx - b.idx));
    let used = 0;
    for (const item of items) {
      if (used + item.bytes <= quota) {
        used += item.bytes;
        keptIdx.add(item.idx);
      }
    }
  }

  const res: string[] = [];
  for (let i = 0; i < logs.length; i++) {
    if (keptIdx.has(i)) res.push(logs[i].id);
  }
  return res;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "single_tenant_sheds_debug_and_oversized_info",
                            "args": [
                                [
                                    {"id": "1", "tenant": "t1", "level": "DEBUG", "bytes": 40},
                                    {"id": "2", "tenant": "t1", "level": "INFO", "bytes": 60},
                                    {"id": "3", "tenant": "t1", "level": "ERROR", "bytes": 70},
                                    {"id": "4", "tenant": "t1", "level": "INFO", "bytes": 25},
                                ],
                                {"t1": 100},
                            ],
                            "expected": ["3", "4"],
                        },
                        {
                            "name": "multi_tenant_and_unknown_tenant_zero_quota",
                            "args": [
                                [
                                    {"id": "a", "tenant": "acme", "level": "INFO", "bytes": 50},
                                    {"id": "b", "tenant": "ghost", "level": "FATAL", "bytes": 10},
                                    {"id": "c", "tenant": "beta", "level": "DEBUG", "bytes": 30},
                                    {"id": "d", "tenant": "acme", "level": "FATAL", "bytes": 60},
                                    {"id": "e", "tenant": "beta", "level": "ERROR", "bytes": 30},
                                ],
                                {"acme": 80, "beta": 60},
                            ],
                            "expected": ["c", "d", "e"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "oversized_error_skipped_allows_smaller_info_exact_fit",
                            "args": [
                                [
                                    {"id": "e1", "tenant": "t1", "level": "ERROR", "bytes": 120},
                                    {"id": "i1", "tenant": "t1", "level": "INFO", "bytes": 50},
                                    {"id": "i2", "tenant": "t1", "level": "INFO", "bytes": 50},
                                ],
                                {"t1": 100},
                            ],
                            "expected": ["i1", "i2"],
                        },
                        {
                            "name": "empty_logs_and_zero_quota",
                            "args": [[], {"t1": 100}],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Group `(priority, original_index, bytes)` tuples by `tenant`.",
                        "For each tenant, sort by `(-priority, original_index)` and greedily add indices while `used + bytes <= quota`.",
                        "Reconstruct the final list by scanning `logs` once in original order and checking `idx in kept_indices`.",
                    ],
                    "hint_ladder_zh": [
                        "按 `tenant` 分组保存每条日志的 `(优先级, 原始下标, 字节数)`。",
                        "对每个租户按 `(-优先级, 原始下标)` 排序后贪心累加，记录保留的原始下标集合。",
                        "最后按 `logs` 原始顺序过滤出被保留的 `id` 即可恢复时间顺序。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 4 (Mid): L7 Load Balancer Health Checks, Circuit Breaker & Canary Split
    # =========================================================================
    {
        "slug": "devops-lb-health-mid",
        "title": "L7 Load Balancer Health Checks, Circuit Breaker & Canary Split",
        "domain": "devops",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "L7 Load Balancer Health Checks, Circuit Breaker & Canary Split",
            "title_zh": "七层负载均衡健康检查、熔断摘流与灰度切流",
            "domain": "devops",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Implement an L7 proxy active health-check state machine, smooth weighted round-robin routing over healthy backends, and a canary splitter with automated 5xx rollback.",
            "summary_zh": "实现七层代理主动健康检查状态机、面向健康实例的平滑加权轮询路由，以及带 5xx 错误率自动回滚门禁的灰度切流模拟器。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "L4 vs L7 Load Balancing & Outlier Detection Circuit Breakers",
                    "topic_zh": "四层与七层负载均衡权衡及异常实例熔断摘除",
                    "prompt_en": "A gRPC service behind an AWS Network Load Balancer (L4) shows severe CPU skew: new pods added during autoscaling receive almost zero traffic while older pods stay pegged at 95% CPU. Why does this happen, how does an L7 load balancer (Envoy/ALB) solve it, and how does passive outlier detection complement active health checks?",
                    "prompt_zh": "某 gRPC 服务挂载在四层 NLB 后，扩容出的新 Pod 几乎接不到流量而老 Pod CPU 持续飙到 95%。为什么会出现该现象？七层负载均衡（Envoy/ALB）如何解决？被动异常摘除（Outlier Detection）与主动健康检查如何互补？",
                    "key_points": [
                        "HTTP/2 & gRPC multiplex thousands of RPCs over a single long-lived TCP connection; L4 balances per TCP connection, pinning traffic to existing pods",
                        "L7 proxies terminate HTTP/2 and load-balance per individual request/stream across all backends (or combine L4 with client-side LB / max connection age)",
                        "Active health checks probe `/healthz` periodically but miss 'gray failures' where `/healthz` returns 200 while real API paths return 500s; passive outlier detection ejects pods on consecutive 5xx/timeouts",
                        "Always configure `max_ejection_percent` (panic threshold) so a systemic downstream outage does not eject 100% of your fleet",
                    ],
                    "follow_ups": [
                        "What happens if your `/healthz` endpoint runs a heavy SQL query against the primary database on every 2-second probe from 50 load balancer nodes?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Gradual Canary Traffic Shifting & Automated Rollback",
                    "topic_zh": "渐进式金丝雀切流与自动化回滚策略",
                    "prompt_en": "When shifting production traffic from 1% -> 10% -> 50% -> 100% to a canary release, why do naive automated rollback triggers often cause false rollbacks at 1% traffic, and how do you design statistically sound rollback criteria?",
                    "prompt_zh": "在做 1% -> 10% -> 50% -> 100% 渐进式灰度切流时，为什么朴素的自动回滚规则在 1% 流量阶段容易误触发回滚？如何设计统计上可靠的自动回滚判据？",
                    "key_points": [
                        "Low sample size at 1% causes extreme variance (e.g., 1 random 502 out of 5 requests = 20% error rate); require a minimum sample threshold before evaluating ratios",
                        "Compare canary metrics against a baseline cohort running simultaneously (Mann-Whitney U / error-rate delta) rather than static thresholds alone, to avoid blaming canary for an upstream outage",
                        "Track multiple golden signals: 5xx rate, p99 latency, saturation/OOM restarts, and business KPIs",
                        "Use deterministic sticky hashing (e.g. by user_id or session_id) so a single user does not bounce between incompatible v1 and v2 APIs",
                    ],
                    "follow_ups": [
                        "How does shadow (dark) traffic mirroring differ from live canary traffic shifting, and what side effects must you watch out for when mirroring writes?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Active Health-Check State Machine",
                    "title_zh": "Part 1：主动健康检查状态机",
                    "prompt_markdown_en": """### Background
An L7 load balancer continuously sends active health probes to upstream backend instances. To avoid flapping on single transient blips, instances only flip state after consecutive failures or consecutive successes.

### Problem Statement
Write `evaluate_backend_health(backends, probes, unhealthy_threshold, healthy_threshold)` (JS/TS: `evaluateBackendHealth(backends, probes, unhealthyThreshold, healthyThreshold)`):
- Every backend in `backends` starts in state `"healthy"` with `consec_fail = 0` and `consec_pass = 0`.
- `probes` is a chronological list of `[backend_id, ok]` where `ok` is a boolean (`True` = probe succeeded, `False` = probe failed). Ignore probes whose `backend_id` is not in `backends`.
- Transition rules for each probe on a known backend:
  - If `ok` is `False`: increment `consec_fail` by 1 and reset `consec_pass = 0`. If the backend is currently `"healthy"` and `consec_fail >= unhealthy_threshold`, transition it to `"unhealthy"`.
  - If `ok` is `True`: increment `consec_pass` by 1 and reset `consec_fail = 0`. If the backend is currently `"unhealthy"` and `consec_pass >= healthy_threshold`, transition it to `"healthy"`.
- Return a dictionary `{backend_id: final_state}` (`"healthy"` or `"unhealthy"`) containing every backend in `backends`.

### Constraints & Notes
- `unhealthy_threshold >= 1`, `healthy_threshold >= 1`.
- Backends that receive zero probes remain `"healthy"`.

### Example
```text
backends = ["b1", "b2"]
probes = [
  ["b1", False], ["b1", False], ["b1", True],
  ["b2", False], ["b2", True],  ["b2", False]
]
unhealthy_threshold = 2, healthy_threshold = 2

b1: 2 consecutive fails -> unhealthy; then 1 pass (< 2) -> still unhealthy.
b2: fail, pass (resets streak), fail -> still healthy.
Output: {"b1": "unhealthy", "b2": "healthy"}
```""",
                    "prompt_markdown_zh": """### 背景
七层负载均衡器会持续向后端实例发送主动健康探针。为了防止偶发网络抖动导致实例频繁摘除与恢复，只有连续失败或连续成功达到阈值时才切换状态。

### 题目要求
实现 `evaluate_backend_health(backends, probes, unhealthy_threshold, healthy_threshold)`（JS/TS 为 `evaluateBackendHealth(backends, probes, unhealthyThreshold, healthyThreshold)`）：
- `backends` 中所有后端实例初始状态均为 `"healthy"`，且 `consec_fail = 0`、`consec_pass = 0`。
- `probes` 按时间顺序给出 `[backend_id, ok]`（`ok` 为布尔值：`True` 表示探测成功，`False` 表示失败）。若 `backend_id` 不在 `backends` 中则忽略。
- 状态迁移规则：
  - 若 `ok` 为 `False`：`consec_fail += 1` 且 `consec_pass = 0`；若当前为 `"healthy"` 且 `consec_fail >= unhealthy_threshold`，切换为 `"unhealthy"`。
  - 若 `ok` 为 `True`：`consec_pass += 1` 且 `consec_fail = 0`；若当前为 `"unhealthy"` 且 `consec_pass >= healthy_threshold`，切换为 `"healthy"`。
- 返回包含 `backends` 中全部实例的最终状态字典 `{backend_id: "healthy" | "unhealthy"}`。

### 约束与说明
- `unhealthy_threshold >= 1`，`healthy_threshold >= 1`。
- 未收到任何探针的实例保持初始 `"healthy"` 状态。

### 示例
```text
backends = ["b1", "b2"]
probes = [
  ["b1", False], ["b1", False], ["b1", True],
  ["b2", False], ["b2", True],  ["b2", False]
]
unhealthy_threshold = 2, healthy_threshold = 2
输出: {"b1": "unhealthy", "b2": "healthy"}
```""",
                    "glossary_en": {
                        "flapping": "Rapid oscillation between healthy and unhealthy states caused by noisy health checks.",
                        "hysteresis": "Requiring separate consecutive failure and recovery thresholds to stabilize state transitions.",
                    },
                    "glossary_zh": {
                        "状态抖动 (Flapping)": "因探针噪声导致实例在健康与不健康之间高频反复切换。",
                        "迟滞阈值": "通过分别设置连续失败阈值与连续恢复阈值来抑制状态抖动的设计。",
                    },
                    "reading_traps": [
                        "A single failed probe while recovering resets consec_pass back to 0",
                        "Ignore probes targeting unknown backend IDs not listed in backends",
                        "Include backends that never appeared in probes with their initial 'healthy' state",
                    ],
                    "entry_function": {
                        "python": "evaluate_backend_health",
                        "javascript": "evaluateBackendHealth",
                        "typescript": "evaluateBackendHealth",
                    },
                    "starter_code": {
                        "python": """def evaluate_backend_health(
    backends: list[str],
    probes: list[list],
    unhealthy_threshold: int,
    healthy_threshold: int,
) -> dict[str, str]:
    # Write your solution here
    pass
""",
                        "javascript": """function evaluateBackendHealth(backends, probes, unhealthyThreshold, healthyThreshold) {
  // Write your solution here
}
""",
                        "typescript": """function evaluateBackendHealth(
  backends: string[],
  probes: [string, boolean][],
  unhealthyThreshold: number,
  healthyThreshold: number
): Record<string, string> {
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def evaluate_backend_health(
    backends: list[str],
    probes: list[list],
    unhealthy_threshold: int,
    healthy_threshold: int,
) -> dict[str, str]:
    state = {b: "healthy" for b in backends}
    fails = {b: 0 for b in backends}
    passes = {b: 0 for b in backends}

    for bid, ok in probes:
        if bid not in state:
            continue
        if ok:
            passes[bid] += 1
            fails[bid] = 0
            if state[bid] == "unhealthy" and passes[bid] >= healthy_threshold:
                state[bid] = "healthy"
        else:
            fails[bid] += 1
            passes[bid] = 0
            if state[bid] == "healthy" and fails[bid] >= unhealthy_threshold:
                state[bid] = "unhealthy"

    return state
""",
                        "javascript": """function evaluateBackendHealth(backends, probes, unhealthyThreshold, healthyThreshold) {
  const state = {};
  const fails = {};
  const passes = {};
  for (const b of backends) {
    state[b] = "healthy";
    fails[b] = 0;
    passes[b] = 0;
  }
  for (const [bid, ok] of probes) {
    if (!Object.prototype.hasOwnProperty.call(state, bid)) continue;
    if (ok) {
      passes[bid] += 1;
      fails[bid] = 0;
      if (state[bid] === "unhealthy" && passes[bid] >= healthyThreshold) {
        state[bid] = "healthy";
      }
    } else {
      fails[bid] += 1;
      passes[bid] = 0;
      if (state[bid] === "healthy" && fails[bid] >= unhealthyThreshold) {
        state[bid] = "unhealthy";
      }
    }
  }
  return state;
}
""",
                        "typescript": """function evaluateBackendHealth(
  backends: string[],
  probes: [string, boolean][],
  unhealthyThreshold: number,
  healthyThreshold: number
): Record<string, string> {
  const state: Record<string, string> = {};
  const fails: Record<string, number> = {};
  const passes: Record<string, number> = {};
  for (const b of backends) {
    state[b] = "healthy";
    fails[b] = 0;
    passes[b] = 0;
  }
  for (const [bid, ok] of probes) {
    if (!Object.prototype.hasOwnProperty.call(state, bid)) continue;
    if (ok) {
      passes[bid] += 1;
      fails[bid] = 0;
      if (state[bid] === "unhealthy" && passes[bid] >= healthyThreshold) {
        state[bid] = "healthy";
      }
    } else {
      fails[bid] += 1;
      passes[bid] = 0;
      if (state[bid] === "healthy" && fails[bid] >= unhealthyThreshold) {
        state[bid] = "unhealthy";
      }
    }
  }
  return state;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "consecutive_fail_and_flapping_resistance",
                            "args": [
                                ["b1", "b2", "b3"],
                                [
                                    ["b1", False], ["b1", False], ["b1", True],
                                    ["b2", False], ["b2", True], ["b2", False],
                                    ["unknown", False], ["unknown", False],
                                ],
                                2,
                                2,
                            ],
                            "expected": {"b1": "unhealthy", "b2": "healthy", "b3": "healthy"},
                        },
                        {
                            "name": "full_recovery_after_consecutive_passes",
                            "args": [
                                ["b1"],
                                [["b1", False], ["b1", False], ["b1", True], ["b1", True]],
                                2,
                                2,
                            ],
                            "expected": {"b1": "healthy"},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "interrupted_recovery_resets_pass_streak",
                            "args": [
                                ["b1"],
                                [
                                    ["b1", False], ["b1", False],
                                    ["b1", True], ["b1", True], ["b1", False],
                                    ["b1", True], ["b1", True],
                                ],
                                2,
                                3,
                            ],
                            "expected": {"b1": "unhealthy"},
                        },
                        {
                            "name": "threshold_one_immediate_transitions",
                            "args": [
                                ["a", "b"],
                                [["a", False], ["b", False], ["b", True]],
                                1,
                                1,
                            ],
                            "expected": {"a": "unhealthy", "b": "healthy"},
                        },
                    ],
                    "expected_complexity": {"time": "O(B + P)", "space": "O(B)"},
                    "hint_ladder": [
                        "Track `state`, `consec_fail`, and `consec_pass` per backend initialized from `backends`.",
                        "On a failure reset `consec_pass = 0`; on a success reset `consec_fail = 0`.",
                        "Transition to `'unhealthy'` when `consec_fail >= unhealthy_threshold` and back to `'healthy'` when `consec_pass >= healthy_threshold`.",
                    ],
                    "hint_ladder_zh": [
                        "为每个后端维护 `state`、`consec_fail`、`consec_pass` 三个状态字典。",
                        "失败时将 `consec_pass` 清零，成功时将 `consec_fail` 清零。",
                        "分别在达到 `unhealthy_threshold` 与 `healthy_threshold` 时触发状态切换。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Smooth Weighted Round-Robin Router",
                    "title_zh": "Part 2：面向健康实例的平滑加权轮询路由",
                    "prompt_markdown_en": """### Problem Statement
To distribute load evenly across heterogeneous server capacities without sending bursty back-to-back traffic to the heaviest backend, Nginx popularized **Smooth Weighted Round-Robin (SWRR)**.

Write `route_weighted_requests(backends, request_count)` (JS/TS: `routeWeightedRequests(backends, requestCount)`):
- Each backend in `backends` is `{"id": str, "weight": int, "healthy": bool}`.
- Keep only **active** backends where `healthy` is `True` and `weight > 0` (preserving their original relative order).
- If there are no active backends or `request_count <= 0`, return `[]`.
- Smooth Weighted Round-Robin algorithm:
  - Initialize `current_weight = 0` for each active backend, and let `total_weight = sum(weight of active backends)`.
  - Repeat `request_count` times:
    1. Add each active backend's `weight` to its `current_weight`.
    2. Select the active backend with the **largest `current_weight`** (break ties by **earliest index in `backends`**).
    3. Append the selected backend's `id` to the result and subtract `total_weight` from its `current_weight`.
- Return the list of `request_count` selected backend IDs.

### Example
```text
backends = [
  {"id": "A", "weight": 5, "healthy": True},
  {"id": "B", "weight": 1, "healthy": True},
  {"id": "C", "weight": 1, "healthy": True},
  {"id": "D", "weight": 10, "healthy": False}
]
request_count = 7

Output: ["A", "A", "B", "A", "C", "A", "A"]
```""",
                    "prompt_markdown_zh": """### 题目要求
为了在异构算力后端之间平滑分流、避免把高权重实例的请求集中扎堆打在同一时间片，Nginx 提出了经典的**平滑加权轮询算法（Smooth Weighted Round-Robin, SWRR）**。

实现 `route_weighted_requests(backends, request_count)`（JS/TS 为 `routeWeightedRequests(backends, requestCount)`）：
- `backends` 中每项为 `{"id": str, "weight": int, "healthy": bool}`。
- 仅保留 `healthy` 为真且 `weight > 0` 的**可用后端**（保持其在 `backends` 中的原有顺序）。
- 若无可用后端或 `request_count <= 0`，返回 `[]`。
- 平滑加权轮询步骤：
  - 每个可用后端初始 `current_weight = 0`，记 `total_weight` 为全部可用后端的 `weight` 之和。
  - 循环执行 `request_count` 次：
    1. 每个可用后端执行 `current_weight += weight`；
    2. 选出 `current_weight` **最大**的可用后端（并列时取**在输入中出现更靠前**的实例）；
    3. 记录该后端 `id`，并将其 `current_weight -= total_weight`。
- 返回长度为 `request_count` 的路由目标 `id` 列表。

### 示例
```text
backends = [
  {"id": "A", "weight": 5, "healthy": True},
  {"id": "B", "weight": 1, "healthy": True},
  {"id": "C", "weight": 1, "healthy": True},
  {"id": "D", "weight": 10, "healthy": False}
]
request_count = 7

输出: ["A", "A", "B", "A", "C", "A", "A"]
```""",
                    "glossary_en": {
                        "smooth weighted round-robin": "Nginx scheduling algorithm that interleaves high- and low-weight servers evenly rather than sending bursts to one server.",
                        "effective weight": "Per-server proportional capacity share used to compute routing frequency.",
                    },
                    "glossary_zh": {
                        "平滑加权轮询": "Nginx 经典加权调度算法，将不同权重后端交错均匀打散，避免高权重节点短时过载。",
                        "权重配比": "各后端依据算力大小分配的流量比例系数。",
                    },
                    "reading_traps": [
                        "Exclude BOTH unhealthy backends AND backends with weight <= 0 before computing total_weight",
                        "Tie-break strictly by earliest original order (use strictly '>' when scanning left-to-right)",
                        "Subtract total_weight ONLY from the selected backend, while adding each backend's own weight to ALL active backends on every request",
                    ],
                    "entry_function": {
                        "python": "route_weighted_requests",
                        "javascript": "routeWeightedRequests",
                        "typescript": "routeWeightedRequests",
                    },
                    "starter_code": {
                        "python": """def route_weighted_requests(backends: list[dict], request_count: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function routeWeightedRequests(backends, requestCount) {
  // Write your solution here
}
""",
                        "typescript": """function routeWeightedRequests(
  backends: Array<{ id: string; weight: number; healthy: boolean }>,
  requestCount: number
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def route_weighted_requests(backends: list[dict], request_count: int) -> list[str]:
    active = [
        {"id": b["id"], "weight": b["weight"], "cw": 0}
        for b in backends
        if b.get("healthy") and b.get("weight", 0) > 0
    ]
    if not active or request_count <= 0:
        return []

    total_weight = sum(b["weight"] for b in active)
    routed: list[str] = []
    for _ in range(request_count):
        best = active[0]
        for b in active:
            b["cw"] += b["weight"]
            if b["cw"] > best["cw"]:
                best = b
        routed.append(best["id"])
        best["cw"] -= total_weight
    return routed
""",
                        "javascript": """function routeWeightedRequests(backends, requestCount) {
  const active = backends
    .filter((b) => b.healthy && b.weight > 0)
    .map((b) => ({ id: b.id, weight: b.weight, cw: 0 }));
  if (!active.length || requestCount <= 0) return [];

  const totalWeight = active.reduce((acc, b) => acc + b.weight, 0);
  const routed = [];
  for (let i = 0; i < requestCount; i++) {
    let best = null;
    for (const b of active) {
      b.cw += b.weight;
      if (best === null || b.cw > best.cw) {
        best = b;
      }
    }
    routed.push(best.id);
    best.cw -= totalWeight;
  }
  return routed;
}
""",
                        "typescript": """function routeWeightedRequests(
  backends: Array<{ id: string; weight: number; healthy: boolean }>,
  requestCount: number
): string[] {
  const active = backends
    .filter((b) => b.healthy && b.weight > 0)
    .map((b) => ({ id: b.id, weight: b.weight, cw: 0 }));
  if (!active.length || requestCount <= 0) return [];

  const totalWeight = active.reduce((acc, b) => acc + b.weight, 0);
  const routed: string[] = [];
  for (let i = 0; i < requestCount; i++) {
    let best = active[0];
    for (const b of active) {
      b.cw += b.weight;
      if (b.cw > best.cw) {
        best = b;
      }
    }
    routed.push(best.id);
    best.cw -= totalWeight;
  }
  return routed;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "nginx_smooth_5_1_1_ignores_unhealthy",
                            "args": [
                                [
                                    {"id": "A", "weight": 5, "healthy": True},
                                    {"id": "B", "weight": 1, "healthy": True},
                                    {"id": "C", "weight": 1, "healthy": True},
                                    {"id": "D", "weight": 10, "healthy": False},
                                ],
                                7,
                            ],
                            "expected": ["A", "A", "B", "A", "C", "A", "A"],
                        },
                        {
                            "name": "equal_weights_alternate_in_input_order",
                            "args": [
                                [
                                    {"id": "b1", "weight": 2, "healthy": True},
                                    {"id": "b2", "weight": 2, "healthy": True},
                                ],
                                4,
                            ],
                            "expected": ["b1", "b2", "b1", "b2"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "no_healthy_or_zero_weight_returns_empty",
                            "args": [
                                [
                                    {"id": "a", "weight": 5, "healthy": False},
                                    {"id": "b", "weight": 0, "healthy": True},
                                ],
                                5,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "single_healthy_and_zero_requests",
                            "args": [
                                [
                                    {"id": "only", "weight": 3, "healthy": True},
                                ],
                                3,
                            ],
                            "expected": ["only", "only", "only"],
                        },
                    ],
                    "expected_complexity": {"time": "O(R * B)", "space": "O(B + R)"},
                    "hint_ladder": [
                        "First filter `backends` to only items with `healthy == True` and `weight > 0`, and sum their weights into `total_weight`.",
                        "On each request, add `weight` to `cw` for every active backend in a single pass while tracking the first backend with maximum `cw`.",
                        "Subtract `total_weight` from the winner's `cw` after recording its `id`.",
                    ],
                    "hint_ladder_zh": [
                        "先过滤出 `healthy` 为真且 `weight > 0` 的活跃实例，并算出权重总和 `total_weight`。",
                        "每次请求遍历全部活跃实例累加 `cw += weight`，同时记录第一个达到最大 `cw` 的实例。",
                        "选中后将其 `cw -= total_weight`，循环 `request_count` 次即可。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Canary Traffic Splitter & Automated Rollback",
                    "title_zh": "Part 3：灰度流量分发与自动化熔断回滚模拟",
                    "prompt_markdown_en": """### Problem Statement
During a canary release, your L7 ingress routes a percentage of requests to `"canary"` and monitors canary 5xx responses in real time to trigger an automatic rollback if error rates breach SLO.

Write `simulate_canary_rollout(requests, canary_pct, min_samples, max_error_pct)` (JS/TS: `simulateCanaryRollout(requests, canaryPct, minSamples, maxErrorPct)`):
- Each request in `requests` is `{"id": str, "hash_bucket": int, "canary_status": int, "stable_status": int}` where `hash_bucket` is an integer in `0 .. 99`.
- `canary_pct` (0..100), `min_samples` (`>= 1`), and `max_error_pct` (0..100) are integers.
- Process `requests` sequentially with initial state `rolled_back = False`, `rollback_at_id = None`, `canary_total = 0`, `canary_errors = 0`:
  - If `not rolled_back` and `req["hash_bucket"] < canary_pct`:
    - Route this request to `"canary"`, increment `canary_total`.
    - If `req["canary_status"] >= 500`, increment `canary_errors`.
    - Check rollback condition using **exact integer math**:
      if `canary_total >= min_samples` and `canary_errors * 100 > max_error_pct * canary_total`:
      set `rolled_back = True` and `rollback_at_id = req["id"]` (every subsequent request routes to `"stable"`).
  - Else:
    - Route this request to `"stable"`.
- Return:
```json
{
  "routes": ["canary" | "stable", ...],
  "rolled_back": true/false,
  "rollback_at_id": str | null,
  "canary_total": int,
  "canary_errors": int
}
```

### Example
```text
requests = [
  {"id": "r1", "hash_bucket": 5,  "canary_status": 500, "stable_status": 200},
  {"id": "r2", "hash_bucket": 50, "canary_status": 200, "stable_status": 200},
  {"id": "r3", "hash_bucket": 10, "canary_status": 200, "stable_status": 200},
  {"id": "r4", "hash_bucket": 15, "canary_status": 503, "stable_status": 200},
  {"id": "r5", "hash_bucket": 5,  "canary_status": 200, "stable_status": 200}
]
canary_pct = 20, min_samples = 3, max_error_pct = 50

r1 -> canary (1/1 err, < min_samples=3, no rollback yet)
r2 -> stable (bucket 50 >= 20)
r3 -> canary (1/2 err, < 3)
r4 -> canary (2/3 err = 66.7% > 50% -> ROLLBACK at r4!)
r5 -> stable (rolled back)
Output: {"routes": ["canary", "stable", "canary", "canary", "stable"], "rolled_back": True, "rollback_at_id": "r4", "canary_total": 3, "canary_errors": 2}
```""",
                    "prompt_markdown_zh": """### 题目要求
灰度发布期间，七层网关按比例将流量切往 `"canary"`，并实时统计灰度 5xx 错误率；一旦超过门槛立即自动回滚，将后续流量全部切回 `"stable"`。

实现 `simulate_canary_rollout(requests, canary_pct, min_samples, max_error_pct)`（JS/TS 为 `simulateCanaryRollout(requests, canaryPct, minSamples, maxErrorPct)`）：
- `requests` 中每项为 `{"id": str, "hash_bucket": int, "canary_status": int, "stable_status": int}`，`hash_bucket` 取值 `0 .. 99`。
- `canary_pct`（0..100）、`min_samples`（`>= 1`）、`max_error_pct`（0..100）均为整数。
- 初始 `rolled_back = False`、`rollback_at_id = None`、`canary_total = 0`、`canary_errors = 0`，按顺序处理请求：
  - 若 `not rolled_back` 且 `req["hash_bucket"] < canary_pct`：
    - 路由至 `"canary"`，`canary_total += 1`；
    - 若 `req["canary_status"] >= 500`，`canary_errors += 1`；
    - 使用**精确整数乘法**判定回滚：若 `canary_total >= min_samples` 且 `canary_errors * 100 > max_error_pct * canary_total`（严格大于），则置 `rolled_back = True` 并记录 `rollback_at_id = req["id"]`（此后所有请求全部路由至 `"stable"`）。
  - 否则路由至 `"stable"`。
- 返回字典：
```json
{
  "routes": ["canary" | "stable", ...],
  "rolled_back": true/false,
  "rollback_at_id": str | null,
  "canary_total": int,
  "canary_errors": int
}
```

### 示例
```text
canary_pct = 20, min_samples = 3, max_error_pct = 50
r1(bucket=5, 500) -> canary (1/1, 未达最小样本3)
r2(bucket=50)     -> stable
r3(bucket=10, 200)-> canary (1/2)
r4(bucket=15, 503)-> canary (2/3 = 66.7% > 50% -> 在 r4 触发回滚!)
r5(bucket=5, 200) -> stable (已回滚)
```""",
                    "glossary_en": {
                        "hash bucket": "Deterministic 0..99 integer derived from hashing a user/request key for percentage traffic splitting.",
                        "automated rollback": "Circuit-breaking mechanism shifting 100% of traffic back to stable when canary SLO is breached.",
                    },
                    "glossary_zh": {
                        "哈希分桶": "对用户或请求键取哈希映射得到的 0..99 整数，用于按百分比稳定切流。",
                        "自动回滚": "当灰度版本错误率突破 SLO 门限时自动将全部流量切回稳定版的熔断机制。",
                    },
                    "reading_traps": [
                        "Strict inequality: error ratio MUST strictly exceed max_error_pct (`canary_errors * 100 > max_error_pct * canary_total`)",
                        "Only 5xx (`canary_status >= 500`) counts as an error—4xx client errors do NOT increment canary_errors",
                        "Never trigger rollback before canary_total reaches min_samples, even if early requests are 100% 5xx",
                    ],
                    "entry_function": {
                        "python": "simulate_canary_rollout",
                        "javascript": "simulateCanaryRollout",
                        "typescript": "simulateCanaryRollout",
                    },
                    "starter_code": {
                        "python": """def simulate_canary_rollout(
    requests: list[dict],
    canary_pct: int,
    min_samples: int,
    max_error_pct: int,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateCanaryRollout(requests, canaryPct, minSamples, maxErrorPct) {
  // Write your solution here
}
""",
                        "typescript": """function simulateCanaryRollout(
  requests: Array<{ id: string; hash_bucket: number; canary_status: number; stable_status: number }>,
  canaryPct: number,
  minSamples: number,
  maxErrorPct: number
): {
  routes: string[];
  rolled_back: boolean;
  rollback_at_id: string | null;
  canary_total: number;
  canary_errors: number;
} {
  return { routes: [], rolled_back: false, rollback_at_id: null, canary_total: 0, canary_errors: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def simulate_canary_rollout(
    requests: list[dict],
    canary_pct: int,
    min_samples: int,
    max_error_pct: int,
) -> dict:
    routes: list[str] = []
    rolled_back = False
    rollback_at_id = None
    canary_total = 0
    canary_errors = 0

    for req in requests:
        if not rolled_back and req["hash_bucket"] < canary_pct:
            routes.append("canary")
            canary_total += 1
            if req["canary_status"] >= 500:
                canary_errors += 1
            if canary_total >= min_samples and canary_errors * 100 > max_error_pct * canary_total:
                rolled_back = True
                rollback_at_id = req["id"]
        else:
            routes.append("stable")

    return {
        "routes": routes,
        "rolled_back": rolled_back,
        "rollback_at_id": rollback_at_id,
        "canary_total": canary_total,
        "canary_errors": canary_errors,
    }
""",
                        "javascript": """function simulateCanaryRollout(requests, canaryPct, minSamples, maxErrorPct) {
  const routes = [];
  let rolledBack = false;
  let rollbackAtId = null;
  let canaryTotal = 0;
  let canaryErrors = 0;

  for (const req of requests) {
    if (!rolledBack && req.hash_bucket < canaryPct) {
      routes.push("canary");
      canaryTotal += 1;
      if (req.canary_status >= 500) canaryErrors += 1;
      if (canaryTotal >= minSamples && canaryErrors * 100 > maxErrorPct * canaryTotal) {
        rolledBack = true;
        rollbackAtId = req.id;
      }
    } else {
      routes.push("stable");
    }
  }

  return {
    routes,
    rolled_back: rolledBack,
    rollback_at_id: rollbackAtId,
    canary_total: canaryTotal,
    canary_errors: canaryErrors,
  };
}
""",
                        "typescript": """function simulateCanaryRollout(
  requests: Array<{ id: string; hash_bucket: number; canary_status: number; stable_status: number }>,
  canaryPct: number,
  minSamples: number,
  maxErrorPct: number
): {
  routes: string[];
  rolled_back: boolean;
  rollback_at_id: string | null;
  canary_total: number;
  canary_errors: number;
} {
  const routes: string[] = [];
  let rolledBack = false;
  let rollbackAtId: string | null = null;
  let canaryTotal = 0;
  let canaryErrors = 0;

  for (const req of requests) {
    if (!rolledBack && req.hash_bucket < canaryPct) {
      routes.push("canary");
      canaryTotal += 1;
      if (req.canary_status >= 500) canaryErrors += 1;
      if (canaryTotal >= minSamples && canaryErrors * 100 > maxErrorPct * canaryTotal) {
        rolledBack = true;
        rollbackAtId = req.id;
      }
    } else {
      routes.push("stable");
    }
  }

  return {
    routes,
    rolled_back: rolledBack,
    rollback_at_id: rollbackAtId,
    canary_total: canaryTotal,
    canary_errors: canaryErrors,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "waits_for_min_samples_then_rolls_back",
                            "args": [
                                [
                                    {"id": "r1", "hash_bucket": 5, "canary_status": 500, "stable_status": 200},
                                    {"id": "r2", "hash_bucket": 50, "canary_status": 200, "stable_status": 200},
                                    {"id": "r3", "hash_bucket": 10, "canary_status": 200, "stable_status": 200},
                                    {"id": "r4", "hash_bucket": 15, "canary_status": 503, "stable_status": 200},
                                    {"id": "r5", "hash_bucket": 5, "canary_status": 200, "stable_status": 200},
                                ],
                                20,
                                3,
                                50,
                            ],
                            "expected": {
                                "routes": ["canary", "stable", "canary", "canary", "stable"],
                                "rolled_back": True,
                                "rollback_at_id": "r4",
                                "canary_total": 3,
                                "canary_errors": 2,
                            },
                        },
                        {
                            "name": "exact_threshold_and_4xx_do_not_rollback",
                            "args": [
                                [
                                    {"id": "r1", "hash_bucket": 0, "canary_status": 404, "stable_status": 200},
                                    {"id": "r2", "hash_bucket": 9, "canary_status": 500, "stable_status": 200},
                                    {"id": "r3", "hash_bucket": 10, "canary_status": 500, "stable_status": 200},
                                ],
                                10,
                                2,
                                50,
                            ],
                            "expected": {
                                "routes": ["canary", "canary", "stable"],
                                "rolled_back": False,
                                "rollback_at_id": None,
                                "canary_total": 2,
                                "canary_errors": 1,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "zero_canary_pct_routes_all_stable",
                            "args": [
                                [
                                    {"id": "r1", "hash_bucket": 0, "canary_status": 500, "stable_status": 200},
                                ],
                                0,
                                1,
                                0,
                            ],
                            "expected": {
                                "routes": ["stable"],
                                "rolled_back": False,
                                "rollback_at_id": None,
                                "canary_total": 0,
                                "canary_errors": 0,
                            },
                        },
                        {
                            "name": "immediate_rollback_with_zero_error_budget",
                            "args": [
                                [
                                    {"id": "r1", "hash_bucket": 99, "canary_status": 502, "stable_status": 200},
                                    {"id": "r2", "hash_bucket": 0, "canary_status": 200, "stable_status": 200},
                                ],
                                100,
                                1,
                                0,
                            ],
                            "expected": {
                                "routes": ["canary", "stable"],
                                "rolled_back": True,
                                "rollback_at_id": "r1",
                                "canary_total": 1,
                                "canary_errors": 1,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Route to `'canary'` only while `not rolled_back` and `hash_bucket < canary_pct`.",
                        "Increment `canary_errors` only when `canary_status >= 500`.",
                        "Use exact integer comparison `canary_errors * 100 > max_error_pct * canary_total` after checking `canary_total >= min_samples`.",
                    ],
                    "hint_ladder_zh": [
                        "仅在未回滚且 `hash_bucket < canary_pct` 时路由至 `'canary'`。",
                        "仅当 `canary_status >= 500` 时累加 `canary_errors`。",
                        "在满足 `canary_total >= min_samples` 后，用精确整数判断 `canary_errors * 100 > max_error_pct * canary_total` 决定是否触发回滚。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 5 (Mid): On-Call Shift Rotation, Override Resolver & Escalation Policy
    # =========================================================================
    {
        "slug": "devops-oncall-rotation-mid",
        "title": "On-Call Shift Rotation, Override Resolver & Escalation Policy",
        "domain": "devops",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "On-Call Shift Rotation, Override Resolver & Escalation Policy",
            "title_zh": "值班排班表展开、临时替班合并与升级告警路由",
            "domain": "devops",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Compute cyclic on-call schedules, carve and coalesce temporary shift overrides, and simulate multi-tier incident escalation policies with ACK and timeout handling.",
            "summary_zh": "实现循环值班排班表查询、临时替班区间切分与合并，以及支持超时升级与响应确认的多级告警策略模拟器。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Incident Command (ICS) & Blameless Postmortems",
                    "topic_zh": "事故指挥体系（ICS）与无指责复盘文化",
                    "prompt_en": "A SEV-1 checkout outage occurs at 2 AM and 15 engineers jump into the same Slack channel making conflicting database changes. How do you structure Incident Command roles during an active outage, and how do you run a blameless postmortem whose action items actually get completed?",
                    "prompt_zh": "凌晨两点发生核心结账链路 SEV-1 故障，15 名工程师涌入同一个 Slack 频道各自操作数据库导致冲突。如何在事故响应中建立清晰的指挥角色？又如何确保无指责复盘（Blameless Postmortem）的改进项真正落地？",
                    "key_points": [
                        "Separate Incident Commander (IC, coordinates without typing commands), Operations Lead (executes mitigation), and Communications Lead (updates status page/stakeholders)",
                        "Focus on rapid mitigation (rollback, failover, feature-flag disable) before deep root-cause forensics",
                        "Blameless postmortems examine why systems/guardrails allowed human error rather than punishing individuals—blame suppresses transparency",
                        "Tie P0/P1 postmortem action items to owners, deadlines, and sprint capacity review (e.g., error-budget freeze if reliability work stalls)",
                    ],
                    "follow_ups": [
                        "How do you prevent 'repeat incidents' when teams close postmortems with vague action items like 'be more careful next time'?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Follow-the-Sun On-Call Rotations & Alert Fatigue Reduction",
                    "topic_zh": "日不落值班轮换与告警疲劳治理",
                    "prompt_en": "Your SRE team is burning out from 40+ nightly pages, half of which self-resolve before anyone opens a laptop. How would you redesign alerting rules and adopt a follow-the-sun rotation to protect responder health?",
                    "prompt_zh": "SRE 团队因每晚 40 多次告警濒临倦怠，其中一半告警在打开电脑前就自行恢复了。你如何重构告警规则并引入“日不落（Follow-the-Sun）”值班机制来消除告警疲劳？",
                    "key_points": [
                        "Page only on urgent, actionable user-facing symptoms (multi-window SLO burn-rate alerts), demoting non-urgent cause alerts (e.g., single-pod CPU spike) to tickets",
                        "Audit weekly alert-to-action ratio and delete/tune noisy monitors that produce zero remediation",
                        "Follow-the-sun hands off primary on-call across daytime regions (e.g., US -> APAC -> EU) with structured handoff notes and runbook links",
                        "Track on-call load metrics (off-hours pages per shift) and compensate or pause feature work when page load exceeds team thresholds",
                    ],
                    "follow_ups": [
                        "What are the hardest operational challenges during shift handoff in a follow-the-sun rotation when a SEV-1 incident is still ongoing?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Cyclic Rotation On-Call Lookup",
                    "title_zh": "Part 1：循环排班表的任意时刻值班人查询",
                    "prompt_markdown_en": """### Background
Your incident management platform schedules engineers in a fixed cyclic rotation starting at a given Unix timestamp.

### Problem Statement
Write `resolve_primary_oncall(roster, start_ts, shift_duration, queries)` (JS/TS: `resolvePrimaryOncall(roster, startTs, shiftDuration, queries)`):
- `roster`: ordered list of engineer names `[e_0, e_1, ..., e_{k-1}]`.
- Starting at `start_ts` (inclusive), each shift lasts `shift_duration` seconds (`shift_duration > 0`) as half-open intervals `[start_ts + i * shift_duration, start_ts + (i + 1) * shift_duration)`.
- Shift `i` is assigned to `roster[i % len(roster)]`.
- For each query timestamp `q` in `queries`:
  - If `roster` is empty OR `q < start_ts`, the result is `None` (`null` in JS/TS).
  - Otherwise, return the name of the engineer on call at timestamp `q`.
- Return a list of results aligned 1-to-1 with `queries`.

### Example
```text
roster = ["Alice", "Bob", "Cara"]
start_ts = 1000, shift_duration = 100
queries = [999, 1000, 1099, 1100, 1300, 1550]

Output: [None, "Alice", "Alice", "Bob", "Alice", "Cara"]
```""",
                    "prompt_markdown_zh": """### 背景
值班调度系统从指定 Unix 时间戳开始，按固定班次时长在值班名单中循环排班。

### 题目要求
实现 `resolve_primary_oncall(roster, start_ts, shift_duration, queries)`（JS/TS 为 `resolvePrimaryOncall(roster, startTs, shiftDuration, queries)`）：
- `roster` 为有序值班工程师名单 `[e_0, e_1, ..., e_{k-1}]`。
- 从 `start_ts`（包含）开始，每班时长为 `shift_duration` 秒（`shift_duration > 0`），第 `i` 班对应左闭右开区间 `[start_ts + i * shift_duration, start_ts + (i + 1) * shift_duration)`，由 `roster[i % len(roster)]` 值班。
- 对 `queries` 中的每个查询时间戳 `q`：
  - 若 `roster` 为空或 `q < start_ts`，返回 `None`（JS/TS 为 `null`）。
  - 否则返回时刻 `q` 正在值班的工程师姓名。
- 返回与 `queries` 一一对应的结果列表。

### 示例
```text
roster = ["Alice", "Bob", "Cara"]
start_ts = 1000, shift_duration = 100
queries = [999, 1000, 1099, 1100, 1300, 1550]

输出: [None, "Alice", "Alice", "Bob", "Alice", "Cara"]
```""",
                    "glossary_en": {
                        "half-open interval": "Range `[start, end)` that includes `start` and excludes `end`, ensuring clean zero-overlap shift handoffs.",
                        "cyclic rotation": "Repeating sequence wrapping from the last engineer back to the first.",
                    },
                    "glossary_zh": {
                        "左闭右开区间": "包含起始时刻 `start`、不包含结束时刻 `end` 的区间 `[start, end)`，确保交接班无缝且不重叠。",
                        "循环排班": "从名单末尾回到首位周而复始的轮班机制。",
                    },
                    "reading_traps": [
                        "At exact handoff boundary `start_ts + shift_duration`, the NEW engineer is on call (half-open intervals)",
                        "Timestamps strictly before `start_ts` must return None/null (do NOT wrap backwards with negative modulo!)",
                        "In JS/TS use `Math.floor((q - startTs) / shiftDuration)` for integer division",
                    ],
                    "entry_function": {
                        "python": "resolve_primary_oncall",
                        "javascript": "resolvePrimaryOncall",
                        "typescript": "resolvePrimaryOncall",
                    },
                    "starter_code": {
                        "python": """def resolve_primary_oncall(
    roster: list[str],
    start_ts: int,
    shift_duration: int,
    queries: list[int],
) -> list[str | None]:
    # Write your solution here
    pass
""",
                        "javascript": """function resolvePrimaryOncall(roster, startTs, shiftDuration, queries) {
  // Write your solution here
}
""",
                        "typescript": """function resolvePrimaryOncall(
  roster: string[],
  startTs: number,
  shiftDuration: number,
  queries: number[]
): Array<string | null> {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def resolve_primary_oncall(
    roster: list[str],
    start_ts: int,
    shift_duration: int,
    queries: list[int],
) -> list[str | None]:
    n = len(roster)
    res: list[str | None] = []
    for q in queries:
        if n == 0 or q < start_ts:
            res.append(None)
        else:
            shift_idx = (q - start_ts) // shift_duration
            res.append(roster[shift_idx % n])
    return res
""",
                        "javascript": """function resolvePrimaryOncall(roster, startTs, shiftDuration, queries) {
  const n = roster.length;
  return queries.map((q) => {
    if (n === 0 || q < startTs) return null;
    const shiftIdx = Math.floor((q - startTs) / shiftDuration);
    return roster[shiftIdx % n];
  });
}
""",
                        "typescript": """function resolvePrimaryOncall(
  roster: string[],
  startTs: number,
  shiftDuration: number,
  queries: number[]
): Array<string | null> {
  const n = roster.length;
  return queries.map((q) => {
    if (n === 0 || q < startTs) return null;
    const shiftIdx = Math.floor((q - startTs) / shiftDuration);
    return roster[shiftIdx % n];
  });
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "handoff_boundaries_and_pre_start",
                            "args": [["Alice", "Bob", "Cara"], 1000, 100, [999, 1000, 1099, 1100, 1300, 1550]],
                            "expected": [None, "Alice", "Alice", "Bob", "Alice", "Cara"],
                        },
                        {
                            "name": "large_timestamp_many_cycles",
                            "args": [["E1", "E2"], 0, 86400, [0, 86400, 86400 * 101 + 50]],
                            "expected": ["E1", "E2", "E2"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_roster_returns_nulls",
                            "args": [[], 100, 60, [100, 200]],
                            "expected": [None, None],
                        },
                        {
                            "name": "single_engineer_and_empty_queries",
                            "args": [["Solo"], 50, 10, []],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(Q)", "space": "O(Q)"},
                    "hint_ladder": [
                        "Check `len(roster) == 0` or `q < start_ts` first and return `None`/`null`.",
                        "Compute `shift_idx = (q - start_ts) // shift_duration` (or `Math.floor(...)` in JS/TS).",
                        "Index into the cyclic roster with `roster[shift_idx % len(roster)]`.",
                    ],
                    "hint_ladder_zh": [
                        "优先判断 `roster` 为空或 `q < start_ts`，直接返回 `None`/`null`。",
                        "计算班次序号 `shift_idx = (q - start_ts) // shift_duration`（JS/TS 用 `Math.floor`）。",
                        "通过 `roster[shift_idx % len(roster)]` 在 O(1) 内定位当前值班人。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Merge & Carve Temporary Shift Overrides",
                    "title_zh": "Part 2：临时替班区间切分与相邻班次合并",
                    "prompt_markdown_en": """### Problem Statement
Engineers frequently swap partial shifts by adding temporary **overrides** `[start, end, override_user]` that carve out and replace parts of the base schedule.

Write `apply_shift_overrides(base_shifts, overrides)` (JS/TS: `applyShiftOverrides(baseShifts, overrides)`):
- Both `base_shifts` and `overrides` are lists of 3-element intervals `[start, end, user]` representing half-open time ranges `[start, end)` with `start < end`.
- `base_shifts` are non-overlapping and sorted by `start`.
- Apply `base_shifts` first, then apply each interval in `overrides` **in order**:
  - An override replaces whoever was scheduled during `[start, end)` (including overwriting earlier overrides if two overrides overlap, and filling any uncovered gaps during `[start, end)`).
- Finally, **coalesce** any directly adjacent intervals (`prev_end == next_start`) assigned to the **same `user`** into one continuous interval.
- Return the resulting sorted list of `[start, end, user]` intervals.

### Example
```text
base_shifts = [[0, 100, "Alice"], [100, 200, "Bob"]]
overrides = [[30, 60, "Cara"]]
Output: [[0, 30, "Alice"], [30, 60, "Cara"], [60, 100, "Alice"], [100, 200, "Bob"]]

base_shifts = [[0, 100, "Alice"], [100, 200, "Bob"]]
overrides = [[80, 150, "Bob"]]
Output: [[0, 80, "Alice"], [80, 200, "Bob"]]  # Adjacent Bob intervals merged!
```""",
                    "prompt_markdown_zh": """### 题目要求
值班工程师经常通过提交临时**替班记录（Override）** `[start, end, override_user]` 来切分并接管基础排班表的某一段时间。

实现 `apply_shift_overrides(base_shifts, overrides)`（JS/TS 为 `applyShiftOverrides(baseShifts, overrides)`）：
- `base_shifts` 与 `overrides` 均为三元组列表 `[start, end, user]`，表示左闭右开时间段 `[start, end)`（`start < end`）。
- `base_shifts` 内部互不重叠且按 `start` 升序排列。
- 先铺设 `base_shifts`，再按给定顺序依次应用 `overrides`：
  - 每条替班记录覆盖 `[start, end)` 内原有的值班人（若多条替班重叠，**后出现**的替班覆盖先前的替班；若覆盖空隙也会填入值班人）。
- 最后将所有**紧邻**（`prev_end == next_start`）且**值班人相同**的区间合并为一个连续区间。
- 按 `start` 升序返回最终的 `[start, end, user]` 列表。

### 示例
```text
base_shifts = [[0, 100, "Alice"], [100, 200, "Bob"]]
overrides = [[30, 60, "Cara"]]
输出: [[0, 30, "Alice"], [30, 60, "Cara"], [60, 100, "Alice"], [100, 200, "Bob"]]

base_shifts = [[0, 100, "Alice"], [100, 200, "Bob"]]
overrides = [[80, 150, "Bob"]]
输出: [[0, 80, "Alice"], [80, 200, "Bob"]]  # 相邻同人区间合并！
```""",
                    "glossary_en": {
                        "coordinate compression": "Collecting all distinct interval endpoints to partition the timeline into atomic elementary segments.",
                        "coalescing": "Merging contiguous adjacent segments that share the same assigned owner.",
                    },
                    "glossary_zh": {
                        "坐标离散化": "收集所有区间端点将时间轴切分为互不重叠的原子小段，简化区间覆盖逻辑。",
                        "相邻合并": "将首尾相接且归属同一值班人的相邻时间段合并为一段。",
                    },
                    "reading_traps": [
                        "Later overrides in the overrides list take precedence over earlier overrides when they overlap",
                        "Coalesce adjacent intervals with the SAME user only when prev_end == next_start (preserve gaps where nobody is scheduled!)",
                        "In JS/TS sort numeric timestamps with `(a, b) => a - b`, not default string sort",
                    ],
                    "entry_function": {
                        "python": "apply_shift_overrides",
                        "javascript": "applyShiftOverrides",
                        "typescript": "applyShiftOverrides",
                    },
                    "starter_code": {
                        "python": """def apply_shift_overrides(base_shifts: list[list], overrides: list[list]) -> list[list]:
    # Write your solution here
    pass
""",
                        "javascript": """function applyShiftOverrides(baseShifts, overrides) {
  // Write your solution here
}
""",
                        "typescript": """function applyShiftOverrides(
  baseShifts: [number, number, string][],
  overrides: [number, number, string][]
): [number, number, string][] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def apply_shift_overrides(base_shifts: list[list], overrides: list[list]) -> list[list]:
    pts_set: set[int] = set()
    for s, e, _ in base_shifts:
        if s < e:
            pts_set.add(s)
            pts_set.add(e)
    for s, e, _ in overrides:
        if s < e:
            pts_set.add(s)
            pts_set.add(e)

    pts = sorted(pts_set)
    if len(pts) < 2:
        return []

    idx_map = {t: i for i, t in enumerate(pts)}
    owner: list[str | None] = [None] * (len(pts) - 1)

    for s, e, user in base_shifts:
        if s < e:
            for i in range(idx_map[s], idx_map[e]):
                owner[i] = user
    for s, e, user in overrides:
        if s < e:
            for i in range(idx_map[s], idx_map[e]):
                owner[i] = user

    merged: list[list] = []
    for i, user in enumerate(owner):
        if user is None:
            continue
        start, end = pts[i], pts[i + 1]
        if merged and merged[-1][2] == user and merged[-1][1] == start:
            merged[-1][1] = end
        else:
            merged.append([start, end, user])
    return merged
""",
                        "javascript": """function applyShiftOverrides(baseShifts, overrides) {
  const ptsSet = new Set();
  for (const [s, e] of baseShifts) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  for (const [s, e] of overrides) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  const pts = [...ptsSet].sort((a, b) => a - b);
  if (pts.length < 2) return [];

  const idxMap = new Map();
  pts.forEach((t, i) => idxMap.set(t, i));
  const owner = new Array(pts.length - 1).fill(null);

  for (const [s, e, user] of baseShifts) {
    if (s < e) {
      for (let i = idxMap.get(s); i < idxMap.get(e); i++) owner[i] = user;
    }
  }
  for (const [s, e, user] of overrides) {
    if (s < e) {
      for (let i = idxMap.get(s); i < idxMap.get(e); i++) owner[i] = user;
    }
  }

  const merged = [];
  for (let i = 0; i < owner.length; i++) {
    const user = owner[i];
    if (user === null) continue;
    const start = pts[i];
    const end = pts[i + 1];
    if (merged.length && merged[merged.length - 1][2] === user && merged[merged.length - 1][1] === start) {
      merged[merged.length - 1][1] = end;
    } else {
      merged.push([start, end, user]);
    }
  }
  return merged;
}
""",
                        "typescript": """function applyShiftOverrides(
  baseShifts: [number, number, string][],
  overrides: [number, number, string][]
): [number, number, string][] {
  const ptsSet = new Set<number>();
  for (const [s, e] of baseShifts) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  for (const [s, e] of overrides) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  const pts = [...ptsSet].sort((a, b) => a - b);
  if (pts.length < 2) return [];

  const idxMap = new Map<number, number>();
  pts.forEach((t, i) => idxMap.set(t, i));
  const owner: Array<string | null> = new Array(pts.length - 1).fill(null);

  for (const [s, e, user] of baseShifts) {
    if (s < e) {
      for (let i = idxMap.get(s)!; i < idxMap.get(e)!; i++) owner[i] = user;
    }
  }
  for (const [s, e, user] of overrides) {
    if (s < e) {
      for (let i = idxMap.get(s)!; i < idxMap.get(e)!; i++) owner[i] = user;
    }
  }

  const merged: [number, number, string][] = [];
  for (let i = 0; i < owner.length; i++) {
    const user = owner[i];
    if (user === null) continue;
    const start = pts[i];
    const end = pts[i + 1];
    if (merged.length && merged[merged.length - 1][2] === user && merged[merged.length - 1][1] === start) {
      merged[merged.length - 1][1] = end;
    } else {
      merged.push([start, end, user]);
    }
  }
  return merged;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "override_carves_middle_of_base_shift",
                            "args": [
                                [[0, 100, "Alice"], [100, 200, "Bob"]],
                                [[30, 60, "Cara"]],
                            ],
                            "expected": [[0, 30, "Alice"], [30, 60, "Cara"], [60, 100, "Alice"], [100, 200, "Bob"]],
                        },
                        {
                            "name": "override_coalesces_with_adjacent_same_user",
                            "args": [
                                [[0, 100, "Alice"], [100, 200, "Bob"]],
                                [[80, 150, "Bob"]],
                            ],
                            "expected": [[0, 80, "Alice"], [80, 200, "Bob"]],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "later_overlapping_override_wins",
                            "args": [
                                [[0, 100, "Alice"]],
                                [[20, 80, "Bob"], [40, 60, "Cara"], [50, 90, "Dan"]],
                            ],
                            "expected": [[0, 20, "Alice"], [20, 40, "Bob"], [40, 50, "Cara"], [50, 90, "Dan"], [90, 100, "Alice"]],
                        },
                        {
                            "name": "preserves_uncovered_gap_and_coalesces_base",
                            "args": [
                                [[0, 50, "A"], [50, 100, "A"], [150, 200, "A"]],
                                [],
                            ],
                            "expected": [[0, 100, "A"], [150, 200, "A"]],
                        },
                    ],
                    "expected_complexity": {"time": "O((B + O)^2)", "space": "O(B + O)"},
                    "hint_ladder": [
                        "Collect all distinct `start` and `end` timestamps from `base_shifts` and `overrides`, and sort them into `pts`.",
                        "Paint an `owner` array over elementary segments `[pts[i], pts[i+1])`: first apply `base_shifts`, then apply `overrides` in order.",
                        "Sweep `owner` left-to-right, skipping `None` gaps and merging consecutive segments that touch (`prev_end == start`) and share the same `user`.",
                    ],
                    "hint_ladder_zh": [
                        "将 `base_shifts` 和 `overrides` 中的全部端点收集去重并按数值升序排序得到 `pts`。",
                        "对每个原子区间 `[pts[i], pts[i+1])` 维护归属人 `owner[i]`，先涂抹 `base_shifts`，再按顺序涂抹 `overrides`。",
                        "最后线性扫描 `owner`，跳过空隙，将紧邻且值班人相同的区间合并即可。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Multi-Tier Escalation Policy Simulator",
                    "title_zh": "Part 3：多级值班升级告警策略模拟器",
                    "prompt_markdown_en": """### Problem Statement
When a critical alert fires, your paging engine walks through an escalation policy (Primary -> Secondary -> Manager), repeating up to `max_cycles` cycles until an already-paged responder acknowledges (`ACK`) the incident.

Write `simulate_escalation(tiers, incident_ts, ack_events, max_cycles)` (JS/TS: `simulateEscalation(tiers, incidentTs, ackEvents, maxCycles)`):
- `tiers`: ordered list of escalation steps `{"target": str, "timeout": int}` (`timeout > 0`, 1-indexed as `tier = 1, 2, ...`).
- `incident_ts`: Unix timestamp when Tier 1 is first paged.
- `ack_events`: list of `{"target": str, "ts": int}` (not guaranteed to be sorted).
- Simulation rules:
  - If `tiers` is empty or `max_cycles <= 0`, return `{"pages": [], "acknowledged": False, "acked_by": None, "acked_at": None}`.
  - Iterate `cycle` from `1` to `max_cycles`, and within each cycle iterate `tier` from `1` to `len(tiers)` with current timestamp `cur_ts` (starting at `incident_ts`):
    1. Emit a page record `{"ts": cur_ts, "target": target, "tier": tier_num, "cycle": cycle}` and mark `target` as **paged**.
    2. Wait during the half-open timeout window `[cur_ts, cur_ts + timeout)`:
       - An ACK event `e` is **valid** in this window if `cur_ts <= e["ts"] < cur_ts + timeout` AND `e["target"]` has **already been paged** (either in this step or any earlier step).
       - If one or more valid ACKs occur in this window, pick the **earliest** one (tie-break by alphabetically smallest `target`), set `acknowledged = True`, `acked_by = e["target"]`, `acked_at = e["ts"]`, and **stop immediately**.
    3. Otherwise, advance `cur_ts += timeout` and escalate to the next tier (or next cycle).
- Return:
```json
{
  "pages": [{"ts": int, "target": str, "tier": int, "cycle": int}, ...],
  "acknowledged": bool,
  "acked_by": str | null,
  "acked_at": int | null
}
```

### Example
```text
tiers = [{"target": "alice", "timeout": 10}, {"target": "bob", "timeout": 10}]
incident_ts = 100
ack_events = [{"target": "alice", "ts": 114}]
max_cycles = 2

t=100: page alice (tier 1, cycle 1), no ACK in [100, 110).
t=110: page bob   (tier 2, cycle 1); alice (already paged!) ACKs at 114 inside [110, 120) -> stop!
Output:
{
  "pages": [
    {"ts": 100, "target": "alice", "tier": 1, "cycle": 1},
    {"ts": 110, "target": "bob", "tier": 2, "cycle": 1}
  ],
  "acknowledged": True,
  "acked_by": "alice",
  "acked_at": 114
}
```""",
                    "prompt_markdown_zh": """### 题目要求
发生严重告警时，告警引擎按升级策略（一线 -> 二线 -> 主管）依次呼呼值班人，最多循环 `max_cycles` 轮，直到某位已被呼叫的响应人发送确认（ACK）。

实现 `simulate_escalation(tiers, incident_ts, ack_events, max_cycles)`（JS/TS 为 `simulateEscalation(tiers, incidentTs, ackEvents, maxCycles)`）：
- `tiers`：有序升级层级列表，每项为 `{"target": str, "timeout": int}`（`timeout > 0`，对外从 1 开始编号 `tier = 1, 2, ...`）。
- `incident_ts`：触发第一级呼叫的时间戳。
- `ack_events`：确认事件列表 `{"target": str, "ts": int}`（不保证有序）。
- 模拟规则：
  - 若 `tiers` 为空或 `max_cycles <= 0`，返回 `{"pages": [], "acknowledged": False, "acked_by": None, "acked_at": None}`。
  - 外层遍历 `cycle = 1 .. max_cycles`，内层遍历 `tier = 1 .. len(tiers)`，当前时间 `cur_ts` 初始为 `incident_ts`：
    1. 发送呼叫并记录 `{"ts": cur_ts, "target": target, "tier": tier_num, "cycle": cycle}`，同时将 `target` 加入已呼叫集合 `paged`。
    2. 在左闭右开超时窗口 `[cur_ts, cur_ts + timeout)` 内等待响应：
       - 若某条 ACK 事件满足 `cur_ts <= e["ts"] < cur_ts + timeout` 且 `e["target"]` 已在 `paged` 中（包含本级或更早已被呼叫的值班人），则该 ACK 有效。
       - 若存在有效 ACK，取时间**最早**的一条（时间并列时取 `target` 字典序最小），置 `acknowledged = True`、`acked_by`、`acked_at` 并**立即停止升级**。
    3. 否则将 `cur_ts += timeout`，升级到下一级（或下一轮第 1 级）。
- 返回包含 `pages`、`acknowledged`、`acked_by`、`acked_at` 的字典。

### 示例
```text
tiers = [{"target": "alice", "timeout": 10}, {"target": "bob", "timeout": 10}]
incident_ts = 100, ack_events = [{"target": "alice", "ts": 114}], max_cycles = 2

t=100: 呼叫 alice ([100, 110) 内无 ACK)
t=110: 呼叫 bob；已被呼叫过的 alice 于 t=114 在 [110, 120) 内确认 -> 停止升级！
```""",
                    "glossary_en": {
                        "escalation policy": "Ordered chain of responders and wait timeouts ensuring unacknowledged incidents reach backup engineers.",
                        "ACK (acknowledgment)": "Signal from a paged responder claiming ownership of an incident and halting further paging.",
                    },
                    "glossary_zh": {
                        "升级策略": "按层级与等待超时依次通知一线、二线与管理者的告警兜底链路。",
                        "ACK（告警确认）": "被呼叫响应人认领事故并终止后续升级呼叫的动作。",
                    },
                    "reading_traps": [
                        "A previously paged responder (e.g. Tier 1) CAN acknowledge late during Tier 2's window and stop further escalation",
                        "An ACK arriving at the EXACT timeout boundary `cur_ts + timeout` does NOT prevent the next tier from being paged at `cur_ts + timeout` (half-open window `[cur_ts, cur_ts + timeout)`)",
                        "Ignore ACK events from targets who have not yet been paged at the moment the ACK occurred",
                    ],
                    "entry_function": {
                        "python": "simulate_escalation",
                        "javascript": "simulateEscalation",
                        "typescript": "simulateEscalation",
                    },
                    "starter_code": {
                        "python": """def simulate_escalation(
    tiers: list[dict],
    incident_ts: int,
    ack_events: list[dict],
    max_cycles: int,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateEscalation(tiers, incidentTs, ackEvents, maxCycles) {
  // Write your solution here
}
""",
                        "typescript": """function simulateEscalation(
  tiers: Array<{ target: string; timeout: number }>,
  incidentTs: number,
  ackEvents: Array<{ target: string; ts: number }>,
  maxCycles: number
): {
  pages: Array<{ ts: number; target: string; tier: number; cycle: number }>;
  acknowledged: boolean;
  acked_by: string | null;
  acked_at: number | null;
} {
  return { pages: [], acknowledged: false, acked_by: null, acked_at: null };
}
""",
                    },
                    "reference_solution": {
                        "python": """def simulate_escalation(
    tiers: list[dict],
    incident_ts: int,
    ack_events: list[dict],
    max_cycles: int,
) -> dict:
    if not tiers or max_cycles <= 0:
        return {"pages": [], "acknowledged": False, "acked_by": None, "acked_at": None}

    sorted_acks = sorted(ack_events, key=lambda e: (e["ts"], e["target"]))
    pages: list[dict] = []
    paged: set[str] = set()
    cur_ts = incident_ts

    for cycle in range(1, max_cycles + 1):
        for idx, tier in enumerate(tiers):
            target = tier["target"]
            timeout = tier["timeout"]
            pages.append({"ts": cur_ts, "target": target, "tier": idx + 1, "cycle": cycle})
            paged.add(target)

            window_end = cur_ts + timeout
            for ev in sorted_acks:
                if cur_ts <= ev["ts"] < window_end and ev["target"] in paged:
                    return {
                        "pages": pages,
                        "acknowledged": True,
                        "acked_by": ev["target"],
                        "acked_at": ev["ts"],
                    }
            cur_ts = window_end

    return {"pages": pages, "acknowledged": False, "acked_by": None, "acked_at": None}
""",
                        "javascript": """function simulateEscalation(tiers, incidentTs, ackEvents, maxCycles) {
  if (!tiers.length || maxCycles <= 0) {
    return { pages: [], acknowledged: false, acked_by: null, acked_at: null };
  }
  const sortedAcks = [...ackEvents].sort((a, b) =>
    a.ts !== b.ts ? a.ts - b.ts : a.target < b.target ? -1 : a.target > b.target ? 1 : 0
  );
  const pages = [];
  const paged = new Set();
  let curTs = incidentTs;

  for (let cycle = 1; cycle <= maxCycles; cycle++) {
    for (let idx = 0; idx < tiers.length; idx++) {
      const { target, timeout } = tiers[idx];
      pages.push({ ts: curTs, target, tier: idx + 1, cycle });
      paged.add(target);
      const windowEnd = curTs + timeout;
      for (const ev of sortedAcks) {
        if (ev.ts >= curTs && ev.ts < windowEnd && paged.has(ev.target)) {
          return { pages, acknowledged: true, acked_by: ev.target, acked_at: ev.ts };
        }
      }
      curTs = windowEnd;
    }
  }
  return { pages, acknowledged: false, acked_by: null, acked_at: null };
}
""",
                        "typescript": """function simulateEscalation(
  tiers: Array<{ target: string; timeout: number }>,
  incidentTs: number,
  ackEvents: Array<{ target: string; ts: number }>,
  maxCycles: number
): {
  pages: Array<{ ts: number; target: string; tier: number; cycle: number }>;
  acknowledged: boolean;
  acked_by: string | null;
  acked_at: number | null;
} {
  if (!tiers.length || maxCycles <= 0) {
    return { pages: [], acknowledged: false, acked_by: null, acked_at: null };
  }
  const sortedAcks = [...ackEvents].sort((a, b) =>
    a.ts !== b.ts ? a.ts - b.ts : a.target < b.target ? -1 : a.target > b.target ? 1 : 0
  );
  const pages: Array<{ ts: number; target: string; tier: number; cycle: number }> = [];
  const paged = new Set<string>();
  let curTs = incidentTs;

  for (let cycle = 1; cycle <= maxCycles; cycle++) {
    for (let idx = 0; idx < tiers.length; idx++) {
      const { target, timeout } = tiers[idx];
      pages.push({ ts: curTs, target, tier: idx + 1, cycle });
      paged.add(target);
      const windowEnd = curTs + timeout;
      for (const ev of sortedAcks) {
        if (ev.ts >= curTs && ev.ts < windowEnd && paged.has(ev.target)) {
          return { pages, acknowledged: true, acked_by: ev.target, acked_at: ev.ts };
        }
      }
      curTs = windowEnd;
    }
  }
  return { pages, acknowledged: false, acked_by: null, acked_at: null };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "late_ack_from_tier1_stops_escalation_during_tier2",
                            "args": [
                                [{"target": "alice", "timeout": 10}, {"target": "bob", "timeout": 10}, {"target": "mgr", "timeout": 15}],
                                100,
                                [{"target": "alice", "ts": 114}],
                                2,
                            ],
                            "expected": {
                                "pages": [
                                    {"ts": 100, "target": "alice", "tier": 1, "cycle": 1},
                                    {"ts": 110, "target": "bob", "tier": 2, "cycle": 1},
                                ],
                                "acknowledged": True,
                                "acked_by": "alice",
                                "acked_at": 114,
                            },
                        },
                        {
                            "name": "ignores_premature_unpaged_ack_and_wraps_to_cycle2",
                            "args": [
                                [{"target": "a", "timeout": 5}, {"target": "b", "timeout": 5}],
                                0,
                                [{"target": "b", "ts": 2}, {"target": "a", "ts": 12}],
                                2,
                            ],
                            "expected": {
                                "pages": [
                                    {"ts": 0, "target": "a", "tier": 1, "cycle": 1},
                                    {"ts": 5, "target": "b", "tier": 2, "cycle": 1},
                                    {"ts": 10, "target": "a", "tier": 1, "cycle": 2},
                                ],
                                "acknowledged": True,
                                "acked_by": "a",
                                "acked_at": 12,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "exact_timeout_boundary_pages_next_tier_first",
                            "args": [
                                [{"target": "a", "timeout": 10}, {"target": "b", "timeout": 10}],
                                0,
                                [{"target": "a", "ts": 10}],
                                1,
                            ],
                            "expected": {
                                "pages": [
                                    {"ts": 0, "target": "a", "tier": 1, "cycle": 1},
                                    {"ts": 10, "target": "b", "tier": 2, "cycle": 1},
                                ],
                                "acknowledged": True,
                                "acked_by": "a",
                                "acked_at": 10,
                            },
                        },
                        {
                            "name": "exhausts_all_cycles_unacknowledged",
                            "args": [
                                [{"target": "p1", "timeout": 5}, {"target": "p2", "timeout": 5}],
                                10,
                                [{"target": "p1", "ts": 25}],
                                1,
                            ],
                            "expected": {
                                "pages": [
                                    {"ts": 10, "target": "p1", "tier": 1, "cycle": 1},
                                    {"ts": 15, "target": "p2", "tier": 2, "cycle": 1},
                                ],
                                "acknowledged": False,
                                "acked_by": None,
                                "acked_at": None,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(A log A + C * T * A)", "space": "O(C * T + A)"},
                    "hint_ladder": [
                        "Pre-sort `ack_events` by `(ts, target)` so the first matching ACK in any window is guaranteed to be the earliest.",
                        "Maintain a `paged` set of targets paged so far as you step through `cycle = 1..max_cycles` and `tier = 1..len(tiers)`.",
                        "In each step check `[cur_ts, cur_ts + timeout)` strictly half-open; if no valid ACK is found, set `cur_ts += timeout`.",
                    ],
                    "hint_ladder_zh": [
                        "先将 `ack_events` 按 `(ts, target)` 升序排序，保证窗口内最先匹配到的就是最早 ACK。",
                        "维护已呼叫集合 `paged`，依次按轮次和层级推进 `cur_ts`。",
                        "每步检查左闭右开窗口 `[cur_ts, cur_ts + timeout)` 内是否有属于 `paged` 的 ACK，命中即立即返回。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 6 (Senior): Kubernetes HPA Autoscaler, Cooldown & Predictive Scaling
    # =========================================================================
    {
        "slug": "devops-autoscaler-hpa-senior",
        "title": "Kubernetes HPA Autoscaler, Cooldown & Predictive Scaling",
        "domain": "devops",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Kubernetes HPA Autoscaler, Cooldown & Predictive Scaling",
            "title_zh": "K8s 弹性扩缩容决策、冷却防抖与多指标融合",
            "domain": "devops",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Implement Kubernetes multi-metric HPA desired-replica computation, anti-thrashing stabilization windows with rate-limited step caps, and scheduled warm-pool 2D node bin-packing.",
            "summary_zh": "实现 Kubernetes 多指标融合 HPA 目标副本计算、带稳定窗口与步长限流的防抖扩缩容模拟器，以及结合定时预热保底的集群节点二维装箱规划。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Kubernetes HPA vs VPA vs KEDA Trade-Offs",
                    "topic_zh": "Kubernetes HPA、VPA 与 KEDA 的架构权衡",
                    "prompt_en": "You operate three workloads on Kubernetes: a stateless HTTP gateway, a Kafka consumer worker processing spiky background jobs, and a memory-heavy analytics cache. How do you decide between HPA, VPA, and KEDA for each, and what dangerous conflict happens if you attach both CPU-based HPA and CPU-based VPA to the same Deployment?",
                    "prompt_zh": "你在 K8s 上运维三类负载：无状态 HTTP 网关、消费突刺消息的 Kafka Worker，以及内存密集型分析缓存。如何分别为其选择 HPA、VPA 和 KEDA？若对同一个 Deployment 同时启用基于 CPU 的 HPA 和 VPA 会引发什么危险冲突？",
                    "key_points": [
                        "HPA excels at stateless horizontal scaling on CPU/QPS; KEDA adds event-driven scaling on external lag (Kafka consumer lag, SQS queue depth) including scale-to-zero; VPA right-sizes single-pod requests/limits",
                        "Running HPA and VPA together on the same resource metric (CPU/memory) causes a tug-of-war oscillation loop (VPA raises CPU request -> utilization drops -> HPA scales down -> load rises -> repeat); only combine VPA with HPA on custom/external metrics (e.g., QPS)",
                        "VPA historically required pod eviction/recreation to resize (though in-place Pod resize reduces disruption), risking cold-cache storms on stateful caches",
                        "Pair pod autoscaling with Cluster Autoscaler / Karpenter so pending pods trigger fast node provisioning",
                    ],
                    "follow_ups": [
                        "Why is scaling a Kafka consumer group beyond the topic's partition count useless (or even harmful) with KEDA?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Cold-Start Latency, Thrashing & Stabilization Windows",
                    "topic_zh": "冷启动延迟、扩缩容抖动与稳定窗口设计",
                    "prompt_en": "A Java service takes 75 seconds to pull its container image, boot Spring, and warm its JIT compiler. During a sudden 5x flash sale spike, HPA either reacts too late (causing 503s) or wildly overshoots and then thrashes up and down. How do you mitigate cold-start lag and scale-down thrashing?",
                    "prompt_zh": "某 Java 服务拉取镜像、启动框架和 JIT 预热需要 75 秒。遇到 5 倍秒杀突刺时，HPA 要么响应太慢导致 503，要么过度扩容随后反复抖动。如何综合治理冷启动延迟与缩容抖动？",
                    "key_points": [
                        "Shorten boot time: slim distroless images, node image pre-pulling/caching, AppCDS/CRaC/GraalVM, and accurate startupProbe so traffic waits for warmup",
                        "Asymmetric HPA `behavior`: aggressive `scaleUp` with fast step limits vs conservative `scaleDown` with a long `stabilizationWindowSeconds` (e.g., 300s) and capped downward step size",
                        "Proactive headroom & predictive scaling: maintain buffer capacity (lower CPU target like 50% or pause-pod overprovisioning for instant node slots) and scheduled warm-pool floors ahead of known peaks (flash sales, market open)",
                        "Pair autoscaling with admission control / load shedding so traffic spikes beyond cluster limits degrade gracefully instead of triggering cascading OOMs",
                    ],
                    "follow_ups": [
                        "How do low-priority 'pause/balloon' placeholder pods let Karpenter or Cluster Autoscaler absorb a sudden traffic spike in seconds instead of waiting 90 seconds for a new VM?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Multi-Metric HPA Target Replica Calculator",
                    "title_zh": "Part 1：多指标融合 HPA 目标副本数计算",
                    "prompt_markdown_en": """### Background
Kubernetes `autoscaling/v2` HorizontalPodAutoscaler evaluates multiple metrics simultaneously (CPU utilization, memory utilization, custom QPS) and chooses the highest replica proposal to protect service capacity, while ignoring tiny fluctuations inside a configurable tolerance deadband.

### Problem Statement
Write `compute_hpa_desired(current_replicas, metrics, min_replicas, max_replicas, tolerance_pct)` (JS/TS: `computeHpaDesired(currentReplicas, metrics, minReplicas, maxReplicas, tolerancePct)`):
- `metrics`: list of dicts `{"name": str, "current": int, "target": int}` (`current >= 0`, `target > 0`).
- All inputs are integers (`min_replicas <= max_replicas`, `tolerance_pct >= 0`).
- For each metric, compute its proposed replica count using **exact integer arithmetic** (no floating-point precision traps):
  1. **Tolerance deadband**: If `abs(current - target) * 100 <= tolerance_pct * target`, the metric is within tolerance and proposes `current_replicas` (no scaling).
  2. Otherwise, propose `ceil(current_replicas * current / target)`, i.e., `0` if `current_replicas * current == 0`, else `(current_replicas * current + target - 1) // target`.
- Combine across metrics by taking the **maximum** proposal (if `metrics` is empty, use `current_replicas`).
- Finally, **clamp** the combined result into `[min_replicas, max_replicas]` and return it as an integer.

### Example
```text
current_replicas = 4, min_replicas = 2, max_replicas = 20, tolerance_pct = 10
metrics = [
  {"name": "cpu", "current": 54,  "target": 50},   # |54-50|*100=400 <= 500 -> within 10% -> proposes 4
  {"name": "mem", "current": 30,  "target": 60},   # outside tolerance -> ceil(4*30/60) = 2
  {"name": "qps", "current": 250, "target": 100}   # outside tolerance -> ceil(4*250/100) = 10
]
max(4, 2, 10) = 10, clamped to [2, 20] -> Output: 10
```""",
                    "prompt_markdown_zh": """### 背景
Kubernetes `autoscaling/v2` HPA 会同时评估多个指标（如 CPU、内存、自定义 QPS），为保障容量取各指标提案的**最大值**，同时通过容忍死区（tolerance）过滤微小波动。

### 题目要求
实现 `compute_hpa_desired(current_replicas, metrics, min_replicas, max_replicas, tolerance_pct)`（JS/TS 为 `computeHpaDesired(currentReplicas, metrics, minReplicas, maxReplicas, tolerancePct)`）：
- `metrics` 中每项为 `{"name": str, "current": int, "target": int}`（`current >= 0`，`target > 0`）。
- 所有数值参数均为整数（`min_replicas <= max_replicas`，`tolerance_pct >= 0`）。
- 使用**精确整数运算**计算每个指标的目标副本提案（避免浮点误差）：
  1. **容忍死区判断**：若 `abs(current - target) * 100 <= tolerance_pct * target`，认为处于死区内，该指标提议维持 `current_replicas` 不变。
  2. 否则，提议 `ceil(current_replicas * current / target)`：即乘积为 `0` 时得 `0`，否则为 `(current_replicas * current + target - 1) // target`。
- 取所有指标提案的**最大值**（若 `metrics` 为空，取 `current_replicas`）。
- 最后将结果截断至闭区间 `[min_replicas, max_replicas]` 内并返回整数。

### 示例
```text
current_replicas = 4, min_replicas = 2, max_replicas = 20, tolerance_pct = 10
metrics = [
  {"name": "cpu", "current": 54,  "target": 50},   # 400 <= 500 死区内 -> 提案 4
  {"name": "mem", "current": 30,  "target": 60},   # ceil(4*30/60) -> 提案 2
  {"name": "qps", "current": 250, "target": 100}   # ceil(4*250/100) -> 提案 10
]
max(4, 2, 10) = 10 -> 输出: 10
```""",
                    "glossary_en": {
                        "tolerance deadband": "Small deviation band around the target metric value where HPA intentionally avoids scaling to prevent jitter.",
                        "ceiling division": "Rounding any fractional replica requirement upward so provisioned capacity never falls short of target.",
                    },
                    "glossary_zh": {
                        "容忍死区 (Tolerance)": "目标指标附近的微小波动区间，在该区间内 HPA 主动放弃扩缩容以避免抖动。",
                        "向上取整": "将小数副本需求统一向上进位为整数，确保容量不低于目标线。",
                    },
                    "reading_traps": [
                        "Use exact integer math `abs(current - target) * 100 <= tolerance_pct * target` to avoid float rounding bugs on exact boundaries",
                        "Always clamp to `[min_replicas, max_replicas]` even when `metrics` is empty or all metrics stay inside tolerance",
                        "Handle `current == 0` cleanly (proposal is 0, then clamped up to `min_replicas`)",
                    ],
                    "entry_function": {
                        "python": "compute_hpa_desired",
                        "javascript": "computeHpaDesired",
                        "typescript": "computeHpaDesired",
                    },
                    "starter_code": {
                        "python": """def compute_hpa_desired(
    current_replicas: int,
    metrics: list[dict],
    min_replicas: int,
    max_replicas: int,
    tolerance_pct: int,
) -> int:
    # Write your solution here
    pass
""",
                        "javascript": """function computeHpaDesired(currentReplicas, metrics, minReplicas, maxReplicas, tolerancePct) {
  // Write your solution here
}
""",
                        "typescript": """function computeHpaDesired(
  currentReplicas: number,
  metrics: Array<{ name: string; current: number; target: number }>,
  minReplicas: number,
  maxReplicas: number,
  tolerancePct: number
): number {
  return minReplicas;
}
""",
                    },
                    "reference_solution": {
                        "python": """def compute_hpa_desired(
    current_replicas: int,
    metrics: list[dict],
    min_replicas: int,
    max_replicas: int,
    tolerance_pct: int,
) -> int:
    if not metrics:
        desired = current_replicas
    else:
        proposals: list[int] = []
        for m in metrics:
            cur = m["current"]
            tgt = m["target"]
            if abs(cur - tgt) * 100 <= tolerance_pct * tgt:
                proposals.append(current_replicas)
            else:
                num = current_replicas * cur
                prop = 0 if num == 0 else (num + tgt - 1) // tgt
                proposals.append(prop)
        desired = max(proposals)

    return max(min_replicas, min(max_replicas, desired))
""",
                        "javascript": """function computeHpaDesired(currentReplicas, metrics, minReplicas, maxReplicas, tolerancePct) {
  let desired;
  if (!metrics.length) {
    desired = currentReplicas;
  } else {
    desired = -1;
    for (const m of metrics) {
      const cur = m.current;
      const tgt = m.target;
      let prop;
      if (Math.abs(cur - tgt) * 100 <= tolerancePct * tgt) {
        prop = currentReplicas;
      } else {
        const num = currentReplicas * cur;
        prop = num === 0 ? 0 : Math.floor((num + tgt - 1) / tgt);
      }
      if (prop > desired) desired = prop;
    }
  }
  return Math.max(minReplicas, Math.min(maxReplicas, desired));
}
""",
                        "typescript": """function computeHpaDesired(
  currentReplicas: number,
  metrics: Array<{ name: string; current: number; target: number }>,
  minReplicas: number,
  maxReplicas: number,
  tolerancePct: number
): number {
  let desired: number;
  if (!metrics.length) {
    desired = currentReplicas;
  } else {
    desired = -1;
    for (const m of metrics) {
      const cur = m.current;
      const tgt = m.target;
      let prop: number;
      if (Math.abs(cur - tgt) * 100 <= tolerancePct * tgt) {
        prop = currentReplicas;
      } else {
        const num = currentReplicas * cur;
        prop = num === 0 ? 0 : Math.floor((num + tgt - 1) / tgt);
      }
      if (prop > desired) desired = prop;
    }
  }
  return Math.max(minReplicas, Math.min(maxReplicas, desired));
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "multi_metric_max_with_deadband",
                            "args": [
                                4,
                                [
                                    {"name": "cpu", "current": 54, "target": 50},
                                    {"name": "mem", "current": 30, "target": 60},
                                    {"name": "qps", "current": 250, "target": 100},
                                ],
                                2,
                                20,
                                10,
                            ],
                            "expected": 10,
                        },
                        {
                            "name": "exact_tolerance_boundary_stays_unchanged",
                            "args": [
                                10,
                                [
                                    {"name": "cpu", "current": 55, "target": 50},
                                    {"name": "mem", "current": 45, "target": 50},
                                ],
                                2,
                                20,
                                10,
                            ],
                            "expected": 10,
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "clamps_to_min_on_zero_load_and_max_on_spike",
                            "args": [
                                5,
                                [
                                    {"name": "cpu", "current": 0, "target": 50},
                                    {"name": "mem", "current": 0, "target": 80},
                                ],
                                3,
                                15,
                                10,
                            ],
                            "expected": 3,
                        },
                        {
                            "name": "clamps_at_max_replicas_with_ceil_division",
                            "args": [
                                7,
                                [{"name": "cpu", "current": 91, "target": 30}],
                                2,
                                18,
                                5,
                            ],
                            "expected": 18,
                        },
                        {
                            "name": "empty_metrics_still_clamps_to_min_max",
                            "args": [1, [], 3, 10, 10],
                            "expected": 3,
                        },
                    ],
                    "expected_complexity": {"time": "O(M)", "space": "O(1)"},
                    "hint_ladder": [
                        "Compute each metric's proposal independently: check `abs(cur - tgt) * 100 <= tolerance_pct * tgt` first.",
                        "Use `(current_replicas * cur + tgt - 1) // tgt` for exact integer ceiling division when `current_replicas * cur > 0`.",
                        "Take the maximum across all proposals (defaulting to `current_replicas` if `metrics` is empty), then clamp to `[min_replicas, max_replicas]`.",
                    ],
                    "hint_ladder_zh": [
                        "逐个指标计算提案：先用 `abs(cur - tgt) * 100 <= tolerance_pct * tgt` 判断是否在容忍死区内。",
                        "死区外用整数向上取整公式 `(current_replicas * cur + tgt - 1) // tgt`（分子为 0 时直接为 0）。",
                        "取各指标提案最大值（空列表取 `current_replicas`），最后截断到 `[min_replicas, max_replicas]`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Stabilization Window & Step-Cap Anti-Thrashing Simulator",
                    "title_zh": "Part 2：稳定窗口与步长限流防抖扩缩容模拟器",
                    "prompt_markdown_en": """### Problem Statement
To stop noisy metrics from thrashing pods up and down, Kubernetes HPA applies a **scale-down stabilization window** plus separate **scale-up** and **scale-down** per-tick step caps.

Write `simulate_hpa_stabilization(initial_replicas, desired_series, scale_down_window, max_scale_up_step, max_scale_down_step, min_replicas, max_replicas)` (JS/TS: `simulateHpaStabilization(initialReplicas, desiredSeries, scaleDownWindow, maxScaleUpStep, maxScaleDownStep, minReplicas, maxReplicas)`):
- `desired_series`: list of raw desired replica recommendations at discrete ticks `t = 0, 1, ..., n-1`.
- Maintain `cur = initial_replicas` and a history list `clamped_history = []`.
- For each tick `t` with raw value `raw = desired_series[t]`:
  1. Clamp `raw` into `[min_replicas, max_replicas]` to get `rec`, and append `rec` to `clamped_history`.
  2. Compute the scale-down stabilization floor `stabilized_down` as the **maximum** of the most recent `scale_down_window` entries in `clamped_history` (including `rec`; if `scale_down_window <= 1`, just `rec`).
  3. Determine the uncapped `target`:
     - If `rec > cur` (scaling up): `target = rec` (fast scale-up).
     - Else if `rec < cur` (wanting to scale down): `target = min(cur, stabilized_down)` (never scale down below the highest recent recommendation in the window).
     - Else: `target = cur`.
  4. Apply per-tick step caps:
     - If `target > cur`: `next_replicas = min(target, cur + max_scale_up_step)`.
     - Else if `target < cur`: `next_replicas = max(target, cur - max_scale_down_step)`.
     - Else: `next_replicas = cur`.
  5. Clamp `next_replicas` into `[min_replicas, max_replicas]`, append to output, and set `cur = next_replicas`.
- Return the list of actual replica counts after each tick.

### Example
```text
initial = 4, desired_series = [10, 2, 2, 2, 2]
scale_down_window = 3, max_scale_up_step = 4, max_scale_down_step = 2, min = 1, max = 20

t=0: rec=10 -> scale up capped by +4 -> 8 (history=[10])
t=1: rec=2  -> window=[10, 2], max=10 -> holds at 8
t=2: rec=2  -> window=[10, 2, 2], max=10 -> holds at 8
t=3: rec=2  -> window=[2, 2, 2], max=2 -> scale down capped by -2 -> 6
t=4: rec=2  -> window=[2, 2, 2], max=2 -> scale down capped by -2 -> 4
Output: [8, 8, 8, 6, 4]
```""",
                    "prompt_markdown_zh": """### 题目要求
为了防止瞬时指标波动导致 Pod 反复扩缩容抖动（Thrashing），Kubernetes HPA 引入了**缩容稳定窗口（Stabilization Window）**与双向**单步扩缩上限（Step Caps）**。

实现 `simulate_hpa_stabilization(initial_replicas, desired_series, scale_down_window, max_scale_up_step, max_scale_down_step, min_replicas, max_replicas)`（JS/TS 为 `simulateHpaStabilization`）：
- `desired_series` 为每个离散周期 `t = 0 .. n-1` 算出的原始目标副本建议序列。
- 维护当前副本数 `cur = initial_replicas` 与历史记录 `clamped_history = []`。
- 在每个周期 `t`：
  1. 先将 `desired_series[t]` 截断到 `[min_replicas, max_replicas]` 得到 `rec`，并加入 `clamped_history`。
  2. 计算缩容稳定下限 `stabilized_down`：取 `clamped_history` 最近 `scale_down_window` 项（含本周期 `rec`；若 `scale_down_window <= 1` 则仅取 `rec`）的**最大值**。
  3. 计算未限速前的目标值 `target`：
     - 若 `rec > cur`（扩容）：`target = rec`（快速扩容）；
     - 若 `rec < cur`（缩容）：`target = min(cur, stabilized_down)`（不允许缩到稳定窗口内最高建议值以下）；
     - 否则：`target = cur`。
  4. 应用单步限速：
     - 若 `target > cur`：`next_replicas = min(target, cur + max_scale_up_step)`；
     - 若 `target < cur`：`next_replicas = max(target, cur - max_scale_down_step)`；
     - 否则：`next_replicas = cur`。
  5. 将 `next_replicas` 截断到 `[min_replicas, max_replicas]`，记录到结果列表并更新 `cur = next_replicas`。
- 返回每个周期执行后的实际副本数列表。

### 示例
```text
initial = 4, desired_series = [10, 2, 2, 2, 2]
scale_down_window = 3, max_scale_up_step = 4, max_scale_down_step = 2, min = 1, max = 20
输出: [8, 8, 8, 6, 4]
```""",
                    "glossary_en": {
                        "stabilization window": "Lookback period over recent desired recommendations whose maximum prevents premature scale-down.",
                        "thrashing": "Rapid back-and-forth scaling cycles that waste compute and hurt latency via cold starts.",
                    },
                    "glossary_zh": {
                        "稳定窗口": "回看近期目标建议值并取其最大值作为缩容底线、避免过早缩容的防抖窗口。",
                        "扩缩容抖动": "副本数短时间内反复拉升又回收导致资源浪费与冷启动毛刺的现象。",
                    },
                    "reading_traps": [
                        "Clamp raw desired values to [min_replicas, max_replicas] BEFORE storing them in clamped_history",
                        "The stabilization window stores RECOMMENDED (clamped) desired counts, NOT actual realized replica counts",
                        "Stabilization only restricts scale-down; scale-up responds immediately (subject only to max_scale_up_step)",
                    ],
                    "entry_function": {
                        "python": "simulate_hpa_stabilization",
                        "javascript": "simulateHpaStabilization",
                        "typescript": "simulateHpaStabilization",
                    },
                    "starter_code": {
                        "python": """def simulate_hpa_stabilization(
    initial_replicas: int,
    desired_series: list[int],
    scale_down_window: int,
    max_scale_up_step: int,
    max_scale_down_step: int,
    min_replicas: int,
    max_replicas: int,
) -> list[int]:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateHpaStabilization(
  initialReplicas,
  desiredSeries,
  scaleDownWindow,
  maxScaleUpStep,
  maxScaleDownStep,
  minReplicas,
  maxReplicas
) {
  // Write your solution here
}
""",
                        "typescript": """function simulateHpaStabilization(
  initialReplicas: number,
  desiredSeries: number[],
  scaleDownWindow: number,
  maxScaleUpStep: number,
  maxScaleDownStep: number,
  minReplicas: number,
  maxReplicas: number
): number[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def simulate_hpa_stabilization(
    initial_replicas: int,
    desired_series: list[int],
    scale_down_window: int,
    max_scale_up_step: int,
    max_scale_down_step: int,
    min_replicas: int,
    max_replicas: int,
) -> list[int]:
    cur = initial_replicas
    win = max(1, scale_down_window)
    clamped_history: list[int] = []
    out: list[int] = []

    for raw in desired_series:
        rec = max(min_replicas, min(max_replicas, raw))
        clamped_history.append(rec)
        stabilized_down = max(clamped_history[-win:])

        if rec > cur:
            target = rec
        elif rec < cur:
            target = min(cur, stabilized_down)
        else:
            target = cur

        if target > cur:
            nxt = min(target, cur + max_scale_up_step)
        elif target < cur:
            nxt = max(target, cur - max_scale_down_step)
        else:
            nxt = cur

        nxt = max(min_replicas, min(max_replicas, nxt))
        out.append(nxt)
        cur = nxt

    return out
""",
                        "javascript": """function simulateHpaStabilization(
  initialReplicas,
  desiredSeries,
  scaleDownWindow,
  maxScaleUpStep,
  maxScaleDownStep,
  minReplicas,
  maxReplicas
) {
  let cur = initialReplicas;
  const win = Math.max(1, scaleDownWindow);
  const history = [];
  const out = [];

  for (const raw of desiredSeries) {
    const rec = Math.max(minReplicas, Math.min(maxReplicas, raw));
    history.push(rec);
    const startIdx = Math.max(0, history.length - win);
    let stabilizedDown = history[startIdx];
    for (let i = startIdx + 1; i < history.length; i++) {
      if (history[i] > stabilizedDown) stabilizedDown = history[i];
    }

    let target = cur;
    if (rec > cur) target = rec;
    else if (rec < cur) target = Math.min(cur, stabilizedDown);

    let nxt = cur;
    if (target > cur) nxt = Math.min(target, cur + maxScaleUpStep);
    else if (target < cur) nxt = Math.max(target, cur - maxScaleDownStep);

    nxt = Math.max(minReplicas, Math.min(maxReplicas, nxt));
    out.push(nxt);
    cur = nxt;
  }
  return out;
}
""",
                        "typescript": """function simulateHpaStabilization(
  initialReplicas: number,
  desiredSeries: number[],
  scaleDownWindow: number,
  maxScaleUpStep: number,
  maxScaleDownStep: number,
  minReplicas: number,
  maxReplicas: number
): number[] {
  let cur = initialReplicas;
  const win = Math.max(1, scaleDownWindow);
  const history: number[] = [];
  const out: number[] = [];

  for (const raw of desiredSeries) {
    const rec = Math.max(minReplicas, Math.min(maxReplicas, raw));
    history.push(rec);
    const startIdx = Math.max(0, history.length - win);
    let stabilizedDown = history[startIdx];
    for (let i = startIdx + 1; i < history.length; i++) {
      if (history[i] > stabilizedDown) stabilizedDown = history[i];
    }

    let target = cur;
    if (rec > cur) target = rec;
    else if (rec < cur) target = Math.min(cur, stabilizedDown);

    let nxt = cur;
    if (target > cur) nxt = Math.min(target, cur + maxScaleUpStep);
    else if (target < cur) nxt = Math.max(target, cur - maxScaleDownStep);

    nxt = Math.max(minReplicas, Math.min(maxReplicas, nxt));
    out.push(nxt);
    cur = nxt;
  }
  return out;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "spike_stabilization_hold_then_capped_scaledown",
                            "args": [4, [10, 2, 2, 2, 2], 3, 4, 2, 1, 20],
                            "expected": [8, 8, 8, 6, 4],
                        },
                        {
                            "name": "brief_dip_between_peaks_never_scales_down",
                            "args": [6, [6, 3, 7, 4, 4], 2, 5, 2, 1, 10],
                            "expected": [6, 6, 7, 7, 5],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "out_of_bounds_clamped_before_history",
                            "args": [5, [100, 0, 0], 2, 10, 3, 2, 8],
                            "expected": [8, 8, 5],
                        },
                        {
                            "name": "window_one_allows_immediate_capped_scaledown_and_empty",
                            "args": [10, [2, 2], 1, 5, 3, 1, 20],
                            "expected": [7, 4],
                        },
                        {
                            "name": "empty_series_returns_empty",
                            "args": [4, [], 3, 2, 2, 1, 10],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(T * W)", "space": "O(T)"},
                    "hint_ladder": [
                        "Clamp every raw desired value to `[min_replicas, max_replicas]` first and append it to `clamped_history`.",
                        "Compute `stabilized_down = max(clamped_history[-max(1, scale_down_window):])`.",
                        "When `rec < cur`, clamp downward movement to `min(cur, stabilized_down)` first, then apply `max_scale_down_step`.",
                    ],
                    "hint_ladder_zh": [
                        "先将每个原始建议值截断到 `[min_replicas, max_replicas]` 再写入 `clamped_history`。",
                        "取最近 `max(1, scale_down_window)` 项的最大值作为缩容下限 `stabilized_down`。",
                        "仅在缩容（`rec < cur`）时受 `stabilized_down` 保护，随后再施加 `max_scale_up_step` / `max_scale_down_step` 限幅。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Scheduled Warm-Pool Floor & 2D Node Bin-Packing",
                    "title_zh": "Part 3：定时预热副本保底与集群节点二维装箱计算",
                    "prompt_markdown_en": """### Problem Statement
Before known traffic surges (such as market open or flash sales), your predictive autoscaler enforces a **scheduled warm-pool floor** above HPA's reactive count, and then estimates how many homogeneous worker nodes must be provisioned using 2D (CPU + memory) bin-packing.

Write `plan_warm_pool_nodes(workloads, timestamp_min, node_cpu, node_mem)` (JS/TS: `planWarmPoolNodes(workloads, timestampMin, nodeCpu, nodeMem)`):
- Each workload in `workloads` is:
  `{"name": str, "hpa_replicas": int, "pod_cpu": int, "pod_mem": int, "schedules": list[dict]}`
  where each schedule is `{"start_min": int, "end_min": int, "min_replicas": int}` covering half-open minute-of-day window `[start_min, end_min)`.
- **Step 1 (Effective replicas per workload)**:
  - Active schedules are those with `start_min <= timestamp_min < end_min`.
  - `warm_floor = max((s["min_replicas"] for active schedules), default=0)`.
  - `effective_replicas = max(workload["hpa_replicas"], warm_floor)`.
- **Step 2 (Deterministic First-Fit Decreasing 2D bin-packing)**:
  - If ANY workload with `effective_replicas > 0` has `pod_cpu > node_cpu` or `pod_mem > node_mem`, packing is impossible -> return `{"effective_replicas": eff_map, "nodes_needed": -1}`.
  - Otherwise, expand all pods `(pod_cpu, pod_mem)` across all workloads (each workload contributes `effective_replicas` identical pods).
  - Sort all pods by **`pod_cpu` descending**, tie-breaking by **`pod_mem` descending**.
  - Maintain a list of nodes, each initialized with remaining capacity `(node_cpu, node_mem)`. For each pod, place it on the **first existing node** where `rem_cpu >= pod_cpu` AND `rem_mem >= pod_mem`; if none fits, open a new node and place it there.
- Return `{"effective_replicas": {name: int, ...}, "nodes_needed": int}`.

### Example
```text
workloads = [
  {"name": "api", "hpa_replicas": 2, "pod_cpu": 3, "pod_mem": 2, "schedules": [{"start_min": 540, "end_min": 600, "min_replicas": 4}]},
  {"name": "ml",  "hpa_replicas": 2, "pod_cpu": 1, "pod_mem": 6, "schedules": []}
]
timestamp_min = 550, node_cpu = 4, node_mem = 8

api active schedule raises replicas from 2 -> 4; ml stays 2.
Pods sorted: 4x (3,2) then 2x (1,6).
Nodes 1..4 take one (3,2) each -> remaining (1,6) each; then both (1,6) pack into Nodes 1 & 2!
Output: {"effective_replicas": {"api": 4, "ml": 2}, "nodes_needed": 4}
```""",
                    "prompt_markdown_zh": """### 题目要求
在可预见的流量洪峰（如开盘、秒杀）到来前，预测式扩缩容系统会在反应式 HPA 基础上叠加**定时预热保底副本数（Warm-Pool Floor）**，并用二维（CPU + 内存）装箱算法预估集群需要准备的同构计算节点数。

实现 `plan_warm_pool_nodes(workloads, timestamp_min, node_cpu, node_mem)`（JS/TS 为 `planWarmPoolNodes(workloads, timestampMin, nodeCpu, nodeMem)`）：
- `workloads` 中每项为：
  `{"name": str, "hpa_replicas": int, "pod_cpu": int, "pod_mem": int, "schedules": list[dict]}`
  其中每条定时规则为 `{"start_min": int, "end_min": int, "min_replicas": int}`，生效区间为左闭右开 `[start_min, end_min)`。
- **步骤 1（计算每个负载的有效副本数）**：
  - 筛选满足 `start_min <= timestamp_min < end_min` 的生效规则；
  - `warm_floor` 取所有生效规则中 `min_replicas` 的最大值（无生效规则时为 `0`）；
  - `effective_replicas = max(workload["hpa_replicas"], warm_floor)`。
- **步骤 2（确定性二维首次适应递减装箱 FFD）**：
  - 若存在任意 `effective_replicas > 0` 的负载满足 `pod_cpu > node_cpu` 或 `pod_mem > node_mem`，则单节点无法容纳 -> 返回 `{"effective_replicas": eff_map, "nodes_needed": -1}`。
  - 否则展开所有待调度 Pod `(pod_cpu, pod_mem)`，按 **`pod_cpu` 降序**（并列按 **`pod_mem` 降序**）排序。
  - 维护已开节点列表（每节点初始剩余容量 `(node_cpu, node_mem)`）。依次为每个 Pod 选择**第一个**满足 `rem_cpu >= pod_cpu` 且 `rem_mem >= pod_mem` 的已有节点放入并扣减剩余容量；若均放不下则新开一台节点放入。
- 返回 `{"effective_replicas": {name: int, ...}, "nodes_needed": int}`。

### 示例
```text
workloads = [
  {"name": "api", "hpa_replicas": 2, "pod_cpu": 3, "pod_mem": 2, "schedules": [{"start_min": 540, "end_min": 600, "min_replicas": 4}]},
  {"name": "ml",  "hpa_replicas": 2, "pod_cpu": 1, "pod_mem": 6, "schedules": []}
]
timestamp_min = 550, node_cpu = 4, node_mem = 8
输出: {"effective_replicas": {"api": 4, "ml": 2}, "nodes_needed": 4}
```""",
                    "glossary_en": {
                        "warm pool": "Pre-provisioned minimum replica floor scheduled ahead of predictable demand peaks to bypass cold-start lag.",
                        "First-Fit Decreasing (FFD)": "Deterministic bin-packing heuristic that sorts items largest-first and places each into the earliest bin with sufficient remaining capacity.",
                    },
                    "glossary_zh": {
                        "预热池 (Warm Pool)": "在可预测高峰前提前拉起的保底副本数，用于规避冷启动延迟。",
                        "首次适应递减 (FFD)": "按资源需求从大到小排序、依次放入第一个剩余容量足够的节点的确定性装箱策略。",
                    },
                    "reading_traps": [
                        "Schedule windows [start_min, end_min) are half-open: timestamp_min == end_min is NOT active",
                        "An unschedulable workload (pod_cpu > node_cpu) only triggers nodes_needed = -1 if its effective_replicas > 0",
                        "Sort pods by BOTH CPU descending AND memory descending so FFD placement is 100% deterministic",
                    ],
                    "entry_function": {
                        "python": "plan_warm_pool_nodes",
                        "javascript": "planWarmPoolNodes",
                        "typescript": "planWarmPoolNodes",
                    },
                    "starter_code": {
                        "python": """def plan_warm_pool_nodes(
    workloads: list[dict],
    timestamp_min: int,
    node_cpu: int,
    node_mem: int,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function planWarmPoolNodes(workloads, timestampMin, nodeCpu, nodeMem) {
  // Write your solution here
}
""",
                        "typescript": """function planWarmPoolNodes(
  workloads: Array<{
    name: string;
    hpa_replicas: number;
    pod_cpu: number;
    pod_mem: number;
    schedules: Array<{ start_min: number; end_min: number; min_replicas: number }>;
  }>,
  timestampMin: number,
  nodeCpu: number,
  nodeMem: number
): { effective_replicas: Record<string, number>; nodes_needed: number } {
  return { effective_replicas: {}, nodes_needed: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def plan_warm_pool_nodes(
    workloads: list[dict],
    timestamp_min: int,
    node_cpu: int,
    node_mem: int,
) -> dict:
    eff_map: dict[str, int] = {}
    pods: list[tuple[int, int]] = []
    impossible = False

    for w in workloads:
        warm_floor = 0
        for s in w.get("schedules", []):
            if s["start_min"] <= timestamp_min < s["end_min"]:
                if s["min_replicas"] > warm_floor:
                    warm_floor = s["min_replicas"]
        eff = max(w["hpa_replicas"], warm_floor)
        eff_map[w["name"]] = eff
        if eff > 0:
            if w["pod_cpu"] > node_cpu or w["pod_mem"] > node_mem:
                impossible = True
            else:
                for _ in range(eff):
                    pods.append((w["pod_cpu"], w["pod_mem"]))

    if impossible:
        return {"effective_replicas": eff_map, "nodes_needed": -1}

    pods.sort(key=lambda p: (-p[0], -p[1]))
    nodes: list[list[int]] = []
    for cpu, mem in pods:
        placed = False
        for node in nodes:
            if node[0] >= cpu and node[1] >= mem:
                node[0] -= cpu
                node[1] -= mem
                placed = True
                break
        if not placed:
            nodes.append([node_cpu - cpu, node_mem - mem])

    return {"effective_replicas": eff_map, "nodes_needed": len(nodes)}
""",
                        "javascript": """function planWarmPoolNodes(workloads, timestampMin, nodeCpu, nodeMem) {
  const effMap = {};
  const pods = [];
  let impossible = false;

  for (const w of workloads) {
    let warmFloor = 0;
    for (const s of w.schedules || []) {
      if (s.start_min <= timestampMin && timestampMin < s.end_min) {
        if (s.min_replicas > warmFloor) warmFloor = s.min_replicas;
      }
    }
    const eff = Math.max(w.hpa_replicas, warmFloor);
    effMap[w.name] = eff;
    if (eff > 0) {
      if (w.pod_cpu > nodeCpu || w.pod_mem > nodeMem) {
        impossible = true;
      } else {
        for (let i = 0; i < eff; i++) {
          pods.push([w.pod_cpu, w.pod_mem]);
        }
      }
    }
  }

  if (impossible) return { effective_replicas: effMap, nodes_needed: -1 };

  pods.sort((a, b) => (b[0] !== a[0] ? b[0] - a[0] : b[1] - a[1]));
  const nodes = [];
  for (const [cpu, mem] of pods) {
    let placed = false;
    for (const node of nodes) {
      if (node[0] >= cpu && node[1] >= mem) {
        node[0] -= cpu;
        node[1] -= mem;
        placed = true;
        break;
      }
    }
    if (!placed) nodes.push([nodeCpu - cpu, nodeMem - mem]);
  }
  return { effective_replicas: effMap, nodes_needed: nodes.length };
}
""",
                        "typescript": """function planWarmPoolNodes(
  workloads: Array<{
    name: string;
    hpa_replicas: number;
    pod_cpu: number;
    pod_mem: number;
    schedules: Array<{ start_min: number; end_min: number; min_replicas: number }>;
  }>,
  timestampMin: number,
  nodeCpu: number,
  nodeMem: number
): { effective_replicas: Record<string, number>; nodes_needed: number } {
  const effMap: Record<string, number> = {};
  const pods: [number, number][] = [];
  let impossible = false;

  for (const w of workloads) {
    let warmFloor = 0;
    for (const s of w.schedules || []) {
      if (s.start_min <= timestampMin && timestampMin < s.end_min) {
        if (s.min_replicas > warmFloor) warmFloor = s.min_replicas;
      }
    }
    const eff = Math.max(w.hpa_replicas, warmFloor);
    effMap[w.name] = eff;
    if (eff > 0) {
      if (w.pod_cpu > nodeCpu || w.pod_mem > nodeMem) {
        impossible = true;
      } else {
        for (let i = 0; i < eff; i++) {
          pods.push([w.pod_cpu, w.pod_mem]);
        }
      }
    }
  }

  if (impossible) return { effective_replicas: effMap, nodes_needed: -1 };

  pods.sort((a, b) => (b[0] !== a[0] ? b[0] - a[0] : b[1] - a[1]));
  const nodes: [number, number][] = [];
  for (const [cpu, mem] of pods) {
    let placed = false;
    for (const node of nodes) {
      if (node[0] >= cpu && node[1] >= mem) {
        node[0] -= cpu;
        node[1] -= mem;
        placed = true;
        break;
      }
    }
    if (!placed) nodes.push([nodeCpu - cpu, nodeMem - mem]);
  }
  return { effective_replicas: effMap, nodes_needed: nodes.length };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "warm_pool_active_and_2d_complementary_packing",
                            "args": [
                                [
                                    {
                                        "name": "api",
                                        "hpa_replicas": 2,
                                        "pod_cpu": 3,
                                        "pod_mem": 2,
                                        "schedules": [{"start_min": 540, "end_min": 600, "min_replicas": 4}],
                                    },
                                    {
                                        "name": "ml",
                                        "hpa_replicas": 2,
                                        "pod_cpu": 1,
                                        "pod_mem": 6,
                                        "schedules": [],
                                    },
                                ],
                                550,
                                4,
                                8,
                            ],
                            "expected": {"effective_replicas": {"api": 4, "ml": 2}, "nodes_needed": 4},
                        },
                        {
                            "name": "half_open_schedule_end_and_overlapping_max",
                            "args": [
                                [
                                    {
                                        "name": "web",
                                        "hpa_replicas": 2,
                                        "pod_cpu": 2,
                                        "pod_mem": 2,
                                        "schedules": [
                                            {"start_min": 100, "end_min": 200, "min_replicas": 5},
                                            {"start_min": 150, "end_min": 250, "min_replicas": 3},
                                        ],
                                    },
                                    {
                                        "name": "batch",
                                        "hpa_replicas": 1,
                                        "pod_cpu": 2,
                                        "pod_mem": 2,
                                        "schedules": [{"start_min": 100, "end_min": 200, "min_replicas": 4}],
                                    },
                                ],
                                200,
                                4,
                                4,
                            ],
                            "expected": {"effective_replicas": {"web": 3, "batch": 1}, "nodes_needed": 2},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "unschedulable_pod_returns_minus_one",
                            "args": [
                                [
                                    {"name": "giant", "hpa_replicas": 1, "pod_cpu": 2, "pod_mem": 32, "schedules": []},
                                ],
                                100,
                                8,
                                16,
                            ],
                            "expected": {"effective_replicas": {"giant": 1}, "nodes_needed": -1},
                        },
                        {
                            "name": "zero_replica_oversized_workload_is_ignored",
                            "args": [
                                [
                                    {"name": "idle_gpu", "hpa_replicas": 0, "pod_cpu": 64, "pod_mem": 128, "schedules": []},
                                    {"name": "tiny", "hpa_replicas": 0, "pod_cpu": 1, "pod_mem": 1, "schedules": []},
                                ],
                                100,
                                4,
                                8,
                            ],
                            "expected": {"effective_replicas": {"idle_gpu": 0, "tiny": 0}, "nodes_needed": 0},
                        },
                    ],
                    "expected_complexity": {"time": "O(W * S + P log P + P * N)", "space": "O(P + N)"},
                    "hint_ladder": [
                        "First compute `effective_replicas` for each workload using `start_min <= timestamp_min < end_min` across its schedules.",
                        "Finish computing the full `effective_replicas` map even if an active workload exceeds node CPU or memory (so the returned dict stays complete alongside `nodes_needed = -1`).",
                        "Sort expanded `(pod_cpu, pod_mem)` tuples by `(-pod_cpu, -pod_mem)` and run First-Fit across open nodes.",
                    ],
                    "hint_ladder_zh": [
                        "先为每个负载按 `start_min <= timestamp_min < end_min` 找出最高定时保底并与 `hpa_replicas` 取大值。",
                        "注意即便某活跃负载单 Pod 超出节点容量，仍需完整填完 `effective_replicas` 字典再返回 `nodes_needed = -1`。",
                        "将所有待调度 Pod 按 `(-pod_cpu, -pod_mem)` 排序后，依次扫描已有节点执行 First-Fit 装箱。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 7 (Senior): Service Mesh Dependency Graph & Chaos Blast-Radius Analyzer
    # =========================================================================
    {
        "slug": "devops-chaos-blast-senior",
        "title": "Service Mesh Dependency Graph & Chaos Blast-Radius Analyzer",
        "domain": "devops",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Service Mesh Dependency Graph & Chaos Blast-Radius Analyzer",
            "title_zh": "微服务网格依赖图与混沌演练爆炸半径分析",
            "domain": "devops",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Analyze microservice mesh dependency graphs to compute hard/soft failure blast radius, rank single-point-of-failure services, and validate multi-AZ Tier-1 resilience.",
            "summary_zh": "基于微服务网格依赖图实现区分强弱依赖的故障爆炸半径传播、单点故障（SPOF）影响面排序，以及单可用区宕机下的 Tier-1 服务法定人数高可用校验。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Chaos Engineering Guardrails, Steady-State Hypotheses & Game Days",
                    "topic_zh": "混沌工程护栏、稳态假设与故障演练日（Game Day）",
                    "prompt_en": "Leadership wants to run production chaos experiments (killing pods and blackholing an entire AZ) before Peak Season. What guardrails, steady-state hypotheses, and abort conditions would you mandate before injecting any fault in production?",
                    "prompt_zh": "管理层希望在大促前开展生产环境的混沌工程演练（包括随机杀 Pod 与模拟单可用区断网）。在向生产注入任何故障前，你会强制建立哪些安全护栏、稳态假设与自动中止条件？",
                    "key_points": [
                        "Define measurable steady-state hypotheses upfront (checkout success rate, p99 latency, order volume), never just 'pods are running'",
                        "Minimize initial blast radius: start in staging, then 1 pod or a canary/synthetic header cohort before expanding to a full AZ",
                        "Automated kill-switch abort triggers wired directly to real-time SLO metrics so experiments roll back in seconds without human lag",
                        "Verify observability, runbooks, on-call staffing, and customer-impact comms before Game Day—never inject faults into an already-degraded system",
                    ],
                    "follow_ups": [
                        "How can a hidden single-AZ dependency (like a NAT gateway or a Tier-2 config store) invalidate a Tier-1 service's multi-AZ deployment during an AZ evacuation test?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Graceful Degradation, Bulkhead Isolation & Timeout Budgets",
                    "topic_zh": "优雅降级、舱壁隔离与超时预算管理",
                    "prompt_en": "An optional product-recommendations microservice begins hanging for 30 seconds per RPC instead of failing fast. Within 2 minutes, the main checkout API crashes with 503s even though recommendations are supposed to be a 'soft' dependency. Why did this happen, and how do bulkheads, timeouts, and circuit breakers prevent it?",
                    "prompt_zh": "一个非核心的商品推荐微服务没有快速报错，而是每个 RPC 挂起 30 秒。两分钟内，即便推荐服务被定义为“弱依赖”，核心结账 API 仍大面积报 503 崩溃。为什么会这样？舱壁隔离、超时控制与熔断器如何防止弱依赖拖垮强链路？",
                    "key_points": [
                        "Slow hangs are worse than fast errors: without strict tight timeouts and isolated thread/connection pools, slow soft-dependency calls exhaust all worker threads/sockets needed by checkout",
                        "Bulkhead isolation: dedicate bounded concurrency/connection pools per downstream dependency so one slow downstream cannot starve others",
                        "Circuit breakers + fast fallback (cached/empty recommendations) trip open immediately once timeout/error rate spikes, converting a soft dependency from a hang into graceful degradation",
                        "Avoid retry amplification storms: cap retry budgets (e.g., max 10% retry ratio with jittered backoff) and propagate remaining deadline budgets down the call chain",
                    ],
                    "follow_ups": [
                        "Why can adding retries at every microservice hop (A -> B -> C -> D) turn a minor 5% slowdown into a 10x self-inflicted DDoS?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Hard vs Soft Dependency Blast-Radius Propagation",
                    "title_zh": "Part 1：区分强弱依赖的故障爆炸半径传播",
                    "prompt_markdown_en": """### Background
In a service mesh, dependencies between microservices are classified as either `"hard"` (critical: caller fails completely if dependency is down) or `"soft"` (fallback-capable: caller degrades gracefully and acts as a bulkhead preventing outage from cascading further).

### Problem Statement
Write `compute_blast_radius(dependencies, failed_services)` (JS/TS: `computeBlastRadius(dependencies, failedServices)`):
- Each edge in `dependencies` is `{"service": str, "depends_on": str, "type": "hard" | "soft"}`, meaning `service` depends on `depends_on`.
- `failed_services`: list of initially failed service names.
- Failure propagation rules:
  1. **Hard outage propagation (transitive)**: Every service in `failed_services` enters `"outage"`. Any service with a `"hard"` dependency on an `"outage"` service also enters `"outage"`, repeating transitively until no more services enter `"outage"`.
  2. **Soft degradation (bulkhead boundary)**: Any service **not** in `"outage"` that has at least one `"soft"` dependency on a service in `"outage"` enters `"degraded"`. Because soft dependencies provide a fallback bulkhead, `"degraded"` status does **not** propagate further upstream.
- Return `{"outage": sorted_list, "degraded": sorted_list}` (two disjoint, deduplicated, alphabetically sorted lists).

### Example
```text
dependencies = [
  {"service": "api",      "depends_on": "auth",   "type": "hard"},
  {"service": "web",      "depends_on": "api",    "type": "hard"},
  {"service": "search",   "depends_on": "auth",   "type": "soft"},
  {"service": "portal",   "depends_on": "search", "type": "hard"}
]
failed_services = ["auth"]

Hard outage: auth -> api -> web.
Soft degraded: search (depends softly on auth).
portal hard-depends on search (degraded, not outage) -> stays healthy!
Output: {"outage": ["api", "auth", "web"], "degraded": ["search"]}
```""",
                    "prompt_markdown_zh": """### 背景
在微服务网格中，服务间的依赖边分为 `"hard"`（强依赖：下游宕机则调用方直接不可用）与 `"soft"`（弱依赖：具备降级兜底与舱壁隔离能力，下游宕机时调用方仅降级而不会向上游继续级联宕机）。

### 题目要求
实现 `compute_blast_radius(dependencies, failed_services)`（JS/TS 为 `computeBlastRadius(dependencies, failedServices)`）：
- `dependencies` 中每条边为 `{"service": str, "depends_on": str, "type": "hard" | "soft"}`，表示 `service` 依赖 `depends_on`。
- `failed_services` 为初始发生故障的服务名列表。
- 传播规则：
  1. **强依赖宕机传播（可传递）**：`failed_services` 中所有服务进入 `"outage"`；任何通过 `"hard"` 边依赖 `"outage"` 服务的上游服务也进入 `"outage"`，沿反向强依赖边传递直至收敛。
  2. **弱依赖降级（舱壁止损边界）**：任何**不在 `"outage"` 中**、但至少有一条 `"soft"` 边指向 `"outage"` 服务的节点进入 `"degraded"`。由于弱依赖具备兜底能力，`"degraded"` 状态**不再**继续向上游传播。
- 返回 `{"outage": sorted_list, "degraded": sorted_list}`（两个互不相交、去重且按字母序升序排列的列表）。

### 示例
```text
dependencies = [
  {"service": "api",      "depends_on": "auth",   "type": "hard"},
  {"service": "web",      "depends_on": "api",    "type": "hard"},
  {"service": "search",   "depends_on": "auth",   "type": "soft"},
  {"service": "portal",   "depends_on": "search", "type": "hard"}
]
failed_services = ["auth"]
输出: {"outage": ["api", "auth", "web"], "degraded": ["search"]}
```""",
                    "glossary_en": {
                        "blast radius": "The full set of upstream services knocked offline or degraded when a failure occurs.",
                        "bulkhead": "Architectural boundary (such as a fallback or isolated pool) that stops partial failures from cascading further upstream.",
                    },
                    "glossary_zh": {
                        "爆炸半径": "单个或一组底层服务故障后波及到的全部宕机与降级上游服务集合。",
                        "舱壁隔离": "利用降级兜底或资源池隔离阻止局部故障继续向上游蔓延的架构边界。",
                    },
                    "reading_traps": [
                        "Propagation travels in the REVERSE edge direction (`depends_on -> service`), not forward!",
                        "A service reachable via BOTH a hard path and a soft edge belongs strictly to `outage`, never `degraded`",
                        "Handle cycles in hard dependencies cleanly with a visited set (BFS/DFS)",
                    ],
                    "entry_function": {
                        "python": "compute_blast_radius",
                        "javascript": "computeBlastRadius",
                        "typescript": "computeBlastRadius",
                    },
                    "starter_code": {
                        "python": """def compute_blast_radius(dependencies: list[dict], failed_services: list[str]) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function computeBlastRadius(dependencies, failedServices) {
  // Write your solution here
}
""",
                        "typescript": """function computeBlastRadius(
  dependencies: Array<{ service: string; depends_on: string; type: string }>,
  failedServices: string[]
): { outage: string[]; degraded: string[] } {
  return { outage: [], degraded: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque


def compute_blast_radius(dependencies: list[dict], failed_services: list[str]) -> dict[str, list[str]]:
    hard_rev: dict[str, list[str]] = {}
    soft_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        dep = edge["depends_on"]
        svc = edge["service"]
        if edge["type"] == "hard":
            hard_rev.setdefault(dep, []).append(svc)
        elif edge["type"] == "soft":
            soft_rev.setdefault(dep, []).append(svc)

    outage: set[str] = set(failed_services)
    q = deque(outage)
    while q:
        cur = q.popleft()
        for caller in hard_rev.get(cur, []):
            if caller not in outage:
                outage.add(caller)
                q.append(caller)

    degraded: set[str] = set()
    for failed_node in outage:
        for caller in soft_rev.get(failed_node, []):
            if caller not in outage:
                degraded.add(caller)

    return {"outage": sorted(outage), "degraded": sorted(degraded)}
""",
                        "javascript": """function computeBlastRadius(dependencies, failedServices) {
  const hardRev = new Map();
  const softRev = new Map();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on).push(edge.service);
  }

  const outage = new Set(failedServices);
  const queue = [...outage];
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!outage.has(caller)) {
        outage.add(caller);
        queue.push(caller);
      }
    }
  }

  const degraded = new Set();
  for (const node of outage) {
    for (const caller of softRev.get(node) || []) {
      if (!outage.has(caller)) degraded.add(caller);
    }
  }

  return { outage: [...outage].sort(), degraded: [...degraded].sort() };
}
""",
                        "typescript": """function computeBlastRadius(
  dependencies: Array<{ service: string; depends_on: string; type: string }>,
  failedServices: string[]
): { outage: string[]; degraded: string[] } {
  const hardRev = new Map<string, string[]>();
  const softRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on)!.push(edge.service);
  }

  const outage = new Set<string>(failedServices);
  const queue: string[] = [...outage];
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!outage.has(caller)) {
        outage.add(caller);
        queue.push(caller);
      }
    }
  }

  const degraded = new Set<string>();
  for (const node of outage) {
    for (const caller of softRev.get(node) || []) {
      if (!outage.has(caller)) degraded.add(caller);
    }
  }

  return { outage: [...outage].sort(), degraded: [...degraded].sort() };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "hard_transitive_chain_and_soft_bulkhead_boundary",
                            "args": [
                                [
                                    {"service": "api", "depends_on": "auth", "type": "hard"},
                                    {"service": "web", "depends_on": "api", "type": "hard"},
                                    {"service": "checkout", "depends_on": "auth", "type": "hard"},
                                    {"service": "search", "depends_on": "auth", "type": "soft"},
                                    {"service": "portal", "depends_on": "search", "type": "hard"},
                                ],
                                ["auth"],
                            ],
                            "expected": {"outage": ["api", "auth", "checkout", "web"], "degraded": ["search"]},
                        },
                        {
                            "name": "hard_cycle_and_dual_hard_soft_caller_stays_in_outage",
                            "args": [
                                [
                                    {"service": "a", "depends_on": "b", "type": "hard"},
                                    {"service": "b", "depends_on": "a", "type": "hard"},
                                    {"service": "c", "depends_on": "a", "type": "hard"},
                                    {"service": "c", "depends_on": "b", "type": "soft"},
                                    {"service": "d", "depends_on": "b", "type": "soft"},
                                ],
                                ["a"],
                            ],
                            "expected": {"outage": ["a", "b", "c"], "degraded": ["d"]},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "soft_only_leaf_does_not_cascade_past_caller",
                            "args": [
                                [
                                    {"service": "web", "depends_on": "reco", "type": "soft"},
                                    {"service": "portal", "depends_on": "web", "type": "hard"},
                                ],
                                ["reco"],
                            ],
                            "expected": {"outage": ["reco"], "degraded": ["web"]},
                        },
                        {
                            "name": "empty_failures_returns_empty_sets",
                            "args": [
                                [{"service": "api", "depends_on": "db", "type": "hard"}],
                                [],
                            ],
                            "expected": {"outage": [], "degraded": []},
                        },
                    ],
                    "expected_complexity": {"time": "O(V log V + E)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Build two reverse adjacency lists mapping `depends_on -> [caller, ...]`: one for `'hard'` edges and one for `'soft'` edges.",
                        "Run BFS/DFS from `failed_services` across `hard_rev` only to compute the complete `outage` set.",
                        "Then scan `soft_rev` from every node in `outage`, adding callers not already in `outage` to `degraded`.",
                    ],
                    "hint_ladder_zh": [
                        "分别构建强依赖与弱依赖的反向邻接表（`depends_on -> [调用方]`）。",
                        "从 `failed_services` 出发仅沿强依赖反向边做 BFS/DFS，得到完整的 `outage` 集合。",
                        "遍历 `outage` 中每个节点的弱依赖调用方，剔除已在 `outage` 中的节点即得 `degraded` 集合。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Single-Point-of-Failure (SPOF) Impact Ranking",
                    "title_zh": "Part 2：单点故障（SPOF）影响面排序",
                    "prompt_markdown_en": """### Problem Statement
To prioritize chaos engineering and redundancy investments, SRE leadership wants every service ranked by how large its blast radius would be if it failed alone.

Write `rank_spof_services(services, dependencies)` (JS/TS: `rankSpofServices(services, dependencies)`):
- `services`: list of unique service names to evaluate.
- `dependencies`: same edge list as Part 1 (`{"service": str, "depends_on": str, "type": "hard" | "soft"}`).
- For each service `s` in `services`, compute its blast radius using Part 1's rules when `failed_services = [s]`:
  - `outage_count`: `len(outage)` (includes `s` itself).
  - `degraded_count`: `len(degraded)`.
  - `total_impact`: `outage_count + degraded_count`.
- Return a list of dicts:
  `{"service": str, "outage_count": int, "degraded_count": int, "total_impact": int}`
  sorted by:
  1. `total_impact` **descending**,
  2. `outage_count` **descending** (hard outages rank above soft degradations on equal total impact),
  3. `service` name **ascending** (alphabetical tie-breaker).

### Example
```text
services = ["db", "auth", "reco", "api", "web"]
dependencies = [
  {"service": "auth", "depends_on": "db",   "type": "hard"},
  {"service": "api",  "depends_on": "auth", "type": "hard"},
  {"service": "web",  "depends_on": "api",  "type": "hard"},
  {"service": "api",  "depends_on": "reco", "type": "soft"},
  {"service": "web",  "depends_on": "reco", "type": "soft"}
]
Output:
[
  {"service": "db",   "outage_count": 4, "degraded_count": 0, "total_impact": 4},
  {"service": "auth", "outage_count": 3, "degraded_count": 0, "total_impact": 3},
  {"service": "reco", "outage_count": 1, "degraded_count": 2, "total_impact": 3},
  {"service": "api",  "outage_count": 2, "degraded_count": 0, "total_impact": 2},
  {"service": "web",  "outage_count": 1, "degraded_count": 0, "total_impact": 1}
]
```""",
                    "prompt_markdown_zh": """### 题目要求
为了确定混沌演练与多活冗余改造的优先级，SRE 团队需要将所有服务按“单点宕机影响面”从高到低排序。

实现 `rank_spof_services(services, dependencies)`（JS/TS 为 `rankSpofServices(services, dependencies)`）：
- `services`：待评估的唯一服务名列表。
- `dependencies`：与 Part 1 相同的依赖边列表。
- 对 `services` 中的每个服务 `s`，模拟其单独宕机（`failed_services = [s]`），沿用 Part 1 规则计算：
  - `outage_count`：宕机服务总数（包含 `s` 自身）；
  - `degraded_count`：降级服务总数；
  - `total_impact`：`outage_count + degraded_count`。
- 返回字典列表 `{"service": str, "outage_count": int, "degraded_count": int, "total_impact": int}`，排序规则：
  1. `total_impact` **降序**；
  2. 并列时 `outage_count` **降序**（总波及数相同时，造成强宕机更多的风险更高）；
  3. 再并列按 `service` 名称**字母序升序**。

### 示例
```text
db(total=4, outage=4) > auth(total=3, outage=3) > reco(total=3, outage=1, degraded=2) > api(total=2) > web(total=1)
```""",
                    "glossary_en": {
                        "SPOF (Single Point of Failure)": "A component whose failure disrupts a large portion of the system due to upstream dependencies.",
                        "tie-breaker": "Secondary and tertiary sort criteria guaranteeing a unique, deterministic ranking.",
                    },
                    "glossary_zh": {
                        "单点故障 (SPOF)": "一旦宕机便会连带影响大量上游业务的关键基础设施或核心服务。",
                        "平局排序规则": "用于在主指标相同时确定唯一排序的次级比较条件。",
                    },
                    "reading_traps": [
                        "Primary sort is `total_impact` descending, secondary is `outage_count` descending, tertiary is `service` ascending",
                        "Outage count ALWAYS includes the failed service `s` itself (minimum outage_count is 1)",
                        "Build the reverse adjacency maps ONCE outside the per-service loop for clean O(V * (V + E)) performance",
                    ],
                    "entry_function": {
                        "python": "rank_spof_services",
                        "javascript": "rankSpofServices",
                        "typescript": "rankSpofServices",
                    },
                    "starter_code": {
                        "python": """def rank_spof_services(services: list[str], dependencies: list[dict]) -> list[dict]:
    # Write your solution here
    pass
""",
                        "javascript": """function rankSpofServices(services, dependencies) {
  // Write your solution here
}
""",
                        "typescript": """function rankSpofServices(
  services: string[],
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): Array<{ service: string; outage_count: number; degraded_count: number; total_impact: number }> {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque


def rank_spof_services(services: list[str], dependencies: list[dict]) -> list[dict]:
    hard_rev: dict[str, list[str]] = {}
    soft_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        dep = edge["depends_on"]
        svc = edge["service"]
        if edge["type"] == "hard":
            hard_rev.setdefault(dep, []).append(svc)
        elif edge["type"] == "soft":
            soft_rev.setdefault(dep, []).append(svc)

    results: list[dict] = []
    for svc in services:
        outage = {svc}
        q = deque([svc])
        while q:
            cur = q.popleft()
            for caller in hard_rev.get(cur, []):
                if caller not in outage:
                    outage.add(caller)
                    q.append(caller)

        degraded: set[str] = set()
        for node in outage:
            for caller in soft_rev.get(node, []):
                if caller not in outage:
                    degraded.add(caller)

        oc = len(outage)
        dc = len(degraded)
        results.append(
            {
                "service": svc,
                "outage_count": oc,
                "degraded_count": dc,
                "total_impact": oc + dc,
            }
        )

    results.sort(key=lambda r: (-r["total_impact"], -r["outage_count"], r["service"]))
    return results
""",
                        "javascript": """function rankSpofServices(services, dependencies) {
  const hardRev = new Map();
  const softRev = new Map();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on).push(edge.service);
  }

  const results = services.map((svc) => {
    const outage = new Set([svc]);
    const queue = [svc];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const degraded = new Set();
    for (const node of outage) {
      for (const caller of softRev.get(node) || []) {
        if (!outage.has(caller)) degraded.add(caller);
      }
    }
    const oc = outage.size;
    const dc = degraded.size;
    return { service: svc, outage_count: oc, degraded_count: dc, total_impact: oc + dc };
  });

  results.sort((a, b) => {
    if (b.total_impact !== a.total_impact) return b.total_impact - a.total_impact;
    if (b.outage_count !== a.outage_count) return b.outage_count - a.outage_count;
    return a.service < b.service ? -1 : a.service > b.service ? 1 : 0;
  });
  return results;
}
""",
                        "typescript": """function rankSpofServices(
  services: string[],
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): Array<{ service: string; outage_count: number; degraded_count: number; total_impact: number }> {
  const hardRev = new Map<string, string[]>();
  const softRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on)!.push(edge.service);
  }

  const results = services.map((svc) => {
    const outage = new Set<string>([svc]);
    const queue: string[] = [svc];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const degraded = new Set<string>();
    for (const node of outage) {
      for (const caller of softRev.get(node) || []) {
        if (!outage.has(caller)) degraded.add(caller);
      }
    }
    const oc = outage.size;
    const dc = degraded.size;
    return { service: svc, outage_count: oc, degraded_count: dc, total_impact: oc + dc };
  });

  results.sort((a, b) => {
    if (b.total_impact !== a.total_impact) return b.total_impact - a.total_impact;
    if (b.outage_count !== a.outage_count) return b.outage_count - a.outage_count;
    return a.service < b.service ? -1 : a.service > b.service ? 1 : 0;
  });
  return results;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "ranks_by_total_impact_then_outage_count",
                            "args": [
                                ["db", "auth", "reco", "api", "web"],
                                [
                                    {"service": "auth", "depends_on": "db", "type": "hard"},
                                    {"service": "api", "depends_on": "auth", "type": "hard"},
                                    {"service": "web", "depends_on": "api", "type": "hard"},
                                    {"service": "api", "depends_on": "reco", "type": "soft"},
                                    {"service": "web", "depends_on": "reco", "type": "soft"},
                                ],
                            ],
                            "expected": [
                                {"service": "db", "outage_count": 4, "degraded_count": 0, "total_impact": 4},
                                {"service": "auth", "outage_count": 3, "degraded_count": 0, "total_impact": 3},
                                {"service": "reco", "outage_count": 1, "degraded_count": 2, "total_impact": 3},
                                {"service": "api", "outage_count": 2, "degraded_count": 0, "total_impact": 2},
                                {"service": "web", "outage_count": 1, "degraded_count": 0, "total_impact": 1},
                            ],
                        },
                        {
                            "name": "alphabetical_tie_break_on_isolated_services",
                            "args": [["z_svc", "a_svc"], []],
                            "expected": [
                                {"service": "a_svc", "outage_count": 1, "degraded_count": 0, "total_impact": 1},
                                {"service": "z_svc", "outage_count": 1, "degraded_count": 0, "total_impact": 1},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "hard_cycle_members_share_identical_impact",
                            "args": [
                                ["c", "a", "b"],
                                [
                                    {"service": "a", "depends_on": "b", "type": "hard"},
                                    {"service": "b", "depends_on": "c", "type": "hard"},
                                    {"service": "c", "depends_on": "a", "type": "hard"},
                                ],
                            ],
                            "expected": [
                                {"service": "a", "outage_count": 3, "degraded_count": 0, "total_impact": 3},
                                {"service": "b", "outage_count": 3, "degraded_count": 0, "total_impact": 3},
                                {"service": "c", "outage_count": 3, "degraded_count": 0, "total_impact": 3},
                            ],
                        },
                        {
                            "name": "empty_services_returns_empty_list",
                            "args": [[], []],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(V * (V + E))", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Pre-build `hard_rev` and `soft_rev` maps once before iterating over `services`.",
                        "Run the Part 1 blast-radius BFS for each service `s` individually to get `outage_count` and `degraded_count`.",
                        "Sort the result list by key `(-total_impact, -outage_count, service)`.",
                    ],
                    "hint_ladder_zh": [
                        "先一次性建好强弱依赖的反向邻接表，避免循环中重复建图。",
                        "对 `services` 中每个服务单独跑一次 Part 1 的传播 BFS 统计 `outage_count` 和 `degraded_count`。",
                        "最后按 `(-total_impact, -outage_count, service)` 排序输出。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Multi-AZ Single-Zone Outage & Tier-1 Quorum Validator",
                    "title_zh": "Part 3：单可用区宕机演练与 Tier-1 服务法定人数校验",
                    "prompt_markdown_en": """### Problem Statement
A core SRE resilience requirement is **N+1 Availability Zone (AZ) survivability**: losing any **single** availability zone must never cause an `"outage"` in any **Tier-1** service—neither directly (dropping below its `min_quorum`) nor indirectly via a `"hard"` dependency on a lower-tier service that loses quorum!

Write `validate_az_quorum(services, dependencies)` (JS/TS: `validateAzQuorum(services, dependencies)`):
- Each service in `services` is:
  `{"name": str, "tier": int, "min_quorum": int, "az_replicas": dict[str, int]}`
  where `tier == 1` marks a mission-critical Tier-1 service, and `az_replicas` maps `{az_name: replica_count}`.
- `dependencies`: same list of `{"service": str, "depends_on": str, "type": "hard" | "soft"}`.
- Collect every distinct AZ name appearing across all services' `az_replicas` maps.
- For each single AZ failure scenario (`az` goes completely offline):
  1. For every service `s` (of **any tier**), its surviving replicas equal `sum(az_replicas.values()) - az_replicas.get(az, 0)`. If `surviving < s["min_quorum"]`, `s` enters initial `"outage"`.
  2. Propagate `"outage"` transitively backwards along `"hard"` edges in `dependencies` (just like Part 1; `"soft"` edges do NOT propagate `"outage"`).
  3. Find all **`tier == 1`** services in `"outage"`, sorted alphabetically.
  4. If that list is non-empty, record `vulnerable_azs[az] = sorted_failed_tier1_services`.
- Return `{"resilient": len(vulnerable_azs) == 0, "vulnerable_azs": vulnerable_azs}`.

### Example
```text
services = [
  {"name": "checkout", "tier": 1, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 2, "az-c": 2}},
  {"name": "config",   "tier": 2, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 1}}
]
dependencies = [{"service": "checkout", "depends_on": "config", "type": "hard"}]

If az-a fails: config drops to 1 replica (< 2) -> outage -> propagates via hard edge to Tier-1 checkout!
Output: {"resilient": False, "vulnerable_azs": {"az-a": ["checkout"]}}
```""",
                    "prompt_markdown_zh": """### 题目要求
SRE 高可用架构的核心基线是**单可用区（AZ）容灾**：任意**单个**可用区整体宕机时，任何 **Tier-1** 核心服务都不得发生 `"outage"`——既不能因自身存活副本低于 `min_quorum` 宕机，也不能因强依赖了某个单区部署的 Tier-2/3 服务而被连带拖垮。

实现 `validate_az_quorum(services, dependencies)`（JS/TS 为 `validateAzQuorum(services, dependencies)`）：
- `services` 中每项为 `{"name": str, "tier": int, "min_quorum": int, "az_replicas": dict[str, int]}`，`tier == 1` 表示核心 Tier-1 服务。
- `dependencies` 同 Part 1（`{"service": str, "depends_on": str, "type": "hard" | "soft"}`）。
- 收集所有服务 `az_replicas` 中出现过的全部可用区名称。
- 逐一模拟**单个可用区 `az` 完全失联**的场景：
  1. 对**所有服务**（不限 tier）计算剩余副本数 `sum(az_replicas.values()) - az_replicas.get(az, 0)`；若 `< min_quorum`，该服务进入初始 `"outage"`。
  2. 仅沿 `"hard"` 依赖边反向传递 `"outage"`（`"soft"` 弱依赖不会传播 `"outage"`）。
  3. 筛选出处于 `"outage"` 中的所有 **`tier == 1`** 服务并按字母序排序。
  4. 若列表非空，记入 `vulnerable_azs[az] = sorted_failed_tier1_services`。
- 返回 `{"resilient": len(vulnerable_azs) == 0, "vulnerable_azs": vulnerable_azs}`。

### 示例
```text
checkout(tier 1) 在 3 个区各有 2 副本，但强依赖部署集中在 az-a 的 config(tier 2, min_quorum=2)。
当 az-a 宕机时 config 仅剩 1 副本失活并连带导致 checkout 宕机：
输出: {"resilient": False, "vulnerable_azs": {"az-a": ["checkout"]}}
```""",
                    "glossary_en": {
                        "quorum": "Minimum number of healthy replicas required for a service to remain operational and serve traffic.",
                        "tier-1 inversion": "Reliability anti-pattern where a Tier-1 service takes a hard dependency on a lower-tier, less-resilient service.",
                    },
                    "glossary_zh": {
                        "法定人数 (Quorum)": "服务维持正常对外提供能力所需的最低健康副本数量。",
                        "等级倒挂": "核心 Tier-1 服务强依赖低可靠性的 Tier-2/3 服务导致容灾失效的架构反模式。",
                    },
                    "reading_traps": [
                        "Check quorum failure across ALL tiers first, because a failing Tier-2 dependency can knock out a Tier-1 caller via a hard edge",
                        "Only report Tier-1 services in `vulnerable_azs[az]`, and omit AZs where zero Tier-1 services fail",
                        "Soft dependencies do NOT cause an outage in the Tier-1 caller",
                    ],
                    "entry_function": {
                        "python": "validate_az_quorum",
                        "javascript": "validateAzQuorum",
                        "typescript": "validateAzQuorum",
                    },
                    "starter_code": {
                        "python": """def validate_az_quorum(services: list[dict], dependencies: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function validateAzQuorum(services, dependencies) {
  // Write your solution here
}
""",
                        "typescript": """function validateAzQuorum(
  services: Array<{ name: string; tier: number; min_quorum: number; az_replicas: Record<string, number> }>,
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): { resilient: boolean; vulnerable_azs: Record<string, string[]> } {
  return { resilient: true, vulnerable_azs: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque


def validate_az_quorum(services: list[dict], dependencies: list[dict]) -> dict:
    hard_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        if edge["type"] == "hard":
            hard_rev.setdefault(edge["depends_on"], []).append(edge["service"])

    all_azs: set[str] = set()
    tier1_names: set[str] = set()
    totals: dict[str, int] = {}
    for s in services:
        name = s["name"]
        if s["tier"] == 1:
            tier1_names.add(name)
        az_map = s.get("az_replicas", {})
        totals[name] = sum(az_map.values())
        all_azs.update(az_map.keys())

    vulnerable: dict[str, list[str]] = {}
    for az in sorted(all_azs):
        outage: set[str] = set()
        for s in services:
            name = s["name"]
            surviving = totals[name] - s.get("az_replicas", {}).get(az, 0)
            if surviving < s["min_quorum"]:
                outage.add(name)

        q = deque(outage)
        while q:
            cur = q.popleft()
            for caller in hard_rev.get(cur, []):
                if caller not in outage:
                    outage.add(caller)
                    q.append(caller)

        failed_t1 = sorted(name for name in outage if name in tier1_names)
        if failed_t1:
            vulnerable[az] = failed_t1

    return {"resilient": len(vulnerable) == 0, "vulnerable_azs": vulnerable}
""",
                        "javascript": """function validateAzQuorum(services, dependencies) {
  const hardRev = new Map();
  for (const edge of dependencies) {
    if (edge.type === "hard") {
      if (!hardRev.has(edge.depends_on)) hardRev.set(edge.depends_on, []);
      hardRev.get(edge.depends_on).push(edge.service);
    }
  }

  const allAzs = new Set();
  const tier1 = new Set();
  const totals = new Map();
  for (const s of services) {
    if (s.tier === 1) tier1.add(s.name);
    let tot = 0;
    for (const [az, cnt] of Object.entries(s.az_replicas || {})) {
      allAzs.add(az);
      tot += cnt;
    }
    totals.set(s.name, tot);
  }

  const vulnerable = {};
  for (const az of [...allAzs].sort()) {
    const outage = new Set();
    for (const s of services) {
      const lost = (s.az_replicas && s.az_replicas[az]) || 0;
      if (totals.get(s.name) - lost < s.min_quorum) {
        outage.add(s.name);
      }
    }
    const queue = [...outage];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const failedT1 = [...outage].filter((n) => tier1.has(n)).sort();
    if (failedT1.length) vulnerable[az] = failedT1;
  }

  return { resilient: Object.keys(vulnerable).length === 0, vulnerable_azs: vulnerable };
}
""",
                        "typescript": """function validateAzQuorum(
  services: Array<{ name: string; tier: number; min_quorum: number; az_replicas: Record<string, number> }>,
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): { resilient: boolean; vulnerable_azs: Record<string, string[]> } {
  const hardRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    if (edge.type === "hard") {
      if (!hardRev.has(edge.depends_on)) hardRev.set(edge.depends_on, []);
      hardRev.get(edge.depends_on)!.push(edge.service);
    }
  }

  const allAzs = new Set<string>();
  const tier1 = new Set<string>();
  const totals = new Map<string, number>();
  for (const s of services) {
    if (s.tier === 1) tier1.add(s.name);
    let tot = 0;
    for (const [az, cnt] of Object.entries(s.az_replicas || {})) {
      allAzs.add(az);
      tot += cnt;
    }
    totals.set(s.name, tot);
  }

  const vulnerable: Record<string, string[]> = {};
  for (const az of [...allAzs].sort()) {
    const outage = new Set<string>();
    for (const s of services) {
      const lost = (s.az_replicas && s.az_replicas[az]) || 0;
      if (totals.get(s.name)! - lost < s.min_quorum) {
        outage.add(s.name);
      }
    }
    const queue: string[] = [...outage];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const failedT1 = [...outage].filter((n) => tier1.has(n)).sort();
    if (failedT1.length) vulnerable[az] = failedT1;
  }

  return { resilient: Object.keys(vulnerable).length === 0, vulnerable_azs: vulnerable };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "hidden_tier2_hard_dependency_breaks_tier1_in_single_az",
                            "args": [
                                [
                                    {"name": "checkout", "tier": 1, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 2, "az-c": 2}},
                                    {"name": "config", "tier": 2, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 1}},
                                ],
                                [{"service": "checkout", "depends_on": "config", "type": "hard"}],
                            ],
                            "expected": {"resilient": False, "vulnerable_azs": {"az-a": ["checkout"]}},
                        },
                        {
                            "name": "soft_dependency_on_fragile_tier2_remains_resilient",
                            "args": [
                                [
                                    {"name": "checkout", "tier": 1, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 2, "az-c": 2}},
                                    {"name": "pay", "tier": 1, "min_quorum": 3, "az_replicas": {"az-a": 2, "az-b": 2, "az-c": 2}},
                                    {"name": "reco", "tier": 2, "min_quorum": 2, "az_replicas": {"az-a": 2}},
                                ],
                                [{"service": "checkout", "depends_on": "reco", "type": "soft"}],
                            ],
                            "expected": {"resilient": True, "vulnerable_azs": {}},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "two_az_database_fails_under_both_azs_and_cascades_to_api",
                            "args": [
                                [
                                    {"name": "db", "tier": 1, "min_quorum": 3, "az_replicas": {"az-a": 2, "az-b": 2}},
                                    {"name": "api", "tier": 1, "min_quorum": 2, "az_replicas": {"az-a": 2, "az-b": 2, "az-c": 2}},
                                ],
                                [{"service": "api", "depends_on": "db", "type": "hard"}],
                            ],
                            "expected": {
                                "resilient": False,
                                "vulnerable_azs": {"az-a": ["api", "db"], "az-b": ["api", "db"]},
                            },
                        },
                        {
                            "name": "empty_services_is_resilient",
                            "args": [[], []],
                            "expected": {"resilient": True, "vulnerable_azs": {}},
                        },
                    ],
                    "expected_complexity": {"time": "O(Z * (V + E))", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Collect the union of all AZ keys across every service's `az_replicas` map, and precompute each service's total replicas.",
                        "For each AZ, seed `outage` with every service (any tier!) whose `total - az_replicas.get(az, 0) < min_quorum`.",
                        "Propagate `outage` along `hard` reverse edges via BFS, then filter the final `outage` set down to `tier == 1` services.",
                    ],
                    "hint_ladder_zh": [
                        "收集全部出现过的可用区名，并预计算每个服务的总副本数。",
                        "逐个模拟单可用区 `az` 失联：先把所有存活副本不足 `min_quorum` 的服务（不限 tier）加入初始 `outage`。",
                        "沿反向 `hard` 依赖边 BFS 传播 `outage`，最后筛出其中 `tier == 1` 的服务写入 `vulnerable_azs`。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 8 (Senior): Infrastructure-as-Code Drift Detector & Safe Apply Planner
    # =========================================================================
    {
        "slug": "devops-terraform-plan-senior",
        "title": "Infrastructure-as-Code Drift Detector & Safe Apply Planner",
        "domain": "devops",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Infrastructure-as-Code Drift Detector & Safe Apply Planner",
            "title_zh": "IaC 资源漂移检测、变更依赖排序与破坏性变更门禁",
            "domain": "devops",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Classify Infrastructure-as-Code resource drift with ForceNew immutability rules, synthesize dependency-safe apply plans with create_before_destroy, and enforce Policy-as-Code guardrails.",
            "summary_zh": "实现基于不可变属性（ForceNew）的 IaC 资源漂移分类、支持 `create_before_destroy` 的依赖安全执行计划排序，以及阻断高危破坏性变更的 Policy-as-Code 安全门禁。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Terraform Remote State Locking & Immutable vs In-Place Infrastructure",
                    "topic_zh": "Terraform 远程状态锁、漂移治理与不可变基础设施权衡",
                    "prompt_en": "Two engineers trigger `terraform apply` on the same production workspace simultaneously, while a third engineer edits an RDS parameter group in the AWS console. Explain how remote state locking prevents state corruption, and discuss when you should prefer immutable replacement (`create_before_destroy`) over in-place mutation.",
                    "prompt_zh": "两名工程师同时对同一生产工作区触发 `terraform apply`，同时第三名同事在云控制台手动修改了 RDS 参数组。请说明远程状态锁如何防止状态损坏，并权衡不可变替换（`create_before_destroy`）与原地更新（in-place）的适用场景。",
                    "key_points": [
                        "Remote state locking (e.g., S3 native lockfile / DynamoDB / Terraform Cloud) acquires an atomic lease before plan/apply so concurrent writers never overwrite each other or orphan cloud resources",
                        "Immutable replacement eliminates configuration snowflaking/drift on stateless compute (AMIs, Launch Templates, ASGs) and pairs with `create_before_destroy` to preserve zero-downtime capacity",
                        "In-place updates remain essential for stateful data stores (RDS, EBS, Kafka disks) where destroy-and-recreate causes unacceptable data loss or multi-hour restore downtime",
                        "Prevent console drift via read-only human prod roles, scheduled drift-detection plans, and `prevent_destroy` lifecycle meta-arguments on critical stateful resources",
                    ],
                    "follow_ups": [
                        "What happens if a CI runner crashes mid-`terraform apply` while holding the state lock, and what must you verify before running `terraform force-unlock`?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Policy-as-Code (OPA / Sentinel) Guardrails in GitOps CI/CD",
                    "topic_zh": "GitOps 流水线中的 Policy-as-Code（OPA）安全门禁",
                    "prompt_en": "An accidental variable rename in a Terraform module caused `terraform plan` to schedule destroying and recreating the production PostgreSQL cluster, and a reviewer missed the diff in a 400-line plan output. How do you enforce automated Policy-as-Code (OPA / Conftest) checks on plan JSON in CI?",
                    "prompt_zh": "一次 Terraform 模块变量重命名意外触发了生产 PostgreSQL 集群的销毁重建，而评审人在 400 行 plan 日志中漏看了这一行。如何在 CI 流水线中基于 `terraform plan` JSON 落地 Policy-as-Code（OPA / Conftest）自动化门禁？",
                    "key_points": [
                        "Export `terraform show -json tfplan` in CI and evaluate declarative OPA Rego rules against `resource_changes` before allowing `apply`",
                        "Enforce hard-deny policies for high-risk actions: destroying/replacing stateful prod databases, public S3 ACLs, `0.0.0.0/0` SSH ingress, or blast-radius thresholds (max replacement percentage)",
                        "Surface concise human-readable plan summaries (PR comments highlighting destroys/replaces in red) alongside machine-enforced policy pass/fail status",
                        "Design a time-bounded, audited break-glass exception workflow requiring dual approval (e.g., Staff SRE + Security) for legitimate planned migrations",
                    ],
                    "follow_ups": [
                        "Why should `terraform apply` execute the exact saved binary plan file (`tfplan`) evaluated by OPA rather than re-running an unpinned `terraform apply -auto-approve`?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Resource Drift & Action Classifier",
                    "title_zh": "Part 1：IaC 资源漂移与变更动作分类",
                    "prompt_markdown_en": """### Background
Before modifying cloud infrastructure, Terraform compares the **desired** configuration declared in code against the **live state** observed in the cloud provider, taking into account immutable (`ForceNew`) provider schema attributes that require destroying and recreating a resource.

### Problem Statement
Write `classify_iac_diff(desired, live_state, force_new_keys)` (JS/TS: `classifyIacDiff(desired, liveState, forceNewKeys)`):
- `desired`: `{resource_id: {"type": str, "attrs": dict}}`
- `live_state`: `{resource_id: {"type": str, "attrs": dict}}`
- `force_new_keys`: `{resource_type: list[str]}` listing immutable attribute keys for each resource type.
- For every `resource_id` present in `desired` or `live_state` (union of keys), classify its action:
  1. In `desired` only -> `"create"`
  2. In `live_state` only -> `"destroy"`
  3. In both:
     - If `desired[id]["type"] != live_state[id]["type"]` -> `"replace"`
     - Else compare `desired_attrs` vs `live_attrs` key-by-key (using strict deep equality where e.g. `1` and `True` are distinct):
       - If every key and value matches identically -> `"no_op"`
       - Otherwise, collect all attribute keys that were **added**, **removed**, or **modified**. If **any** such key belongs to `force_new_keys.get(res_type, [])` -> `"replace"`
       - Otherwise -> `"update_in_place"`
- Return `{resource_id: action}`.

### Example
```text
desired = {
  "web": {"type": "ec2", "attrs": {"ami": "ami-2", "tags": {"env": "prod"}}},
  "sg":  {"type": "sg",  "attrs": {"ports": [80, 443]}},
  "new_bucket": {"type": "s3", "attrs": {"acl": "private"}}
}
live_state = {
  "web": {"type": "ec2", "attrs": {"ami": "ami-1", "tags": {"env": "prod"}}},
  "sg":  {"type": "sg",  "attrs": {"ports": [80]}},
  "old_vm": {"type": "ec2", "attrs": {"ami": "ami-1"}}
}
force_new_keys = {"ec2": ["ami", "subnet_id"]}

Output: {"web": "replace", "sg": "update_in_place", "new_bucket": "create", "old_vm": "destroy"}
```""",
                    "prompt_markdown_zh": """### 背景
在执行云资源变更前，Terraform 会对比代码声明的**期望配置（desired）**与云端观测到的**现网状态（live_state）**，并结合资源 Schema 中的不可变属性（`ForceNew`）决定是原地修改还是销毁重建。

### 题目要求
实现 `classify_iac_diff(desired, live_state, force_new_keys)`（JS/TS 为 `classifyIacDiff(desired, liveState, forceNewKeys)`）：
- `desired`：`{resource_id: {"type": str, "attrs": dict}}`
- `live_state`：`{resource_id: {"type": str, "attrs": dict}}`
- `force_new_keys`：`{resource_type: list[str]}`，定义各资源类型一旦变化即触发重建的不可变属性键。
- 对 `desired` 与 `live_state` 并集中的每个 `resource_id` 分类：
  1. 仅在 `desired` 中 -> `"create"`
  2. 仅在 `live_state` 中 -> `"destroy"`
  3. 两侧均存在：
     - 若 `type` 发生改变 -> `"replace"`
     - 否则逐键对比 `attrs`（使用严格深度相等，如 `1` 与 `True` 视为不同）：
       - 完全一致 -> `"no_op"`
       - 若任意**新增、删除或值变更**的属性键属于 `force_new_keys.get(res_type, [])` -> `"replace"`
       - 否则 -> `"update_in_place"`
- 返回 `{resource_id: action}`。

### 示例
```text
web 的 ec2.ami 属于 force_new_keys 且变更 -> "replace"
sg 的 ports 变更但不在 force_new_keys -> "update_in_place"
new_bucket 仅在 desired -> "create"；old_vm 仅在 live_state -> "destroy"
```""",
                    "glossary_en": {
                        "ForceNew attribute": "An immutable cloud resource field (such as an EC2 AMI or subnet ID) that cannot be mutated in place and forces destroy+recreate.",
                        "configuration drift": "Divergence between declared Infrastructure-as-Code state and live cloud resource attributes.",
                    },
                    "glossary_zh": {
                        "ForceNew 不可变属性": "云资源无法原地修改的字段（如虚拟机镜像 AMI、子网 ID），修改它们必须销毁重建。",
                        "配置漂移 (Drift)": "现网云资源实际属性与 IaC 代码声明产生偏离的现象。",
                    },
                    "reading_traps": [
                        "Adding OR removing a ForceNew attribute key (not only modifying an existing one) must also classify as 'replace'",
                        "Changing a resource's 'type' forces 'replace' even if attrs happen to match",
                        "Use deep equality for nested dict/list attribute values (and in Python guard `type(a) is type(b)` so `1` != `True`)",
                    ],
                    "entry_function": {
                        "python": "classify_iac_diff",
                        "javascript": "classifyIacDiff",
                        "typescript": "classifyIacDiff",
                    },
                    "starter_code": {
                        "python": """def classify_iac_diff(
    desired: dict[str, dict],
    live_state: dict[str, dict],
    force_new_keys: dict[str, list[str]],
) -> dict[str, str]:
    # Write your solution here
    pass
""",
                        "javascript": """function classifyIacDiff(desired, liveState, forceNewKeys) {
  // Write your solution here
}
""",
                        "typescript": """function classifyIacDiff(
  desired: Record<string, { type: string; attrs: Record<string, any> }>,
  liveState: Record<string, { type: string; attrs: Record<string, any> }>,
  forceNewKeys: Record<string, string[]>
): Record<string, string> {
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def classify_iac_diff(
    desired: dict[str, dict],
    live_state: dict[str, dict],
    force_new_keys: dict[str, list[str]],
) -> dict[str, str]:
    def deep_equal(a, b) -> bool:
        if type(a) is not type(b):
            return False
        if isinstance(a, dict):
            if a.keys() != b.keys():
                return False
            return all(deep_equal(a[k], b[k]) for k in a)
        if isinstance(a, list):
            if len(a) != len(b):
                return False
            return all(deep_equal(x, y) for x, y in zip(a, b))
        return a == b

    result: dict[str, str] = {}
    all_ids = set(desired.keys()) | set(live_state.keys())
    for rid in all_ids:
        in_des = rid in desired
        in_live = rid in live_state
        if in_des and not in_live:
            result[rid] = "create"
        elif in_live and not in_des:
            result[rid] = "destroy"
        else:
            d_res = desired[rid]
            l_res = live_state[rid]
            if d_res["type"] != l_res["type"]:
                result[rid] = "replace"
                continue
            d_attrs = d_res.get("attrs", {})
            l_attrs = l_res.get("attrs", {})
            changed_keys: set[str] = set()
            for k in set(d_attrs.keys()) | set(l_attrs.keys()):
                if k not in d_attrs or k not in l_attrs or not deep_equal(d_attrs[k], l_attrs[k]):
                    changed_keys.add(k)
            if not changed_keys:
                result[rid] = "no_op"
            else:
                immutable = set(force_new_keys.get(d_res["type"], []))
                result[rid] = "replace" if (changed_keys & immutable) else "update_in_place"
    return result
""",
                        "javascript": """function classifyIacDiff(desired, liveState, forceNewKeys) {
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const deepEqual = (a, b) => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return ka.length === kb.length && ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]));
    }
    return false;
  };

  const result = {};
  const allIds = new Set([...Object.keys(desired), ...Object.keys(liveState)]);
  for (const rid of allIds) {
    const inDes = Object.prototype.hasOwnProperty.call(desired, rid);
    const inLive = Object.prototype.hasOwnProperty.call(liveState, rid);
    if (inDes && !inLive) {
      result[rid] = "create";
    } else if (inLive && !inDes) {
      result[rid] = "destroy";
    } else {
      const dRes = desired[rid];
      const lRes = liveState[rid];
      if (dRes.type !== lRes.type) {
        result[rid] = "replace";
        continue;
      }
      const dAttrs = dRes.attrs || {};
      const lAttrs = lRes.attrs || {};
      const allKeys = new Set([...Object.keys(dAttrs), ...Object.keys(lAttrs)]);
      const changed = [];
      for (const k of allKeys) {
        const hasD = Object.prototype.hasOwnProperty.call(dAttrs, k);
        const hasL = Object.prototype.hasOwnProperty.call(lAttrs, k);
        if (!hasD || !hasL || !deepEqual(dAttrs[k], lAttrs[k])) {
          changed.push(k);
        }
      }
      if (!changed.length) {
        result[rid] = "no_op";
      } else {
        const immutable = new Set((forceNewKeys && forceNewKeys[dRes.type]) || []);
        result[rid] = changed.some((k) => immutable.has(k)) ? "replace" : "update_in_place";
      }
    }
  }
  return result;
}
""",
                        "typescript": """function classifyIacDiff(
  desired: Record<string, { type: string; attrs: Record<string, any> }>,
  liveState: Record<string, { type: string; attrs: Record<string, any> }>,
  forceNewKeys: Record<string, string[]>
): Record<string, string> {
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const deepEqual = (a: any, b: any): boolean => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return (
        ka.length === kb.length &&
        ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]))
      );
    }
    return false;
  };

  const result: Record<string, string> = {};
  const allIds = new Set<string>([...Object.keys(desired), ...Object.keys(liveState)]);
  for (const rid of allIds) {
    const inDes = Object.prototype.hasOwnProperty.call(desired, rid);
    const inLive = Object.prototype.hasOwnProperty.call(liveState, rid);
    if (inDes && !inLive) {
      result[rid] = "create";
    } else if (inLive && !inDes) {
      result[rid] = "destroy";
    } else {
      const dRes = desired[rid];
      const lRes = liveState[rid];
      if (dRes.type !== lRes.type) {
        result[rid] = "replace";
        continue;
      }
      const dAttrs = dRes.attrs || {};
      const lAttrs = lRes.attrs || {};
      const allKeys = new Set<string>([...Object.keys(dAttrs), ...Object.keys(lAttrs)]);
      const changed: string[] = [];
      for (const k of allKeys) {
        const hasD = Object.prototype.hasOwnProperty.call(dAttrs, k);
        const hasL = Object.prototype.hasOwnProperty.call(lAttrs, k);
        if (!hasD || !hasL || !deepEqual(dAttrs[k], lAttrs[k])) {
          changed.push(k);
        }
      }
      if (!changed.length) {
        result[rid] = "no_op";
      } else {
        const immutable = new Set<string>((forceNewKeys && forceNewKeys[dRes.type]) || []);
        result[rid] = changed.some((k) => immutable.has(k)) ? "replace" : "update_in_place";
      }
    }
  }
  return result;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "all_five_iac_actions_classified",
                            "args": [
                                {
                                    "web": {"type": "ec2", "attrs": {"ami": "ami-2", "tags": {"env": "prod"}}},
                                    "sg": {"type": "sg", "attrs": {"ports": [80, 443]}},
                                    "db": {"type": "rds", "attrs": {"engine": "pg", "backup": 7}},
                                    "bucket": {"type": "s3", "attrs": {"acl": "private"}},
                                },
                                {
                                    "web": {"type": "ec2", "attrs": {"ami": "ami-1", "tags": {"env": "prod"}}},
                                    "sg": {"type": "sg", "attrs": {"ports": [80]}},
                                    "db": {"type": "rds", "attrs": {"engine": "pg", "backup": 7}},
                                    "old_vm": {"type": "ec2", "attrs": {"ami": "ami-1"}},
                                },
                                {"ec2": ["ami", "subnet_id"], "rds": ["engine"]},
                            ],
                            "expected": {
                                "web": "replace",
                                "sg": "update_in_place",
                                "db": "no_op",
                                "bucket": "create",
                                "old_vm": "destroy",
                            },
                        },
                        {
                            "name": "added_removed_force_new_key_and_type_change",
                            "args": [
                                {
                                    "r1": {"type": "ec2", "attrs": {"subnet_id": "sub-1"}},
                                    "r2": {"type": "alb", "attrs": {"port": 443}},
                                },
                                {
                                    "r1": {"type": "ec2", "attrs": {}},
                                    "r2": {"type": "nlb", "attrs": {"port": 443}},
                                },
                                {"ec2": ["subnet_id"]},
                            ],
                            "expected": {"r1": "replace", "r2": "replace"},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "nested_dict_order_and_strict_bool_vs_int",
                            "args": [
                                {
                                    "a": {"type": "s3", "attrs": {"tags": {"k1": "v1", "k2": "v2"}}},
                                    "b": {"type": "s3", "attrs": {"versioned": True}},
                                },
                                {
                                    "a": {"type": "s3", "attrs": {"tags": {"k2": "v2", "k1": "v1"}}},
                                    "b": {"type": "s3", "attrs": {"versioned": 1}},
                                },
                                {},
                            ],
                            "expected": {"a": "no_op", "b": "update_in_place"},
                        },
                        {
                            "name": "empty_desired_and_live_state",
                            "args": [{}, {}, {"ec2": ["ami"]}],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(R * K)", "space": "O(R)"},
                    "hint_ladder": [
                        "Iterate over the union of `desired.keys()` and `live_state.keys()`.",
                        "When present in both, check `type` mismatch first, then find all attribute keys that were added, removed, or changed.",
                        "If no keys changed -> `'no_op'`; if any changed key is in `force_new_keys.get(res_type, [])` -> `'replace'`; else `'update_in_place'`.",
                    ],
                    "hint_ladder_zh": [
                        "遍历 `desired` 与 `live_state` 的键并集，先区分单边出现的 `create` 与 `destroy`。",
                        "双边均存在时先比较 `type`，再找出所有新增、删除或值不等的属性键集合。",
                        "若变更键为空返回 `'no_op'`；与 `force_new_keys[type]` 有交集返回 `'replace'`；否则返回 `'update_in_place'`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Dependency-Safe Execution Plan & Create-Before-Destroy",
                    "title_zh": "Part 2：依赖安全的执行计划排序与先建后删处理",
                    "prompt_markdown_en": """### Problem Statement
Given classified resource actions and resource dependencies, synthesize a dependency-safe sequential execution plan that honors Terraform's forward create/update order, reverse destroy order, and `create_before_destroy` lifecycle rules.

Write `build_apply_plan(actions, dependencies, create_before_destroy)` (JS/TS: `buildApplyPlan(actions, dependencies, createBeforeDestroy)`):
- `actions`: `{resource_id: action}` where `action` is `"create"`, `"update_in_place"`, `"replace"`, `"destroy"`, or `"no_op"`.
- `dependencies`: list of `[resource_id, depends_on_id]` (`resource_id` depends on `depends_on_id`).
- `create_before_destroy`: list of `resource_id`s whose `"replace"` action creates the replacement before destroying the old instance.
- **Step generation** (skip `"no_op"` resources completely):
  - `"create"` -> step `"create:" + r` (build step of `r`)
  - `"update_in_place"` -> step `"update:" + r` (build step of `r`)
  - `"destroy"` -> step `"destroy:" + r` (destroy step of `r`)
  - `"replace"` -> TWO steps `"create:" + r` (build step) and `"destroy:" + r` (destroy step), with intra-resource constraint:
    - If `r` is in `create_before_destroy`: `"create:" + r` must run **before** `"destroy:" + r`.
    - Otherwise (default): `"destroy:" + r` must run **before** `"create:" + r`.
- **Inter-resource dependency constraints** for every `[u, v]` in `dependencies` (`u` depends on `v`, considering only active steps):
  1. **Forward build order**: If `v` has a build step (`create:v` or `update:v`) AND `u` has a build step (`create:u` or `update:u`), then `build(v)` must run **before** `build(u)`.
  2. **Reverse destroy order**: If `u` has a destroy step (`destroy:u`) AND `v` has a destroy step (`destroy:v`), then `destroy:u` must run **before** `destroy:v`.
- Compute a deterministic topological ordering of all generated steps using Kahn's algorithm with a **min-heap** that always picks the **lexicographically smallest** ready step string next.
- If a cycle exists (including a `create_before_destroy` lifecycle conflict) or there are no active steps, return `[]`.

### Example
```text
actions = {"app": "replace", "lb": "replace"}
dependencies = [["app", "lb"]]  # app depends on lb

# Default (create_before_destroy = []):
# destroy:app -> destroy:lb -> create:lb -> create:app
Output: ["destroy:app", "destroy:lb", "create:lb", "create:app"]

# With create_before_destroy = ["app", "lb"]:
# create:lb -> create:app -> destroy:app -> destroy:lb
Output: ["create:lb", "create:app", "destroy:app", "destroy:lb"]
```""",
                    "prompt_markdown_zh": """### 题目要求
根据资源变更动作与资源依赖关系，生成依赖安全的串行执行计划：创建/更新沿依赖正向执行、销毁沿依赖反向执行，并正确处理 `create_before_destroy`（先建后删）生命周期约束。

实现 `build_apply_plan(actions, dependencies, create_before_destroy)`（JS/TS 为 `buildApplyPlan(actions, dependencies, createBeforeDestroy)`）：
- `actions`：`{resource_id: action}`（`"create"` / `"update_in_place"` / `"replace"` / `"destroy"` / `"no_op"`）。
- `dependencies`：`[resource_id, depends_on_id]` 列表（表示 `resource_id` 依赖 `depends_on_id`）。
- `create_before_destroy`：开启先建后删生命周期标记的 `resource_id` 列表。
- **步骤展开**（完全忽略 `"no_op"` 资源）：
  - `"create"` -> `"create:" + r`（视为 `r` 的构建步骤）
  - `"update_in_place"` -> `"update:" + r`（视为 `r` 的构建步骤）
  - `"destroy"` -> `"destroy:" + r`（视为 `r` 的销毁步骤）
  - `"replace"` -> 同时生成 `"create:" + r`（构建步骤）与 `"destroy:" + r`（销毁步骤），且满足资源内部顺序：
    - 若 `r` 在 `create_before_destroy` 中：`"create:" + r` 必须先于 `"destroy:" + r`；
    - 否则默认先删后建：`"destroy:" + r` 必须先于 `"create:" + r`。
- **资源间依赖约束**（对每条依赖 `[u, v]`，即 `u` 依赖 `v`，仅作用于已生成的活跃步骤）：
  1. **正向构建序**：若 `v` 与 `u` 均有构建步骤，则 `build(v)` 先于 `build(u)`。
  2. **反向销毁序**：若 `u` 与 `v` 均有销毁步骤，则 `destroy:u` 先于 `destroy:v`。
- 对全部步骤执行确定性拓扑排序（Kahn + 最小堆），每次从所有入度为 0 的就绪步骤中选取**字符串字典序最小**的步骤输出。
- 若存在循环依赖（包括因 `create_before_destroy` 配置冲突导致的生命周期死锁）或无任何活跃步骤，返回 `[]`。

### 示例
```text
actions = {"app": "replace", "lb": "replace"}, dependencies = [["app", "lb"]]
- 默认 create_before_destroy = [] -> ["destroy:app", "destroy:lb", "create:lb", "create:app"]
- create_before_destroy = ["app", "lb"] -> ["create:lb", "create:app", "destroy:app", "destroy:lb"]
```""",
                    "glossary_en": {
                        "create_before_destroy": "Terraform lifecycle rule that provisions the replacement resource before tearing down the existing one to minimize downtime.",
                        "lifecycle cycle": "Dependency deadlock occurring when a child resource has `create_before_destroy` enabled while a replaced parent dependency does not.",
                    },
                    "glossary_zh": {
                        "先建后删 (create_before_destroy)": "替换资源时先创建新实例再销毁旧实例以降低业务中断的生命周期策略。",
                        "生命周期循环冲突": "子资源开启先建后删而其被替换的父依赖未开启，导致建删顺序构成死锁的现象。",
                    },
                    "reading_traps": [
                        "Deduplicate step edges before incrementing in-degrees so duplicate dependency entries do not deadlock Kahn's algorithm",
                        "Always pop the lexicographically smallest ready step string from a min-heap (not a plain FIFO queue!)",
                        "A child with create_before_destroy depending on a replaced parent WITHOUT create_before_destroy creates a cycle and must return []",
                    ],
                    "entry_function": {
                        "python": "build_apply_plan",
                        "javascript": "buildApplyPlan",
                        "typescript": "buildApplyPlan",
                    },
                    "starter_code": {
                        "python": """def build_apply_plan(
    actions: dict[str, str],
    dependencies: list[list[str]],
    create_before_destroy: list[str],
) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function buildApplyPlan(actions, dependencies, createBeforeDestroy) {
  // Write your solution here
}
""",
                        "typescript": """function buildApplyPlan(
  actions: Record<string, string>,
  dependencies: [string, string][],
  createBeforeDestroy: string[]
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq


def build_apply_plan(
    actions: dict[str, str],
    dependencies: list[list[str]],
    create_before_destroy: list[str],
) -> list[str]:
    cbd = set(create_before_destroy)
    steps: set[str] = set()
    build_step: dict[str, str] = {}
    destroy_step: dict[str, str] = {}
    edges: set[tuple[str, str]] = set()

    for rid, act in actions.items():
        if act == "create":
            s = f"create:{rid}"
            steps.add(s)
            build_step[rid] = s
        elif act == "update_in_place":
            s = f"update:{rid}"
            steps.add(s)
            build_step[rid] = s
        elif act == "destroy":
            s = f"destroy:{rid}"
            steps.add(s)
            destroy_step[rid] = s
        elif act == "replace":
            cs = f"create:{rid}"
            ds = f"destroy:{rid}"
            steps.add(cs)
            steps.add(ds)
            build_step[rid] = cs
            destroy_step[rid] = ds
            if rid in cbd:
                edges.add((cs, ds))
            else:
                edges.add((ds, cs))

    if not steps:
        return []

    for u, v in dependencies:
        if v in build_step and u in build_step:
            edges.add((build_step[v], build_step[u]))
        if u in destroy_step and v in destroy_step:
            edges.add((destroy_step[u], destroy_step[v]))

    indeg = {s: 0 for s in steps}
    adj: dict[str, list[str]] = {s: [] for s in steps}
    for src, dst in edges:
        adj[src].append(dst)
        indeg[dst] += 1

    heap = [s for s, d in indeg.items() if d == 0]
    heapq.heapify(heap)
    order: list[str] = []
    while heap:
        cur = heapq.heappop(heap)
        order.append(cur)
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                heapq.heappush(heap, nxt)

    return order if len(order) == len(steps) else []
""",
                        "javascript": """function buildApplyPlan(actions, dependencies, createBeforeDestroy) {
  const cbd = new Set(createBeforeDestroy);
  const steps = new Set();
  const buildStep = new Map();
  const destroyStep = new Map();
  const edgeKeys = new Set();
  const edges = [];

  const addEdge = (src, dst) => {
    const key = `${src}=>${dst}`;
    if (!edgeKeys.has(key)) {
      edgeKeys.add(key);
      edges.push([src, dst]);
    }
  };

  for (const [rid, act] of Object.entries(actions)) {
    if (act === "create") {
      const s = `create:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "update_in_place") {
      const s = `update:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "destroy") {
      const s = `destroy:${rid}`;
      steps.add(s);
      destroyStep.set(rid, s);
    } else if (act === "replace") {
      const cs = `create:${rid}`;
      const ds = `destroy:${rid}`;
      steps.add(cs);
      steps.add(ds);
      buildStep.set(rid, cs);
      destroyStep.set(rid, ds);
      if (cbd.has(rid)) addEdge(cs, ds);
      else addEdge(ds, cs);
    }
  }

  if (!steps.size) return [];

  for (const [u, v] of dependencies) {
    if (buildStep.has(v) && buildStep.has(u)) {
      addEdge(buildStep.get(v), buildStep.get(u));
    }
    if (destroyStep.has(u) && destroyStep.has(v)) {
      addEdge(destroyStep.get(u), destroyStep.get(v));
    }
  }

  const indeg = new Map();
  const adj = new Map();
  for (const s of steps) {
    indeg.set(s, 0);
    adj.set(s, []);
  }
  for (const [src, dst] of edges) {
    adj.get(src).push(dst);
    indeg.set(dst, indeg.get(dst) + 1);
  }

  const ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([s]) => s).sort();
  const order = [];
  while (ready.length) {
    const cur = ready.shift();
    order.push(cur);
    let added = false;
    for (const nxt of adj.get(cur)) {
      const nd = indeg.get(nxt) - 1;
      indeg.set(nxt, nd);
      if (nd === 0) {
        ready.push(nxt);
        added = true;
      }
    }
    if (added) ready.sort();
  }

  return order.length === steps.size ? order : [];
}
""",
                        "typescript": """function buildApplyPlan(
  actions: Record<string, string>,
  dependencies: [string, string][],
  createBeforeDestroy: string[]
): string[] {
  const cbd = new Set<string>(createBeforeDestroy);
  const steps = new Set<string>();
  const buildStep = new Map<string, string>();
  const destroyStep = new Map<string, string>();
  const edgeKeys = new Set<string>();
  const edges: [string, string][] = [];

  const addEdge = (src: string, dst: string): void => {
    const key = `${src}=>${dst}`;
    if (!edgeKeys.has(key)) {
      edgeKeys.add(key);
      edges.push([src, dst]);
    }
  };

  for (const [rid, act] of Object.entries(actions)) {
    if (act === "create") {
      const s = `create:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "update_in_place") {
      const s = `update:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "destroy") {
      const s = `destroy:${rid}`;
      steps.add(s);
      destroyStep.set(rid, s);
    } else if (act === "replace") {
      const cs = `create:${rid}`;
      const ds = `destroy:${rid}`;
      steps.add(cs);
      steps.add(ds);
      buildStep.set(rid, cs);
      destroyStep.set(rid, ds);
      if (cbd.has(rid)) addEdge(cs, ds);
      else addEdge(ds, cs);
    }
  }

  if (!steps.size) return [];

  for (const [u, v] of dependencies) {
    if (buildStep.has(v) && buildStep.has(u)) {
      addEdge(buildStep.get(v)!, buildStep.get(u)!);
    }
    if (destroyStep.has(u) && destroyStep.has(v)) {
      addEdge(destroyStep.get(u)!, destroyStep.get(v)!);
    }
  }

  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();
  for (const s of steps) {
    indeg.set(s, 0);
    adj.set(s, []);
  }
  for (const [src, dst] of edges) {
    adj.get(src)!.push(dst);
    indeg.set(dst, indeg.get(dst)! + 1);
  }

  const ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([s]) => s).sort();
  const order: string[] = [];
  while (ready.length) {
    const cur = ready.shift()!;
    order.push(cur);
    let added = false;
    for (const nxt of adj.get(cur)!) {
      const nd = indeg.get(nxt)! - 1;
      indeg.set(nxt, nd);
      if (nd === 0) {
        ready.push(nxt);
        added = true;
      }
    }
    if (added) ready.sort();
  }

  return order.length === steps.size ? order : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "forward_creates_and_reverse_destroys",
                            "args": [
                                {"vpc": "create", "subnet": "create", "app": "create", "old_job": "destroy", "old_sg": "destroy"},
                                [["app", "subnet"], ["subnet", "vpc"], ["old_job", "old_sg"]],
                                [],
                            ],
                            "expected": ["create:vpc", "create:subnet", "create:app", "destroy:old_job", "destroy:old_sg"],
                        },
                        {
                            "name": "replace_default_vs_create_before_destroy",
                            "args": [
                                {"app": "replace", "lb": "replace"},
                                [["app", "lb"]],
                                [],
                            ],
                            "expected": ["destroy:app", "destroy:lb", "create:lb", "create:app"],
                        },
                        {
                            "name": "both_replaced_with_create_before_destroy",
                            "args": [
                                {"app": "replace", "lb": "replace"},
                                [["app", "lb"]],
                                ["app", "lb"],
                            ],
                            "expected": ["create:lb", "create:app", "destroy:app", "destroy:lb"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "lifecycle_cbd_conflict_cycle_returns_empty",
                            "args": [
                                {"app": "replace", "lb": "replace"},
                                [["app", "lb"]],
                                ["app"],
                            ],
                            "expected": [],
                        },
                        {
                            "name": "update_depends_on_cbd_replace_and_noop_ignored",
                            "args": [
                                {"lb": "replace", "app": "update_in_place", "vpc": "no_op"},
                                [["app", "lb"], ["lb", "vpc"]],
                                ["lb"],
                            ],
                            "expected": ["create:lb", "destroy:lb", "update:app"],
                        },
                        {
                            "name": "all_noop_returns_empty",
                            "args": [{"vpc": "no_op", "db": "no_op"}, [["db", "vpc"]], []],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O((V + E) log V)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Expand each non-`no_op` resource into its `build_step` (`create:` / `update:`) and/or `destroy_step` (`destroy:`), adding the intra-resource edge for `'replace'` based on `create_before_destroy`.",
                        "For every dependency `[u, v]`, add `build(v) -> build(u)` if both exist, and `destroy(u) -> destroy(v)` if both exist (deduplicating edges).",
                        "Run Kahn's topological sort backed by a min-heap (or sorted ready list) picking the lexicographically smallest step string; return `[]` if fewer than `len(steps)` are emitted.",
                    ],
                    "hint_ladder_zh": [
                        "先展开每个非 `no_op` 资源的构建步骤与销毁步骤，并根据 `create_before_destroy` 添加 `replace` 的内部有向边。",
                        "对每条依赖 `[u, v]`，若双边均有构建步骤则连正向边 `build(v) -> build(u)`，若双边均有销毁步骤则连反向边 `destroy(u) -> destroy(v)`（注意去重）。",
                        "使用最小堆维护入度为 0 的就绪步骤做 Kahn 拓扑排序，若输出步数不足总步数则说明有环，返回 `[]`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Policy-as-Code Safety Gate for Destructive Plans",
                    "title_zh": "Part 3：破坏性 IaC 变更的 Policy-as-Code 安全门禁",
                    "prompt_markdown_en": """### Problem Statement
Before CI/CD executes `terraform apply`, an OPA-style Policy-as-Code gate inspects the planned actions and blocks destructive or oversized infrastructure mutations.

Write `evaluate_policy_gate(resources, actions, policy)` (JS/TS: `evaluatePolicyGate(resources, actions, policy)`):
- `resources`: list of managed resource metadata dicts `{"id": str, "type": str, "stateful": bool, "env": str}`.
- `actions`: `{resource_id: action}` (if a resource in `resources` is omitted from `actions`, default its action to `"no_op"`).
- `policy`: dict with keys:
  - `block_stateful_destroy` (`bool`)
  - `protected_envs` (`list[str]`)
  - `max_replace_pct` (`int`, 0..100)
  - `max_destroy_count` (`int`, >= 0)
- Evaluate all 3 guardrails across `resources` (`total = len(resources)`):
  1. **`"STATEFUL_DESTROY_BLOCKED"`**: Triggered if `policy["block_stateful_destroy"]` is `True` and at least one resource with `stateful == True` AND `env in policy["protected_envs"]` has action `"destroy"` OR `"replace"`. Record all such offending resource IDs (sorted) in `blocked_resources`.
  2. **`"REPLACE_RATIO_EXCEEDED"`**: Let `replace_count` be the count of resources with action `"replace"`. Triggered if `total > 0` and **`replace_count * 100 > policy["max_replace_pct"] * total`** (strictly greater, exact integer math).
  3. **`"MAX_DESTROY_EXCEEDED"`**: Let `teardown_count = destroy_count + replace_count` (total resources being torn down). Triggered if **`teardown_count > policy["max_destroy_count"]`**.
- Return:
```json
{
  "approved": bool,
  "violations": ["..."],
  "blocked_resources": ["..."],
  "summary": {
    "total": int,
    "create": int,
    "update_in_place": int,
    "replace": int,
    "destroy": int,
    "no_op": int
  }
}
```
where `approved` is `True` iff `violations` is empty, and both `violations` and `blocked_resources` are sorted alphabetically.

### Example
```text
resources = [
  {"id": "db_prod", "type": "rds", "stateful": True,  "env": "prod"},
  {"id": "db_stg",  "type": "rds", "stateful": True,  "env": "staging"},
  {"id": "web_1",   "type": "ec2", "stateful": False, "env": "prod"},
  {"id": "web_2",   "type": "ec2", "stateful": False, "env": "prod"}
]
actions = {"db_prod": "replace", "db_stg": "destroy", "web_1": "replace", "web_2": "no_op"}
policy = {"block_stateful_destroy": True, "protected_envs": ["prod"], "max_replace_pct": 30, "max_destroy_count": 5}

Output:
{
  "approved": False,
  "violations": ["REPLACE_RATIO_EXCEEDED", "STATEFUL_DESTROY_BLOCKED"],
  "blocked_resources": ["db_prod"],
  "summary": {"total": 4, "create": 0, "update_in_place": 0, "replace": 2, "destroy": 1, "no_op": 1}
}
```""",
                    "prompt_markdown_zh": """### 题目要求
在 CI/CD 执行 `terraform apply` 前，类 OPA 的 Policy-as-Code 门禁会对变更计划进行自动化安全审计，阻断破坏性或超规模替换的高危变更。

实现 `evaluate_policy_gate(resources, actions, policy)`（JS/TS 为 `evaluatePolicyGate(resources, actions, policy)`）：
- `resources`：受管资源元数据列表，每项为 `{"id": str, "type": str, "stateful": bool, "env": str}`。
- `actions`：`{resource_id: action}`（若某资源未出现在 `actions` 中，默认其动作为 `"no_op"`）。
- `policy`：策略字典，包含：
  - `block_stateful_destroy`（`bool`）
  - `protected_envs`（`list[str]`）
  - `max_replace_pct`（`int`，0..100）
  - `max_destroy_count`（`int`，>= 0）
- 基于 `resources`（总数 `total = len(resources)`）检查以下 3 条规则：
  1. **`"STATEFUL_DESTROY_BLOCKED"`**：当 `policy["block_stateful_destroy"]` 为真，且存在至少一个满足 `stateful == True`、`env in policy["protected_envs"]` 且动作为 `"destroy"` 或 `"replace"` 的资源时触发；将这些违规资源 ID 排序后填入 `blocked_resources`。
  2. **`"REPLACE_RATIO_EXCEEDED"`**：记 `replace_count` 为动作为 `"replace"` 的资源数；若 `total > 0` 且 **`replace_count * 100 > policy["max_replace_pct"] * total`**（严格大于，精确整数乘法）则触发。
  3. **`"MAX_DESTROY_EXCEEDED"`**：记将被拆除的资源总数 `teardown_count = destroy_count + replace_count`；若 **`teardown_count > policy["max_destroy_count"]`**（严格大于）则触发。
- 返回结构化审批结果字典，包含 `approved`（`violations` 为空时为真）、按字母序排列的 `violations` 与 `blocked_resources`，以及各动作统计 `summary`。

### 示例
```text
db_prod(stateful, prod, replace) 触发 STATEFUL_DESTROY_BLOCKED；
replace 共 2/4 = 50% > 30% 触发 REPLACE_RATIO_EXCEEDED；
db_stg 不在 protected_envs(["prod"]) 内，因此不进入 blocked_resources。
```""",
                    "glossary_en": {
                        "Policy-as-Code": "Expressing infrastructure compliance and safety guardrails as versioned, automated executable rules (e.g., OPA Rego).",
                        "stateful resource": "Persistent data infrastructure (databases, storage volumes, queues) whose destruction risks data loss.",
                    },
                    "glossary_zh": {
                        "策略即代码 (Policy-as-Code)": "将基础设施安全与合规门禁编写为可版本化、自动执行的规则（如 OPA Rego）。",
                        "有状态资源": "持久化数据设施（数据库、磁盘卷、消息队列），一旦被销毁重建将面临数据丢失或长时停服风险。",
                    },
                    "reading_traps": [
                        "BOTH 'replace' AND 'destroy' tear down an existing instance, so both count toward STATEFUL_DESTROY_BLOCKED and MAX_DESTROY_EXCEEDED",
                        "Use strict integer comparison `replace_count * 100 > max_replace_pct * total` (exact equality is allowed!)",
                        "Non-protected environments (e.g. staging) must NOT trigger STATEFUL_DESTROY_BLOCKED even when stateful=True",
                    ],
                    "entry_function": {
                        "python": "evaluate_policy_gate",
                        "javascript": "evaluatePolicyGate",
                        "typescript": "evaluatePolicyGate",
                    },
                    "starter_code": {
                        "python": """def evaluate_policy_gate(
    resources: list[dict],
    actions: dict[str, str],
    policy: dict,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function evaluatePolicyGate(resources, actions, policy) {
  // Write your solution here
}
""",
                        "typescript": """function evaluatePolicyGate(
  resources: Array<{ id: string; type: string; stateful: boolean; env: string }>,
  actions: Record<string, string>,
  policy: {
    block_stateful_destroy: boolean;
    protected_envs: string[];
    max_replace_pct: number;
    max_destroy_count: number;
  }
): {
  approved: boolean;
  violations: string[];
  blocked_resources: string[];
  summary: {
    total: number;
    create: number;
    update_in_place: number;
    replace: number;
    destroy: number;
    no_op: number;
  };
} {
  return {
    approved: true,
    violations: [],
    blocked_resources: [],
    summary: { total: 0, create: 0, update_in_place: 0, replace: 0, destroy: 0, no_op: 0 },
  };
}
""",
                    },
                    "reference_solution": {
                        "python": """def evaluate_policy_gate(
    resources: list[dict],
    actions: dict[str, str],
    policy: dict,
) -> dict:
    summary = {
        "total": len(resources),
        "create": 0,
        "update_in_place": 0,
        "replace": 0,
        "destroy": 0,
        "no_op": 0,
    }
    protected_envs = set(policy.get("protected_envs", []))
    block_stateful = bool(policy.get("block_stateful_destroy", False))
    blocked_resources: list[str] = []

    for res in resources:
        rid = res["id"]
        act = actions.get(rid, "no_op")
        if act in summary:
            summary[act] += 1
        if (
            block_stateful
            and res.get("stateful")
            and res.get("env") in protected_envs
            and act in ("destroy", "replace")
        ):
            blocked_resources.append(rid)

    violations: list[str] = []
    if blocked_resources:
        violations.append("STATEFUL_DESTROY_BLOCKED")
    if summary["total"] > 0 and summary["replace"] * 100 > policy["max_replace_pct"] * summary["total"]:
        violations.append("REPLACE_RATIO_EXCEEDED")
    if summary["destroy"] + summary["replace"] > policy["max_destroy_count"]:
        violations.append("MAX_DESTROY_EXCEEDED")

    violations.sort()
    blocked_resources.sort()
    return {
        "approved": len(violations) == 0,
        "violations": violations,
        "blocked_resources": blocked_resources,
        "summary": summary,
    }
""",
                        "javascript": """function evaluatePolicyGate(resources, actions, policy) {
  const summary = {
    total: resources.length,
    create: 0,
    update_in_place: 0,
    replace: 0,
    destroy: 0,
    no_op: 0,
  };
  const protectedEnvs = new Set(policy.protected_envs || []);
  const blockStateful = Boolean(policy.block_stateful_destroy);
  const blockedResources = [];

  for (const res of resources) {
    const act = Object.prototype.hasOwnProperty.call(actions, res.id) ? actions[res.id] : "no_op";
    if (Object.prototype.hasOwnProperty.call(summary, act)) {
      summary[act] += 1;
    }
    if (
      blockStateful &&
      res.stateful &&
      protectedEnvs.has(res.env) &&
      (act === "destroy" || act === "replace")
    ) {
      blockedResources.push(res.id);
    }
  }

  const violations = [];
  if (blockedResources.length) violations.push("STATEFUL_DESTROY_BLOCKED");
  if (summary.total > 0 && summary.replace * 100 > policy.max_replace_pct * summary.total) {
    violations.push("REPLACE_RATIO_EXCEEDED");
  }
  if (summary.destroy + summary.replace > policy.max_destroy_count) {
    violations.push("MAX_DESTROY_EXCEEDED");
  }

  violations.sort();
  blockedResources.sort();
  return {
    approved: violations.length === 0,
    violations,
    blocked_resources: blockedResources,
    summary,
  };
}
""",
                        "typescript": """function evaluatePolicyGate(
  resources: Array<{ id: string; type: string; stateful: boolean; env: string }>,
  actions: Record<string, string>,
  policy: {
    block_stateful_destroy: boolean;
    protected_envs: string[];
    max_replace_pct: number;
    max_destroy_count: number;
  }
): {
  approved: boolean;
  violations: string[];
  blocked_resources: string[];
  summary: {
    total: number;
    create: number;
    update_in_place: number;
    replace: number;
    destroy: number;
    no_op: number;
  };
} {
  const summary: Record<string, number> = {
    total: resources.length,
    create: 0,
    update_in_place: 0,
    replace: 0,
    destroy: 0,
    no_op: 0,
  };
  const protectedEnvs = new Set<string>(policy.protected_envs || []);
  const blockStateful = Boolean(policy.block_stateful_destroy);
  const blockedResources: string[] = [];

  for (const res of resources) {
    const act = Object.prototype.hasOwnProperty.call(actions, res.id) ? actions[res.id] : "no_op";
    if (Object.prototype.hasOwnProperty.call(summary, act)) {
      summary[act] += 1;
    }
    if (
      blockStateful &&
      res.stateful &&
      protectedEnvs.has(res.env) &&
      (act === "destroy" || act === "replace")
    ) {
      blockedResources.push(res.id);
    }
  }

  const violations: string[] = [];
  if (blockedResources.length) violations.push("STATEFUL_DESTROY_BLOCKED");
  if (summary.total > 0 && summary.replace * 100 > policy.max_replace_pct * summary.total) {
    violations.push("REPLACE_RATIO_EXCEEDED");
  }
  if (summary.destroy + summary.replace > policy.max_destroy_count) {
    violations.push("MAX_DESTROY_EXCEEDED");
  }

  violations.sort();
  blockedResources.sort();
  return {
    approved: violations.length === 0,
    violations,
    blocked_resources: blockedResources,
    summary: {
      total: summary.total,
      create: summary.create,
      update_in_place: summary.update_in_place,
      replace: summary.replace,
      destroy: summary.destroy,
      no_op: summary.no_op,
    },
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "blocks_prod_stateful_replace_and_excess_ratio",
                            "args": [
                                [
                                    {"id": "db_prod", "type": "rds", "stateful": True, "env": "prod"},
                                    {"id": "db_stg", "type": "rds", "stateful": True, "env": "staging"},
                                    {"id": "web_1", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "web_2", "type": "ec2", "stateful": False, "env": "prod"},
                                ],
                                {"db_prod": "replace", "db_stg": "destroy", "web_1": "replace", "web_2": "no_op"},
                                {"block_stateful_destroy": True, "protected_envs": ["prod"], "max_replace_pct": 30, "max_destroy_count": 5},
                            ],
                            "expected": {
                                "approved": False,
                                "violations": ["REPLACE_RATIO_EXCEEDED", "STATEFUL_DESTROY_BLOCKED"],
                                "blocked_resources": ["db_prod"],
                                "summary": {"total": 4, "create": 0, "update_in_place": 0, "replace": 2, "destroy": 1, "no_op": 1},
                            },
                        },
                        {
                            "name": "exact_policy_boundaries_are_approved",
                            "args": [
                                [
                                    {"id": "r1", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "r2", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "r3", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "r4", "type": "ec2", "stateful": False, "env": "prod"},
                                ],
                                {"r1": "replace", "r2": "destroy", "r3": "create", "r4": "update_in_place"},
                                {"block_stateful_destroy": True, "protected_envs": ["prod"], "max_replace_pct": 25, "max_destroy_count": 2},
                            ],
                            "expected": {
                                "approved": True,
                                "violations": [],
                                "blocked_resources": [],
                                "summary": {"total": 4, "create": 1, "update_in_place": 1, "replace": 1, "destroy": 1, "no_op": 0},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "block_stateful_disabled_but_max_destroy_exceeded",
                            "args": [
                                [
                                    {"id": "db1", "type": "rds", "stateful": True, "env": "prod"},
                                    {"id": "w1", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "w2", "type": "ec2", "stateful": False, "env": "prod"},
                                    {"id": "w3", "type": "ec2", "stateful": False, "env": "prod"},
                                ],
                                {"db1": "destroy", "w1": "replace", "w2": "destroy"},
                                {"block_stateful_destroy": False, "protected_envs": ["prod"], "max_replace_pct": 50, "max_destroy_count": 2},
                            ],
                            "expected": {
                                "approved": False,
                                "violations": ["MAX_DESTROY_EXCEEDED"],
                                "blocked_resources": [],
                                "summary": {"total": 4, "create": 0, "update_in_place": 0, "replace": 1, "destroy": 2, "no_op": 1},
                            },
                        },
                        {
                            "name": "empty_resources_approved",
                            "args": [
                                [],
                                {},
                                {"block_stateful_destroy": True, "protected_envs": ["prod"], "max_replace_pct": 0, "max_destroy_count": 0},
                            ],
                            "expected": {
                                "approved": True,
                                "violations": [],
                                "blocked_resources": [],
                                "summary": {"total": 0, "create": 0, "update_in_place": 0, "replace": 0, "destroy": 0, "no_op": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(R log R)", "space": "O(R)"},
                    "hint_ladder": [
                        "Iterate through `resources`, defaulting missing entries in `actions` to `'no_op'`, and tally each action count into `summary`.",
                        "Collect `blocked_resources` when `block_stateful_destroy` is True, `stateful` is True, `env` is in `protected_envs`, and action is `'destroy'` or `'replace'`.",
                        "Check `replace * 100 > max_replace_pct * total` (when `total > 0`) and `destroy + replace > max_destroy_count`, then sort `violations` and `blocked_resources`.",
                    ],
                    "hint_ladder_zh": [
                        "遍历 `resources` 统计各动作计数（`actions` 中缺省的按 `'no_op'` 计）。",
                        "当开启 `block_stateful_destroy` 且资源有状态、处于受保护环境、动作为 `destroy` 或 `replace` 时记录进 `blocked_resources`。",
                        "再用精确整数分别校验替换比例和总拆除数量，最后对 `violations` 与 `blocked_resources` 排序返回。",
                    ],
                },
            ],
        },
    },
]
