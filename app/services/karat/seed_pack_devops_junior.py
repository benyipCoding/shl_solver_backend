"""Junior-level DevOps / SRE / Cloud Infrastructure Karat bilingual (EN + ZH) seed question sets.

Exports:
    DEVOPS_JUNIOR_SEED_SETS: list[dict]
        4 high-fidelity progressive Karat interview blueprints tailored for Junior DevOps
        candidates (0-2 years experience), each with 2 bilingual technical discussion questions
        and 3 progressive coding parts supporting Python, JavaScript, and TypeScript.
"""
from __future__ import annotations

DEVOPS_JUNIOR_SEED_SETS: list[dict] = [
    # =========================================================================
    # DEVOPS JUNIOR 1: Nginx Access Log Parser, Error Breakdown & Suspicious IP Detector
    # =========================================================================
    {
        "slug": "devops-access-log-junior",
        "title": "Nginx Access Log Parser, Error Breakdown & Suspicious IP Detector",
        "domain": "devops",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Nginx Access Log Parser, Error Breakdown & Suspicious IP Detector",
            "title_zh": "Nginx 访问日志解析、状态码统计与异常高频 IP 识别",
            "domain": "devops",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a practical Nginx access log analysis toolkit: parse raw access logs into HTTP status-class counts, rank error-prone endpoints by 5xx count and peak latency, and flag suspicious high-rate IPs using a sliding time window.",
            "summary_zh": "实现实用的 Nginx 访问日志分析工具：解析原始日志并统计各 HTTP 状态码大类分布，按 5xx 错误数与最大延迟排查高故障接口，并基于滑动时间窗口识别异常高频请求 IP。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Essential Linux Troubleshooting Commands for an Unresponsive Web Server",
                    "topic_zh": "Web 服务器无响应时的核心 Linux 排查命令",
                    "prompt_en": "On-call alerts fire because a production Linux server running Nginx has become sluggish and stops serving requests. Walk through how you would use `df -h`, `du`, `top`/`htop`, `ss`, and `tail -f` to quickly isolate whether the bottleneck is disk space, CPU/memory pressure, socket exhaustion, or application errors.",
                    "prompt_zh": "值班告警触发：一台运行 Nginx 的生产 Linux 服务器响应极慢甚至无法服务请求。请说明你会如何配合使用 `df -h`、`du`、`top`/`htop`、`ss` 和 `tail -f`，快速定位瓶颈是磁盘耗尽、CPU/内存压力、端口/连接耗尽还是应用报错。",
                    "key_points": [
                        "Use `df -h` (and `df -i` for inodes) to verify whether a mounted filesystem like `/` or `/var/log` is 100% full, then `du -sh /var/log/*` to pinpoint the largest directories/files",
                        "Use `top` or `htop` to check load average, CPU steal/iowait, memory/swap pressure, and identify runaway processes",
                        "Use `ss -tulpn` / `ss -s` to confirm Nginx and upstream processes are listening on expected ports and check for connection spikes or excessive TIME_WAIT/CLOSE_WAIT sockets",
                        "Use `tail -f /var/log/nginx/error.log` (or `journalctl -u nginx -f`) to observe live error messages and upstream connection failures",
                    ],
                    "follow_ups": [
                        "What if `df -h` shows 100% disk usage on `/var`, yet `du -sh /var/*` only accounts for 20% of the disk? How do you find and release the space?",
                        "In `top`, what is the difference between high `%us` (user CPU) and high `%wa` (I/O wait), and how does it change your next step?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "HTTP 4xx vs 5xx Status Codes & Triaging a 502 Bad Gateway Spike",
                    "topic_zh": "HTTP 4xx 与 5xx 状态码区别及 Nginx 502 突发排查",
                    "prompt_en": "Explain the operational difference between HTTP 4xx and 5xx status codes. Right after a routine release, Nginx monitoring shows a sudden spike in `502 Bad Gateway` responses—what are the most likely root causes and your step-by-step triage checklist?",
                    "prompt_zh": "请解释 HTTP 4xx 与 5xx 状态码在运维视角下的核心区别。如果某次常规发布后，Nginx 监控突然出现大量 `502 Bad Gateway` 告警，最常见的根因有哪些？你的分步排查流程是什么？",
                    "key_points": [
                        "4xx indicates client-side issues (bad syntax 400, auth 401/403, missing resource 404, rate limit 429), whereas 5xx indicates server-side or upstream failures affecting availability",
                        "502 Bad Gateway specifically means Nginx acted as a reverse proxy and received an invalid response, connection refused, or abrupt reset from the upstream backend",
                        "Common post-deploy causes: upstream app crashed on startup (bad config/env, syntax error, OOM kill), wrong upstream port/Unix socket path, or upstream process not listening",
                        "Triage sequence: inspect Nginx `error.log` for exact upstream error (`connect() failed`, `upstream prematurely closed`), check app service/container health and logs, verify port binding, and roll back if tied to the release",
                    ],
                    "follow_ups": [
                        "How does a `502 Bad Gateway` differ from a `503 Service Unavailable` and a `504 Gateway Timeout` when debugging Nginx upstreams?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Nginx Access Log Parser & Status Class Breakdown",
                    "title_zh": "Part 1：Nginx 访问日志解析与状态码大类统计",
                    "prompt_markdown_en": """### Background
Your monitoring agent ingests raw Nginx access log lines in a simplified space-delimited format:
```text
<ts> <ip> <method> <path> <status> <latency_ms>
```
For example:
```text
1700000001 10.0.0.12 GET /api/orders 200 42
```

### Problem Statement
Write `count_status_classes(log_lines)` (JS/TS: `countStatusClasses(logLines)`):
1. Parse each string in `log_lines` by trimming outer whitespace and splitting on whitespace.
2. A line is **valid** only if ALL of the following hold:
   - It splits into **exactly 6 tokens**: `ts`, `ip`, `method`, `path`, `status`, `latency_ms`.
   - `ts` is a non-negative integer containing digits only (Unix timestamp in seconds).
   - `ip` and `method` are non-empty strings.
   - `path` starts with `"/"`.
   - `status` is an integer containing digits only in the range `100` to `599` inclusive.
   - `latency_ms` is a non-negative integer containing digits only.
3. Silently ignore any blank or malformed lines.
4. Count valid lines by HTTP status class:
   - `200..299` -> `"2xx"`
   - `300..399` -> `"3xx"`
   - `400..499` -> `"4xx"`
   - `500..599` -> `"5xx"`
   - (`100..199` lines are valid but not tallied in these four buckets.)
5. Always return a dictionary/object containing all four keys `"2xx"`, `"3xx"`, `"4xx"`, `"5xx"` (defaulting to `0`).

### Constraints & Notes
- `log_lines` may be empty or contain corrupted/truncated lines, negative numbers, non-numeric statuses, or out-of-range status codes like `99` or `700`.
- Leading/trailing spaces and multiple spaces between fields should be handled gracefully.

### Example
```text
log_lines = [
  "1700000001 10.0.0.1 GET /health 200 5",
  "1700000002 10.0.0.2 GET /old 301 12",
  "1700000003 10.0.0.3 POST /login 401 18",
  "1700000004 10.0.0.4 GET /api/pay 502 120",
  "corrupted line without enough fields",
  "1700000005 10.0.0.5 GET /api/pay 999 10"
]

Output:
{"2xx": 1, "3xx": 1, "4xx": 1, "5xx": 1}
```""",
                    "prompt_markdown_zh": """### 背景
你的监控采集器会读取简化后的空格分隔 Nginx 访问日志，每行格式为：
```text
<ts> <ip> <method> <path> <status> <latency_ms>
```
例如：
```text
1700000001 10.0.0.12 GET /api/orders 200 42
```

### 题目要求
实现 `count_status_classes(log_lines)`（JS/TS 为 `countStatusClasses(logLines)`）：
1. 对 `log_lines` 中每一行先去除首尾空白，再按空白字符切分。
2. 仅当满足以下**全部条件**时，该行才视为**有效日志**：
   - 切分后恰好包含 **6 个字段**：`ts`、`ip`、`method`、`path`、`status`、`latency_ms`。
   - `ts` 为仅由数字组成的非负整数（秒级 Unix 时间戳）。
   - `ip` 和 `method` 为非空字符串。
   - `path` 以 `"/"` 开头。
   - `status` 为仅由数字组成的整数，且范围在 `100` 到 `599`（含边界）。
   - `latency_ms` 为仅由数字组成的非负整数。
3. 静默忽略空行或任何格式错误的异常行。
4. 按 HTTP 状态码大类统计有效日志数量：
   - `200..299` -> `"2xx"`
   - `300..399` -> `"3xx"`
   - `400..499` -> `"4xx"`
   - `500..599` -> `"5xx"`
   - （`100..199` 属于有效行，但不计入上述四个统计桶。）
5. 始终返回包含 `"2xx"`、`"3xx"`、`"4xx"`、`"5xx"` 四个键的字典/对象（无命中时为 `0`）。

### 约束与说明
- `log_lines` 可能为空，或混入截断行、负数、非数字状态码以及超出范围的状态码（如 `99` 或 `700`）。
- 需兼容行首尾空格及字段间的多个连续空格。

### 示例
```text
log_lines = [
  "1700000001 10.0.0.1 GET /health 200 5",
  "1700000002 10.0.0.2 GET /old 301 12",
  "1700000003 10.0.0.3 POST /login 401 18",
  "1700000004 10.0.0.4 GET /api/pay 502 120",
  "corrupted line without enough fields",
  "1700000005 10.0.0.5 GET /api/pay 999 10"
]

输出:
{"2xx": 1, "3xx": 1, "4xx": 1, "5xx": 1}
```""",
                    "glossary_en": {
                        "access log": "A per-request record emitted by a web server containing client IP, request path, HTTP status code, and response latency.",
                        "status class": "Grouping of HTTP response codes by their leading digit (2xx success, 3xx redirect, 4xx client error, 5xx server error).",
                        "malformed log line": "A truncated, corrupted, or out-of-schema log entry that must be skipped without crashing the parser.",
                    },
                    "glossary_zh": {
                        "访问日志": "Web 服务器为每个请求记录的日志条目，通常包含客户端 IP、请求路径、HTTP 状态码与耗时。",
                        "状态码大类": "按首位数字归类的 HTTP 响应码分组（2xx 成功、3xx 重定向、4xx 客户端错误、5xx 服务端错误）。",
                        "异常日志行": "因截断、字段缺失或类型非法而不符合规范的日志行，解析时应安全跳过。",
                    },
                    "reading_traps": [
                        "Always return all four keys ('2xx', '3xx', '4xx', '5xx') initialized to 0 even when log_lines is empty",
                        "Reject negative latency or negative timestamps and out-of-range status codes like 99 or 600; check digits-only strings so '200ms' or '-5' is rejected",
                        "Multiple spaces between columns or leading/trailing whitespace are valid when splitting on whitespace, while paths not starting with '/' are malformed",
                    ],
                    "entry_function": {
                        "python": "count_status_classes",
                        "javascript": "countStatusClasses",
                        "typescript": "countStatusClasses",
                    },
                    "starter_code": {
                        "python": """def count_status_classes(log_lines: list[str]) -> dict[str, int]:
    # Write your solution here
    pass
""",
                        "javascript": """function countStatusClasses(logLines) {
  // Write your solution here
}
""",
                        "typescript": """function countStatusClasses(logLines: string[]): Record<string, number> {
  return { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def count_status_classes(log_lines: list[str]) -> dict[str, int]:
    counts = {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0}
    for line in log_lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split()
        if len(parts) != 6:
            continue
        ts_s, ip, method, path, status_s, lat_s = parts
        if not (ts_s.isascii() and ts_s.isdigit()):
            continue
        if not (status_s.isascii() and status_s.isdigit()):
            continue
        if not (lat_s.isascii() and lat_s.isdigit()):
            continue
        if not ip or not method or not path.startswith("/"):
            continue
        status = int(status_s)
        if status < 100 or status > 599:
            continue
        if 200 <= status <= 299:
            counts["2xx"] += 1
        elif 300 <= status <= 399:
            counts["3xx"] += 1
        elif 400 <= status <= 499:
            counts["4xx"] += 1
        elif 500 <= status <= 599:
            counts["5xx"] += 1
    return counts
""",
                        "javascript": """function countStatusClasses(logLines) {
  const counts = { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
  const digitsRe = /^\\d+$/;
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    if (status >= 200 && status <= 299) counts["2xx"] += 1;
    else if (status >= 300 && status <= 399) counts["3xx"] += 1;
    else if (status >= 400 && status <= 499) counts["4xx"] += 1;
    else if (status >= 500 && status <= 599) counts["5xx"] += 1;
  }
  return counts;
}
""",
                        "typescript": """function countStatusClasses(logLines: string[]): Record<string, number> {
  const counts: Record<string, number> = { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
  const digitsRe = /^\\d+$/;
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    if (status >= 200 && status <= 299) counts["2xx"] += 1;
    else if (status >= 300 && status <= 399) counts["3xx"] += 1;
    else if (status >= 400 && status <= 499) counts["4xx"] += 1;
    else if (status >= 500 && status <= 599) counts["5xx"] += 1;
  }
  return counts;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mixed_status_classes_and_malformed_lines",
                            "args": [
                                [
                                    "1700000001 10.0.0.1 GET /health 200 5",
                                    "1700000002 10.0.0.2 GET /old 301 12",
                                    "1700000003 10.0.0.3 POST /login 401 18",
                                    "1700000004 10.0.0.4 GET /api/pay 502 120",
                                    "corrupted line without enough fields",
                                    "1700000005 10.0.0.5 GET /api/pay 999 10",
                                ]
                            ],
                            "expected": {"2xx": 1, "3xx": 1, "4xx": 1, "5xx": 1},
                        },
                        {
                            "name": "extra_whitespace_and_multiple_2xx_5xx",
                            "args": [
                                [
                                    "  1700000010   192.168.1.5   GET   /api/items   201   25  ",
                                    "1700000011 192.168.1.6 GET /api/items 204 0",
                                    "1700000012 192.168.1.7 POST /api/checkout 500 410",
                                    "1700000013 192.168.1.8 POST /api/checkout 504 5000",
                                ]
                            ],
                            "expected": {"2xx": 2, "3xx": 0, "4xx": 0, "5xx": 2},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_and_all_malformed_edge_cases",
                            "args": [
                                [
                                    "",
                                    "   ",
                                    "-10 10.0.0.1 GET /a 200 5",
                                    "100 10.0.0.1 GET no-slash 200 5",
                                    "100 10.0.0.1 GET /a 200 -1",
                                    "100 10.0.0.1 GET /a 200 12ms",
                                    "100 10.0.0.1 GET /a 99 5",
                                    "100 10.0.0.1 GET /a 600 5",
                                    "100 10.0.0.1 GET /a 200 5 extra_tok",
                                ]
                            ],
                            "expected": {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0},
                        },
                        {
                            "name": "informational_1xx_and_boundary_status_codes",
                            "args": [
                                [
                                    "100 10.0.0.1 GET /ws 101 1",
                                    "101 10.0.0.1 GET /a 200 1",
                                    "102 10.0.0.1 GET /a 299 2",
                                    "103 10.0.0.1 GET /a 300 3",
                                    "104 10.0.0.1 GET /a 399 4",
                                    "105 10.0.0.1 GET /a 400 5",
                                    "106 10.0.0.1 GET /a 499 6",
                                    "107 10.0.0.1 GET /a 500 7",
                                    "108 10.0.0.1 GET /a 599 8",
                                ]
                            ],
                            "expected": {"2xx": 2, "3xx": 2, "4xx": 2, "5xx": 2},
                        },
                        {
                            "name": "empty_input_list",
                            "args": [[]],
                            "expected": {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(1)"},
                    "hint_ladder": [
                        "Initialize the output dictionary with all four keys (`'2xx'`, `'3xx'`, `'4xx'`, `'5xx'`) set to `0` up front.",
                        "Write a reusable helper `parse_log_line(line)` that validates token count (6), digit-only numeric fields, `path.startswith('/')`, and `100 <= status <= 599`.",
                        "Map `status // 100` (or explicit range checks) for 2..5 into the four buckets while skipping 1xx.",
                    ],
                    "hint_ladder_zh": [
                        "先将返回字典初始化为包含 `'2xx'`、`'3xx'`、`'4xx'`、`'5xx'` 且初值为 `0`。",
                        "抽离可复用的解析函数 `parse_log_line(line)`，逐一校验字段数（6）、纯数字字段、`path` 以 `'/'` 开头以及 `100 <= status <= 599`。",
                        "根据状态码百位（2..5）累加到对应桶，忽略 1xx 与异常行。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Top-K Error-Prone Endpoint Breakdown",
                    "title_zh": "Part 2：高故障接口 Top-K 聚合排查",
                    "prompt_markdown_en": """### Problem Statement
During an incident, SREs need to know which endpoints are generating the most `5xx` errors and experiencing the highest tail latency.

Using the exact same log-line validity rules from Part 1, write `top_error_endpoints(log_lines, top_k)` (JS/TS: `topErrorEndpoints(logLines, topK)`):
1. Parse all valid log lines and aggregate statistics per unique `path`:
   - `"path"`: endpoint path string
   - `"total"`: total number of valid requests to this path
   - `"errors_5xx"`: count of valid requests to this path with `500 <= status <= 599`
   - `"max_latency_ms"`: maximum `latency_ms` observed across **all** valid requests to this path
2. Sort all observed paths by:
   - `errors_5xx` **descending**
   - then `max_latency_ms` **descending**
   - then `path` **ascending** (lexicographical)
3. Return the top `top_k` endpoint stat objects as a list.

### Constraints & Notes
- Endpoints with `errors_5xx == 0` ARE still included in the ranking (ordered after endpoints with `5xx` errors, using `max_latency_ms` descending and then `path` ascending).
- If `top_k <= 0` or there are no valid log lines, return `[]`.
- If fewer than `top_k` distinct paths exist, return all of them.

### Example
```text
log_lines = [
  "100 10.0.0.1 GET /api/pay 502 350",
  "101 10.0.0.2 GET /api/pay 200 40",
  "102 10.0.0.3 GET /api/search 500 900",
  "103 10.0.0.4 GET /health 200 5"
]
top_k = 2

Output:
[
  {"path": "/api/search", "total": 1, "errors_5xx": 1, "max_latency_ms": 900},
  {"path": "/api/pay", "total": 2, "errors_5xx": 1, "max_latency_ms": 350}
]
```""",
                    "prompt_markdown_zh": """### 题目要求
故障排查时，SRE 需要快速找出 `5xx` 报错最多、且峰值耗时最长的核心接口。

沿用 Part 1 的有效日志解析规则，实现 `top_error_endpoints(log_lines, top_k)`（JS/TS 为 `topErrorEndpoints(logLines, topK)`）：
1. 解析所有有效日志并按 `path` 聚合以下指标：
   - `"path"`：接口路径字符串
   - `"total"`：该路径的有效请求总数
   - `"errors_5xx"`：该路径中 `500 <= status <= 599` 的请求数
   - `"max_latency_ms"`：该路径**所有**有效请求中的最大 `latency_ms`
2. 对所有出现过的路径按以下优先级排序：
   - `errors_5xx` **降序**
   - `max_latency_ms` **降序**
   - `path` **升序**（字典序）
3. 返回排名前 `top_k` 的接口统计对象列表。

### 约束与说明
- `errors_5xx == 0` 的路径同样参与排名（排在有 `5xx` 错误的路径之后，并按 `max_latency_ms` 降序、`path` 升序排列）。
- 若 `top_k <= 0` 或没有有效日志，返回 `[]`。
- 若去重后的路径总数少于 `top_k`，返回全部路径。

### 示例
```text
log_lines = [
  "100 10.0.0.1 GET /api/pay 502 350",
  "101 10.0.0.2 GET /api/pay 200 40",
  "102 10.0.0.3 GET /api/search 500 900",
  "103 10.0.0.4 GET /health 200 5"
]
top_k = 2

输出:
[
  {"path": "/api/search", "total": 1, "errors_5xx": 1, "max_latency_ms": 900},
  {"path": "/api/pay", "total": 2, "errors_5xx": 1, "max_latency_ms": 350}
]
```""",
                    "glossary_en": {
                        "endpoint aggregation": "Grouping request metrics by URL path to surface per-route reliability and latency.",
                        "5xx error count": "Total number of server-side failure responses (HTTP 500-599) on a route.",
                        "multi-key tie-breaking": "Deterministic sorting using primary, secondary, and lexicographical fallback keys.",
                    },
                    "glossary_zh": {
                        "接口聚合": "按请求路径分组统计指标，以快速定位故障路由。",
                        "5xx 错误数": "单个接口返回 HTTP 500-599 服务端错误的总次数。",
                        "多级排序": "依次使用主排序键、次排序键与字典序兜底以保证输出稳定确定。",
                    },
                    "reading_traps": [
                        "`max_latency_ms` is the maximum latency across ALL valid requests to that path (e.g., a slow 200 response still updates `max_latency_ms`), not only 5xx requests",
                        "Do not drop paths with `errors_5xx == 0` — they are still eligible if `top_k` includes them",
                        "Return `[]` when `top_k <= 0` (in Python, `items[:0]` works, while negative slices like `items[:-1]` would be a bug if unguarded!)",
                    ],
                    "entry_function": {
                        "python": "top_error_endpoints",
                        "javascript": "topErrorEndpoints",
                        "typescript": "topErrorEndpoints",
                    },
                    "starter_code": {
                        "python": """def top_error_endpoints(log_lines: list[str], top_k: int) -> list[dict]:
    # Write your solution here
    pass
""",
                        "javascript": """function topErrorEndpoints(logLines, topK) {
  // Write your solution here
}
""",
                        "typescript": """function topErrorEndpoints(
  logLines: string[],
  topK: number
): { path: string; total: number; errors_5xx: number; max_latency_ms: number }[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def top_error_endpoints(log_lines: list[str], top_k: int) -> list[dict]:
    if top_k <= 0:
        return []
    stats: dict[str, dict] = {}
    for line in log_lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split()
        if len(parts) != 6:
            continue
        ts_s, ip, method, path, status_s, lat_s = parts
        if not (ts_s.isascii() and ts_s.isdigit()):
            continue
        if not (status_s.isascii() and status_s.isdigit()):
            continue
        if not (lat_s.isascii() and lat_s.isdigit()):
            continue
        if not ip or not method or not path.startswith("/"):
            continue
        status = int(status_s)
        if status < 100 or status > 599:
            continue
        latency = int(lat_s)
        entry = stats.get(path)
        if entry is None:
            entry = {
                "path": path,
                "total": 0,
                "errors_5xx": 0,
                "max_latency_ms": latency,
            }
            stats[path] = entry
        entry["total"] += 1
        if 500 <= status <= 599:
            entry["errors_5xx"] += 1
        if latency > entry["max_latency_ms"]:
            entry["max_latency_ms"] = latency

    ordered = sorted(
        stats.values(),
        key=lambda item: (-item["errors_5xx"], -item["max_latency_ms"], item["path"]),
    )
    return ordered[:top_k]
""",
                        "javascript": """function topErrorEndpoints(logLines, topK) {
  if (topK <= 0) return [];
  const digitsRe = /^\\d+$/;
  const stats = new Map();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    const latency = Number(latStr);
    let entry = stats.get(path);
    if (!entry) {
      entry = { path, total: 0, errors_5xx: 0, max_latency_ms: latency };
      stats.set(path, entry);
    }
    entry.total += 1;
    if (status >= 500 && status <= 599) entry.errors_5xx += 1;
    if (latency > entry.max_latency_ms) entry.max_latency_ms = latency;
  }
  const ordered = Array.from(stats.values()).sort((a, b) => {
    if (b.errors_5xx !== a.errors_5xx) return b.errors_5xx - a.errors_5xx;
    if (b.max_latency_ms !== a.max_latency_ms) return b.max_latency_ms - a.max_latency_ms;
    return a.path < b.path ? -1 : a.path > b.path ? 1 : 0;
  });
  return ordered.slice(0, topK);
}
""",
                        "typescript": """function topErrorEndpoints(
  logLines: string[],
  topK: number
): { path: string; total: number; errors_5xx: number; max_latency_ms: number }[] {
  if (topK <= 0) return [];
  const digitsRe = /^\\d+$/;
  const stats = new Map<
    string,
    { path: string; total: number; errors_5xx: number; max_latency_ms: number }
  >();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    const latency = Number(latStr);
    let entry = stats.get(path);
    if (!entry) {
      entry = { path, total: 0, errors_5xx: 0, max_latency_ms: latency };
      stats.set(path, entry);
    }
    entry.total += 1;
    if (status >= 500 && status <= 599) entry.errors_5xx += 1;
    if (latency > entry.max_latency_ms) entry.max_latency_ms = latency;
  }
  const ordered = Array.from(stats.values()).sort((a, b) => {
    if (b.errors_5xx !== a.errors_5xx) return b.errors_5xx - a.errors_5xx;
    if (b.max_latency_ms !== a.max_latency_ms) return b.max_latency_ms - a.max_latency_ms;
    return a.path < b.path ? -1 : a.path > b.path ? 1 : 0;
  });
  return ordered.slice(0, topK);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "tie_break_by_max_latency_then_path",
                            "args": [
                                [
                                    "100 10.0.0.1 GET /api/pay 502 350",
                                    "101 10.0.0.2 GET /api/pay 200 40",
                                    "102 10.0.0.3 GET /api/search 500 900",
                                    "103 10.0.0.4 GET /health 200 5",
                                ],
                                2,
                            ],
                            "expected": [
                                {"path": "/api/search", "total": 1, "errors_5xx": 1, "max_latency_ms": 900},
                                {"path": "/api/pay", "total": 2, "errors_5xx": 1, "max_latency_ms": 350},
                            ],
                        },
                        {
                            "name": "full_tie_break_including_zero_error_routes",
                            "args": [
                                [
                                    "100 10.0.0.1 GET /b 200 150",
                                    "101 10.0.0.2 GET /a 200 150",
                                    "102 10.0.0.3 POST /checkout 503 80",
                                    "103 10.0.0.4 POST /checkout 200 600",
                                    "104 10.0.0.5 POST /checkout 502 120",
                                    "bad log line",
                                ],
                                5,
                            ],
                            "expected": [
                                {"path": "/checkout", "total": 3, "errors_5xx": 2, "max_latency_ms": 600},
                                {"path": "/a", "total": 1, "errors_5xx": 0, "max_latency_ms": 150},
                                {"path": "/b", "total": 1, "errors_5xx": 0, "max_latency_ms": 150},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "top_k_zero_or_negative_returns_empty",
                            "args": [
                                ["100 10.0.0.1 GET /api/a 500 100"],
                                0,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "slow_200_updates_max_latency_for_5xx_tie",
                            "args": [
                                [
                                    "100 10.0.0.1 GET /z 500 50",
                                    "101 10.0.0.1 GET /z 200 800",
                                    "102 10.0.0.1 GET /a 502 300",
                                    "103 10.0.0.1 GET /m 404 999",
                                ],
                                3,
                            ],
                            "expected": [
                                {"path": "/z", "total": 2, "errors_5xx": 1, "max_latency_ms": 800},
                                {"path": "/a", "total": 1, "errors_5xx": 1, "max_latency_ms": 300},
                                {"path": "/m", "total": 1, "errors_5xx": 0, "max_latency_ms": 999},
                            ],
                        },
                        {
                            "name": "same_5xx_and_latency_sorted_alphabetically",
                            "args": [
                                [
                                    "10 1.1.1.1 GET /v1/users 500 200",
                                    "11 1.1.1.2 GET /v1/auth 500 200",
                                    "12 1.1.1.3 GET /v1/billing 500 200",
                                ],
                                2,
                            ],
                            "expected": [
                                {"path": "/v1/auth", "total": 1, "errors_5xx": 1, "max_latency_ms": 200},
                                {"path": "/v1/billing", "total": 1, "errors_5xx": 1, "max_latency_ms": 200},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + P log P)", "space": "O(P)"},
                    "hint_ladder": [
                        "Maintain a dictionary keyed by `path` storing `{path, total, errors_5xx, max_latency_ms}`.",
                        "Update `max_latency_ms` on every valid request for that path, and increment `errors_5xx` only when `500 <= status <= 599`.",
                        "Sort the dictionary values by `(-errors_5xx, -max_latency_ms, path)` and slice the first `top_k` entries (returning `[]` when `top_k <= 0`).",
                    ],
                    "hint_ladder_zh": [
                        "用字典按 `path` 维护 `{path, total, errors_5xx, max_latency_ms}` 统计结构。",
                        "每条有效日志都更新 `total` 和 `max_latency_ms`，仅当 `500 <= status <= 599` 时递增 `errors_5xx`。",
                        "按 `(-errors_5xx, -max_latency_ms, path)` 排序后截取前 `top_k` 项（注意 `top_k <= 0` 返回 `[]`）。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Sliding-Window Suspicious IP Detector",
                    "title_zh": "Part 3：基于滑动窗口的异常高频 IP 识别",
                    "prompt_markdown_en": """### Problem Statement
To defend against brute-force attacks and scrapers, you need to detect client IPs that send bursts of traffic within a short sliding time window.

Using the exact same log-line validity rules from Part 1, write `detect_suspicious_ips(log_lines, window_sec, threshold)` (JS/TS: `detectSuspiciousIps(logLines, windowSec, threshold)`):
1. Parse all valid log lines (ignoring malformed ones) and collect all request timestamps `ts` per `ip` (regardless of HTTP status code or path).
2. An IP is flagged as **suspicious** if there exists **any** timestamp `t` such that the IP made **`>= threshold`** valid requests within the **inclusive** sliding window `[t - window_sec, t]`.
3. Return a **sorted** list of unique flagged IP strings.

### Constraints & Notes
- Log lines are **NOT guaranteed to be sorted by timestamp** (e.g., logs merged from multiple Nginx workers can arrive out of order).
- Multiple requests from the same IP can share the exact same timestamp `ts`; each valid log line counts as one request.
- `window_sec >= 0` and `threshold >= 1`. (If `threshold <= 0` or `window_sec < 0`, return `[]`.)

### Example
```text
log_lines = [
  "110 10.0.0.9 POST /login 401 12",
  "100 10.0.0.9 POST /login 401 15",
  "105 10.0.0.9 POST /login 401 11",
  "100 10.0.0.2 GET /home 200 8",
  "111 10.0.0.2 GET /home 200 9",
  "122 10.0.0.2 GET /home 200 7"
]
window_sec = 10
threshold = 3

Output:
["10.0.0.9"]
```
(`10.0.0.9` has 3 requests inside `[100, 110]` with span `110 - 100 = 10 <= 10`; `10.0.0.2` never exceeds 2 requests within any 10-second window.)""",
                    "prompt_markdown_zh": """### 题目要求
为防范暴力破解和爬虫突发流量，需要识别在短时间滑动窗口内请求数达到阈值的异常客户端 IP。

沿用 Part 1 的有效日志解析规则，实现 `detect_suspicious_ips(log_lines, window_sec, threshold)`（JS/TS 为 `detectSuspiciousIps(logLines, windowSec, threshold)`）：
1. 解析所有有效日志（忽略异常行），按 `ip` 收集其所有请求时间戳 `ts`（不区分状态码与路径）。
2. 若存在**任意**时刻 `t`，使得该 IP 在**闭区间** `[t - window_sec, t]` 内的有效请求总数 **`>= threshold`**，则将其标记为异常 IP。
3. 返回去重并按**字典序升序排列**的异常 IP 列表。

### 约束与说明
- 日志行**不保证按时间戳有序**（例如多台 Nginx 或多 worker 汇总的日志可能乱序）。
- 同一 IP 在同一秒可能有多条请求，每条有效日志都计为一次请求。
- `window_sec >= 0` 且 `threshold >= 1`（若 `threshold <= 0` 或 `window_sec < 0`，返回 `[]`）。

### 示例
```text
log_lines = [
  "110 10.0.0.9 POST /login 401 12",
  "100 10.0.0.9 POST /login 401 15",
  "105 10.0.0.9 POST /login 401 11",
  "100 10.0.0.2 GET /home 200 8",
  "111 10.0.0.2 GET /home 200 9",
  "122 10.0.0.2 GET /home 200 7"
]
window_sec = 10
threshold = 3

输出:
["10.0.0.9"]
```
（`10.0.0.9` 在 `[100, 110]` 闭区间内共有 3 次请求，跨度 `110 - 100 = 10 <= 10`；`10.0.0.2` 在任意 10 秒窗口内最多仅 2 次请求。）""",
                    "glossary_en": {
                        "sliding window": "A moving time interval `[t - W, t]` evaluated continuously across sorted event timestamps.",
                        "two-pointer technique": "Advancing left and right indices monotonically across a sorted list to inspect every window in linear time.",
                        "inclusive window boundary": "Events occurring at exact distance `t_right - t_left == window_sec` count inside the same window.",
                    },
                    "glossary_zh": {
                        "滑动窗口": "在有序事件时间戳上持续移动的时间区间 `[t - W, t]`。",
                        "双指针技术": "在有序数组上单调推进左右指针，以线性时间扫描全部有效窗口。",
                        "闭区间边界": "当 `t_right - t_left == window_sec` 时，两条请求仍属于同一个窗口。",
                    },
                    "reading_traps": [
                        "Input logs may arrive out of chronological order — sort each IP's timestamp list before running the sliding window",
                        "The window `[t - window_sec, t]` is INCLUSIVE (`ts[right] - ts[left] <= window_sec`), not strict `<`",
                        "Count ALL valid requests for an IP regardless of status code (2xx/4xx/5xx all count), and preserve duplicate timestamps in a list (never a set!)",
                    ],
                    "entry_function": {
                        "python": "detect_suspicious_ips",
                        "javascript": "detectSuspiciousIps",
                        "typescript": "detectSuspiciousIps",
                    },
                    "starter_code": {
                        "python": """def detect_suspicious_ips(
    log_lines: list[str], window_sec: int, threshold: int
) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function detectSuspiciousIps(logLines, windowSec, threshold) {
  // Write your solution here
}
""",
                        "typescript": """function detectSuspiciousIps(
  logLines: string[],
  windowSec: number,
  threshold: number
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def detect_suspicious_ips(
    log_lines: list[str], window_sec: int, threshold: int
) -> list[str]:
    if threshold <= 0 or window_sec < 0:
        return []
    by_ip: dict[str, list[int]] = {}
    for line in log_lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split()
        if len(parts) != 6:
            continue
        ts_s, ip, method, path, status_s, lat_s = parts
        if not (ts_s.isascii() and ts_s.isdigit()):
            continue
        if not (status_s.isascii() and status_s.isdigit()):
            continue
        if not (lat_s.isascii() and lat_s.isdigit()):
            continue
        if not ip or not method or not path.startswith("/"):
            continue
        status = int(status_s)
        if status < 100 or status > 599:
            continue
        by_ip.setdefault(ip, []).append(int(ts_s))

    flagged: list[str] = []
    for ip, timestamps in by_ip.items():
        if len(timestamps) < threshold:
            continue
        timestamps.sort()
        left = 0
        for right, ts in enumerate(timestamps):
            while ts - timestamps[left] > window_sec:
                left += 1
            if right - left + 1 >= threshold:
                flagged.append(ip)
                break
    flagged.sort()
    return flagged
""",
                        "javascript": """function detectSuspiciousIps(logLines, windowSec, threshold) {
  if (threshold <= 0 || windowSec < 0) return [];
  const digitsRe = /^\\d+$/;
  const byIp = new Map();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    if (!byIp.has(ip)) byIp.set(ip, []);
    byIp.get(ip).push(Number(tsStr));
  }

  const flagged = [];
  for (const [ip, timestamps] of byIp.entries()) {
    if (timestamps.length < threshold) continue;
    timestamps.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < timestamps.length; right++) {
      while (timestamps[right] - timestamps[left] > windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(ip);
        break;
      }
    }
  }
  flagged.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return flagged;
}
""",
                        "typescript": """function detectSuspiciousIps(
  logLines: string[],
  windowSec: number,
  threshold: number
): string[] {
  if (threshold <= 0 || windowSec < 0) return [];
  const digitsRe = /^\\d+$/;
  const byIp = new Map<string, number[]>();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    let list = byIp.get(ip);
    if (!list) {
      list = [];
      byIp.set(ip, list);
    }
    list.push(Number(tsStr));
  }

  const flagged: string[] = [];
  for (const [ip, timestamps] of Array.from(byIp.entries())) {
    if (timestamps.length < threshold) continue;
    timestamps.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < timestamps.length; right++) {
      while (timestamps[right] - timestamps[left] > windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(ip);
        break;
      }
    }
  }
  flagged.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return flagged;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "out_of_order_burst_and_inclusive_boundary",
                            "args": [
                                [
                                    "110 10.0.0.9 POST /login 401 12",
                                    "100 10.0.0.9 POST /login 401 15",
                                    "105 10.0.0.9 POST /login 401 11",
                                    "100 10.0.0.2 GET /home 200 8",
                                    "111 10.0.0.2 GET /home 200 9",
                                    "122 10.0.0.2 GET /home 200 7",
                                ],
                                10,
                                3,
                            ],
                            "expected": ["10.0.0.9"],
                        },
                        {
                            "name": "same_second_burst_and_sorted_output",
                            "args": [
                                [
                                    "500 192.168.1.20 GET /a 200 3",
                                    "500 192.168.1.20 GET /b 200 4",
                                    "500 192.168.1.20 GET /c 200 5",
                                    "200 10.0.0.1 GET /x 404 2",
                                    "200 10.0.0.1 GET /y 404 2",
                                    "200 10.0.0.1 GET /z 404 2",
                                ],
                                0,
                                3,
                            ],
                            "expected": ["10.0.0.1", "192.168.1.20"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "just_outside_window_not_flagged",
                            "args": [
                                [
                                    "100 10.1.1.1 GET /a 200 5",
                                    "105 10.1.1.1 GET /a 200 5",
                                    "111 10.1.1.1 GET /a 200 5",
                                    "116 10.1.1.1 GET /a 200 5",
                                    "malformed line 10.1.1.1",
                                ],
                                10,
                                3,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "burst_occurs_late_after_quiet_period",
                            "args": [
                                [
                                    "10 172.16.0.5 GET /a 200 1",
                                    "1000 172.16.0.5 GET /a 200 1",
                                    "1004 172.16.0.5 GET /b 500 2",
                                    "1002 172.16.0.5 GET /c 403 3",
                                    "1005 172.16.0.5 GET /d 200 1",
                                ],
                                5,
                                4,
                            ],
                            "expected": ["172.16.0.5"],
                        },
                        {
                            "name": "threshold_one_flags_every_valid_ip",
                            "args": [
                                [
                                    "50 203.0.113.5 GET /ok 200 2",
                                    "51 198.51.100.2 GET /ok 200 2",
                                    "52 198.51.100.2 GET /bad 999 2",
                                ],
                                0,
                                1,
                            ],
                            "expected": ["198.51.100.2", "203.0.113.5"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Group parsed integer timestamps into a list per IP (`dict[str, list[int]]`).",
                        "Sort each IP's timestamps ascending, then sweep a right pointer while advancing `left` whenever `timestamps[right] - timestamps[left] > window_sec`.",
                        "As soon as `right - left + 1 >= threshold`, record the IP and break out of its loop; finally sort all flagged IPs.",
                    ],
                    "hint_ladder_zh": [
                        "先按 IP 将解析后的整数时间戳收集到列表中（`dict[str, list[int]]`）。",
                        "对每个 IP 的时间戳列表升序排序，用双指针维护窗口：当 `timestamps[right] - timestamps[left] > window_sec` 时右移 `left`。",
                        "一旦窗口大小 `right - left + 1 >= threshold` 即可标记该 IP 并跳出循环，最后将所有异常 IP 升序返回。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # DEVOPS JUNIOR 2: Docker Compose Validator, Port Conflicts & Startup Waves
    # =========================================================================
    {
        "slug": "devops-docker-compose-junior",
        "title": "Docker Compose Validator, Port Conflicts & Startup Waves",
        "domain": "devops",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Docker Compose Validator, Port Conflicts & Startup Waves",
            "title_zh": "Docker Compose 端口冲突校验、宿主机资源审计与启动顺序编排",
            "domain": "devops",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a Docker Compose pre-flight checker that detects host port conflicts and missing required environment variables, audits aggregate and per-service CPU/memory budgets, and computes parallel topological startup waves.",
            "summary_zh": "实现 Docker Compose 发布前预检工具：校验宿主机端口冲突与缺失环境变量，审计宿主机总配额及单服务 CPU/内存上限，并基于依赖图编排并行启动波次。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Docker Images vs Running Containers & Multi-Stage Dockerfiles",
                    "topic_zh": "Docker 镜像与运行容器的区别及多阶段构建优势",
                    "prompt_en": "Explain the core difference between a Docker image and a running container, including how layered filesystems work. Then explain why a multi-stage Dockerfile dramatically shrinks image size and improves security compared to a single-stage build.",
                    "prompt_zh": "请解释 Docker 镜像与运行中容器的核心区别（包括分层文件系统机制），并说明为什么多阶段构建（Multi-stage Dockerfile）相比单阶段构建能够显著缩小镜像体积并提升安全性。",
                    "key_points": [
                        "A Docker image is an immutable, read-only stack of filesystem layers plus metadata; a container is a live isolated process running on top of that image with a thin writable copy-on-write layer",
                        "Multiple containers can share the exact same underlying read-only image layers, saving disk space and startup time",
                        "Multi-stage Dockerfiles compile/bundle in a heavy builder stage (SDKs, compilers, dev dependencies) and `COPY --from=builder` only the runtime artifacts into a minimal base image (`alpine`, `slim`, or `distroless`)",
                        "Smaller runtime images speed up CI pushes/cluster pulls and eliminate unnecessary tools (`gcc`, `curl`, package managers) that enlarge the CVE attack surface",
                    ],
                    "follow_ups": [
                        "Why does running `rm -rf /tmp/build-cache` in a separate `RUN` layer fail to reduce the final Docker image size?",
                        "How should you order `COPY package.json` vs `COPY . .` in a Dockerfile to maximize build cache hits?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Container Restart Policies vs Healthcheck Directives",
                    "topic_zh": "容器重启策略（restart）与健康检查（healthcheck）对比",
                    "prompt_en": "In Docker Compose, how do `restart` policies (`unless-stopped`, `on-failure`, `always`) differ from a `healthcheck` directive? Give a concrete scenario where `restart: unless-stopped` alone fails to protect availability.",
                    "prompt_zh": "在 Docker Compose 中，`restart` 重启策略（如 `unless-stopped`、`on-failure`、`always`）与 `healthcheck` 健康检查分别起什么作用？请举一个仅配置 `restart: unless-stopped` 无法保障服务可用性的具体场景。",
                    "key_points": [
                        "`restart` policies react only when the container's main process (PID 1) exits: `on-failure` restarts on non-zero exit codes, while `unless-stopped` restarts on any crash or host reboot unless explicitly stopped",
                        "`healthcheck` periodically executes an in-container probe (`interval`, `timeout`, `retries`, `start_period`) to verify the service is actually responsive and marks it `healthy` or `unhealthy`",
                        "Failure scenario: a web app deadlocks, runs out of DB connections, or stops responding on HTTP while PID 1 stays alive—Docker sees status `Up`, so `restart` never triggers",
                        "Combining `healthcheck` with `depends_on: condition: service_healthy` prevents dependent containers from crashing before a database finishes initializing, and lets orchestrators/load balancers stop routing to unhealthy instances",
                    ],
                    "follow_ups": [
                        "Why is `start_period` important in a `healthcheck` configuration for JVM or migration-heavy services?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Host Port Conflict & Missing Env Validator",
                    "title_zh": "Part 1：宿主机端口冲突与缺失环境变量校验",
                    "prompt_markdown_en": """### Background
Before running `docker compose up`, your CI pipeline validates a parsed Compose specification to catch two frequent deployment mistakes: multiple services binding the same host port, and missing required environment variables.

### Problem Statement
Write `validate_compose_config(services)` (JS/TS: `validateComposeConfig(services)`), where `services` is a dictionary mapping each service name to a config object with optional fields:
- `"ports"`: list of `"<host_port>:<container_port>"` strings (default `[]`).
- `"required_env"`: list of required environment variable names (default `[]`).
- `"env"`: dictionary of configured environment variables (default `{}`).

Return `{"port_conflicts": ..., "missing_env": ...}`:
1. **`port_conflicts`**:
   - Extract `host_port` (the substring before `":"`) from each entry in a service's `"ports"`.
   - If **more than 1 distinct service** binds the same `host_port`, map `host_port` (string) to the **sorted list of distinct service names** binding it.
   - Omit ports used by only one service (even if listed twice inside that same single service).
2. **`missing_env`**:
   - For each service, an entry in `"required_env"` is considered **missing** if the key is absent from `"env"`, OR its value is `None`/`null`, OR its value is an empty string `""`.
   - If a service has at least one missing required env var, map that service name to its **sorted unique list** of missing variable names.
   - Omit services that have no missing required env vars.

### Constraints & Notes
- Non-empty values such as `"0"`, `0`, or `False` in `"env"` are considered **present** (not missing).
- If `services` is empty or has no issues, return `{"port_conflicts": {}, "missing_env": {}}`.

### Example
```text
services = {
  "web": {
    "ports": ["8080:80"],
    "required_env": ["API_URL"],
    "env": {"API_URL": "http://api:8000"}
  },
  "api": {
    "ports": ["8080:8000", "9090:9090"],
    "required_env": ["DB_PASS", "JWT_SECRET", "DEBUG"],
    "env": {"DB_PASS": "", "DEBUG": "0"}
  }
}

Output:
{
  "port_conflicts": {"8080": ["api", "web"]},
  "missing_env": {"api": ["DB_PASS", "JWT_SECRET"]}
}
```""",
                    "prompt_markdown_zh": """### 背景
在执行 `docker compose up` 前，CI 流水线会对解析后的 Compose 配置进行预检，提前拦截两类常见故障：多个服务争抢同一宿主机端口，以及必需的环境变量缺失或为空。

### 题目要求
实现 `validate_compose_config(services)`（JS/TS 为 `validateComposeConfig(services)`），参数 `services` 为字典，键为服务名，值为包含以下可选字段的配置对象：
- `"ports"`：形如 `"<host_port>:<container_port>"` 的端口映射列表（默认 `[]`）。
- `"required_env"`：该服务必需的环境变量名列表（默认 `[]`）。
- `"env"`：已配置的环境变量字典（默认 `{}`）。

返回 `{"port_conflicts": ..., "missing_env": ...}`：
1. **`port_conflicts`（端口冲突）**：
   - 从每个服务的 `"ports"` 条目中提取 `":"` 之前的 `host_port`。
   - 若同一个 `host_port` 被**超过 1 个不同服务**映射，则将 `host_port`（字符串）映射到按**字母升序排列的去重服务名列表**。
   - 仅被单个服务使用的端口不记入冲突（即使同一服务内重复声明了同一端口）。
2. **`missing_env`（缺失环境变量）**：
   - 对于每个服务的 `"required_env"`，若某个变量名不在 `"env"` 中，或其值为 `None`/`null` 或空字符串 `""`，则视为**缺失**。
   - 若某服务至少缺失 1 个必需变量，将该服务名映射到**去重并升序排列**的缺失变量名列表。
   - 没有缺失变量的服务不出现在 `missing_env` 中。

### 约束与说明
- `"env"` 中的 `"0"`、`0` 或 `False` 均视为**已配置**（不算缺失）。
- 若 `services` 为空或无任何问题，返回 `{"port_conflicts": {}, "missing_env": {}}`。

### 示例
```text
services = {
  "web": {
    "ports": ["8080:80"],
    "required_env": ["API_URL"],
    "env": {"API_URL": "http://api:8000"}
  },
  "api": {
    "ports": ["8080:8000", "9090:9090"],
    "required_env": ["DB_PASS", "JWT_SECRET", "DEBUG"],
    "env": {"DB_PASS": "", "DEBUG": "0"}
  }
}

输出:
{
  "port_conflicts": {"8080": ["api", "web"]},
  "missing_env": {"api": ["DB_PASS", "JWT_SECRET"]}
}
```""",
                    "glossary_en": {
                        "host port binding": "Mapping a TCP/UDP port on the host machine to a container's internal listening port (`host:container`).",
                        "port conflict": "Two distinct containers attempting to bind the same host port simultaneously, causing startup failure.",
                        "fail-fast validation": "Detecting configuration errors during CI/pre-flight checks before attempting container rollout.",
                    },
                    "glossary_zh": {
                        "宿主机端口映射": "将宿主机上的端口转发至容器内部监听端口的配置（`宿主机端口:容器端口`）。",
                        "端口冲突": "多个不同容器尝试同时绑定同一宿主机端口导致的启动失败。",
                        "快速失败校验": "在真正拉起容器前于 CI 预检阶段尽早暴露配置错误。",
                    },
                    "reading_traps": [
                        "Treat `None`/`null` and empty string `''` as missing env vars, but do NOT treat falsy values like `0` or `False` as missing",
                        "Only report a host port conflict when MORE THAN ONE distinct service binds that port; deduplicate service names per port",
                        "Omit services with zero missing env vars from `missing_env` and omit non-conflicting ports from `port_conflicts`",
                    ],
                    "entry_function": {
                        "python": "validate_compose_config",
                        "javascript": "validateComposeConfig",
                        "typescript": "validateComposeConfig",
                    },
                    "starter_code": {
                        "python": """def validate_compose_config(services: dict[str, dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function validateComposeConfig(services) {
  // Write your solution here
}
""",
                        "typescript": """function validateComposeConfig(
  services: Record<string, Record<string, any>>
): { port_conflicts: Record<string, string[]>; missing_env: Record<string, string[]> } {
  return { port_conflicts: {}, missing_env: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def validate_compose_config(services: dict[str, dict]) -> dict:
    port_owners: dict[str, set[str]] = {}
    missing_env: dict[str, list[str]] = {}

    for svc_name, cfg in services.items():
        for mapping in cfg.get("ports") or []:
            host_port = str(mapping).split(":", 1)[0].strip()
            if host_port:
                port_owners.setdefault(host_port, set()).add(svc_name)

        env = cfg.get("env") or {}
        missing: set[str] = set()
        for key in cfg.get("required_env") or []:
            if key not in env or env[key] is None or env[key] == "":
                missing.add(key)
        if missing:
            missing_env[svc_name] = sorted(missing)

    port_conflicts = {
        port: sorted(owners)
        for port, owners in port_owners.items()
        if len(owners) > 1
    }
    return {"port_conflicts": port_conflicts, "missing_env": missing_env}
""",
                        "javascript": """function validateComposeConfig(services) {
  const portOwners = new Map();
  const missingEnv = {};

  for (const [svcName, cfg] of Object.entries(services)) {
    const ports = (cfg && cfg.ports) || [];
    for (const mapping of ports) {
      const hostPort = String(mapping).split(":")[0].trim();
      if (hostPort) {
        if (!portOwners.has(hostPort)) portOwners.set(hostPort, new Set());
        portOwners.get(hostPort).add(svcName);
      }
    }

    const env = (cfg && cfg.env) || {};
    const requiredEnv = (cfg && cfg.required_env) || [];
    const missing = new Set();
    for (const key of requiredEnv) {
      const hasKey = Object.prototype.hasOwnProperty.call(env, key);
      const val = env[key];
      if (!hasKey || val === null || val === undefined || val === "") {
        missing.add(key);
      }
    }
    if (missing.size > 0) {
      missingEnv[svcName] = Array.from(missing).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    }
  }

  const portConflicts = {};
  for (const [port, owners] of portOwners.entries()) {
    if (owners.size > 1) {
      portConflicts[port] = Array.from(owners).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    }
  }
  return { port_conflicts: portConflicts, missing_env: missingEnv };
}
""",
                        "typescript": """function validateComposeConfig(
  services: Record<string, Record<string, any>>
): { port_conflicts: Record<string, string[]>; missing_env: Record<string, string[]> } {
  const portOwners = new Map<string, Set<string>>();
  const missingEnv: Record<string, string[]> = {};

  for (const [svcName, cfg] of Object.entries(services)) {
    const ports: string[] = (cfg && cfg.ports) || [];
    for (const mapping of ports) {
      const hostPort = String(mapping).split(":")[0].trim();
      if (hostPort) {
        let set = portOwners.get(hostPort);
        if (!set) {
          set = new Set<string>();
          portOwners.set(hostPort, set);
        }
        set.add(svcName);
      }
    }

    const env: Record<string, any> = (cfg && cfg.env) || {};
    const requiredEnv: string[] = (cfg && cfg.required_env) || [];
    const missing = new Set<string>();
    for (const key of requiredEnv) {
      const hasKey = Object.prototype.hasOwnProperty.call(env, key);
      const val = env[key];
      if (!hasKey || val === null || val === undefined || val === "") {
        missing.add(key);
      }
    }
    if (missing.size > 0) {
      missingEnv[svcName] = Array.from(missing).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    }
  }

  const portConflicts: Record<string, string[]> = {};
  for (const [port, owners] of Array.from(portOwners.entries())) {
    if (owners.size > 1) {
      portConflicts[port] = Array.from(owners).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    }
  }
  return { port_conflicts: portConflicts, missing_env: missingEnv };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "single_port_conflict_and_missing_empty_env",
                            "args": [
                                {
                                    "web": {
                                        "ports": ["8080:80"],
                                        "required_env": ["API_URL"],
                                        "env": {"API_URL": "http://api:8000"},
                                    },
                                    "api": {
                                        "ports": ["8080:8000", "9090:9090"],
                                        "required_env": ["DB_PASS", "JWT_SECRET", "DEBUG"],
                                        "env": {"DB_PASS": "", "DEBUG": "0"},
                                    },
                                }
                            ],
                            "expected": {
                                "port_conflicts": {"8080": ["api", "web"]},
                                "missing_env": {"api": ["DB_PASS", "JWT_SECRET"]},
                            },
                        },
                        {
                            "name": "clean_compose_config_no_issues",
                            "args": [
                                {
                                    "db": {
                                        "ports": ["5432:5432"],
                                        "required_env": ["POSTGRES_PASSWORD"],
                                        "env": {"POSTGRES_PASSWORD": "secret"},
                                    },
                                    "redis": {
                                        "ports": ["6379:6379"],
                                    },
                                }
                            ],
                            "expected": {"port_conflicts": {}, "missing_env": {}},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "falsy_zero_and_false_are_valid_while_null_is_missing",
                            "args": [
                                {
                                    "worker": {
                                        "ports": ["7000:7000", "7000:7001"],
                                        "required_env": ["RETRIES", "DRY_RUN", "TOKEN", "TOKEN"],
                                        "env": {"RETRIES": 0, "DRY_RUN": False, "TOKEN": None},
                                    }
                                }
                            ],
                            "expected": {
                                "port_conflicts": {},
                                "missing_env": {"worker": ["TOKEN"]},
                            },
                        },
                        {
                            "name": "three_services_conflict_on_two_ports",
                            "args": [
                                {
                                    "z_svc": {"ports": ["80:8000", "443:8443"]},
                                    "a_svc": {"ports": ["80:80"]},
                                    "m_svc": {"ports": ["80:3000", "443:443"]},
                                }
                            ],
                            "expected": {
                                "port_conflicts": {
                                    "80": ["a_svc", "m_svc", "z_svc"],
                                    "443": ["m_svc", "z_svc"],
                                },
                                "missing_env": {},
                            },
                        },
                        {
                            "name": "empty_services_map",
                            "args": [{}],
                            "expected": {"port_conflicts": {}, "missing_env": {}},
                        },
                    ],
                    "expected_complexity": {"time": "O(S + P log S + E log E)", "space": "O(S + P + E)"},
                    "hint_ladder": [
                        "Use a map `port_owners: dict[str, set[str]]` to collect distinct service names for every extracted `host_port`.",
                        "When checking `required_env`, explicitly test key absence, `None`/`null`, and `''`—do not use truthiness (`if not env.get(k)`), which breaks on `0` and `False`.",
                        "Filter `port_owners` to entries with `len(owners) > 1` and sort each list alphabetically.",
                    ],
                    "hint_ladder_zh": [
                        "用 `port_owners: dict[str, set[str]]` 记录每个宿主机端口对应的去重服务集合。",
                        "校验 `required_env` 时显式判断键不存在、`None`/`null` 或空串 `''`，切勿用简单布尔取反（会误判 `0` 和 `False`）。",
                        "最后仅保留归属服务数 `> 1` 的端口并对列表升序排序。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Host Resource Budget & Per-Service Cap Auditor",
                    "title_zh": "Part 2：宿主机总资源预算与单服务上限审计",
                    "prompt_markdown_en": """### Problem Statement
Next, verify that the stack's CPU and memory reservations fit on the target host and obey per-service resource caps.

Write `audit_host_resources(services, host_limits, per_service_cap)` (JS/TS: `auditHostResources(services, hostLimits, perServiceCap)`):
- `services`: dict mapping service name to resource specs:
  - `"cpu_millicores"`: integer CPU per replica (default `0`).
  - `"memory_mb"`: integer memory in MB per replica (default `0`).
  - `"replicas"`: optional integer count of replicas (default `1`).
- `host_limits`: `{"cpu_millicores": int, "memory_mb": int}` — maximum total CPU and memory available on the host.
- `per_service_cap`: `{"cpu_millicores": int, "memory_mb": int}` — maximum effective CPU and memory allowed for any single service.

Compute:
1. For each service:
   - `service_cpu = cpu_millicores * replicas`
   - `service_memory = memory_mb * replicas`
   - If `service_cpu > per_service_cap["cpu_millicores"]` OR `service_memory > per_service_cap["memory_mb"]`, include the service name in `exceeding_services`.
2. Sum `total_cpu_millicores` and `total_memory_mb` across all services.
3. Determine `fits` (boolean): `True` **if and only if**:
   - `total_cpu_millicores <= host_limits["cpu_millicores"]`, AND
   - `total_memory_mb <= host_limits["memory_mb"]`, AND
   - `exceeding_services` is empty.
4. Return:
```json
{
  "fits": true,
  "total_cpu_millicores": 1500,
  "total_memory_mb": 1024,
  "exceeding_services": []
}
```
where `exceeding_services` is sorted alphabetically.

### Constraints & Notes
- Exact equality with `host_limits` or `per_service_cap` is allowed (does **not** exceed).
- Services with `replicas = 0` consume `0` CPU and `0` memory.

### Example
```text
services = {
  "web": {"cpu_millicores": 500, "memory_mb": 256, "replicas": 2},
  "db": {"cpu_millicores": 1500, "memory_mb": 1024}
}
host_limits = {"cpu_millicores": 4000, "memory_mb": 4096}
per_service_cap = {"cpu_millicores": 1200, "memory_mb": 1024}

Output:
{
  "fits": false,
  "total_cpu_millicores": 2500,
  "total_memory_mb": 1536,
  "exceeding_services": ["db"]
}
```""",
                    "prompt_markdown_zh": """### 题目要求
接下来需要校验整套服务的 CPU 与内存配额是否满足目标宿主机总容量，且没有任何单个服务超出单服务资源上限。

实现 `audit_host_resources(services, host_limits, per_service_cap)`（JS/TS 为 `auditHostResources(services, hostLimits, perServiceCap)`）：
- `services`：字典，键为服务名，值包含资源配置：
  - `"cpu_millicores"`：单副本 CPU 毫核整数（默认 `0`）。
  - `"memory_mb"`：单副本内存 MB 整数（默认 `0`）。
  - `"replicas"`：可选整数副本数（默认 `1`）。
- `host_limits`：`{"cpu_millicores": int, "memory_mb": int}`，宿主机总可用 CPU 与内存上限。
- `per_service_cap`：`{"cpu_millicores": int, "memory_mb": int}`，单个服务允许的最大总 CPU 与总内存上限。

计算规则：
1. 对每个服务计算总占用：
   - `service_cpu = cpu_millicores * replicas`
   - `service_memory = memory_mb * replicas`
   - 若 `service_cpu > per_service_cap["cpu_millicores"]` 或 `service_memory > per_service_cap["memory_mb"]`，将该服务名记入 `exceeding_services`。
2. 汇总所有服务的 `total_cpu_millicores` 与 `total_memory_mb`。
3. 计算布尔值 `fits`：当且仅当以下**三条同时成立**时为 `True`：
   - `total_cpu_millicores <= host_limits["cpu_millicores"]`
   - `total_memory_mb <= host_limits["memory_mb"]`
   - `exceeding_services` 为空
4. 返回：
```json
{
  "fits": true,
  "total_cpu_millicores": 1500,
  "total_memory_mb": 1024,
  "exceeding_services": []
}
```
其中 `exceeding_services` 必须按字母升序排列。

### 约束与说明
- 恰好等于 `host_limits` 或 `per_service_cap` 视为合规（未超限）。
- `replicas = 0` 的服务占用 `0` CPU 与 `0` 内存。

### 示例
```text
services = {
  "web": {"cpu_millicores": 500, "memory_mb": 256, "replicas": 2},
  "db": {"cpu_millicores": 1500, "memory_mb": 1024}
}
host_limits = {"cpu_millicores": 4000, "memory_mb": 4096}
per_service_cap = {"cpu_millicores": 1200, "memory_mb": 1024}

输出:
{
  "fits": false,
  "total_cpu_millicores": 2500,
  "total_memory_mb": 1536,
  "exceeding_services": ["db"]
}
```""",
                    "glossary_en": {
                        "millicore": "One thousandth of a CPU core (`1000m = 1 vCPU`), standard unit for container CPU budgets.",
                        "replicas": "Number of identical container instances scaled for a single service.",
                        "per-service cap": "Maximum resource quota a single service is permitted to consume to prevent noisy-neighbor starvation.",
                    },
                    "glossary_zh": {
                        "毫核（millicore）": "CPU 核心数的千分之一（`1000m = 1 vCPU`），容器资源配额常用单位。",
                        "副本数（replicas）": "单个服务并行运行的相同容器实例数量。",
                        "单服务上限": "限制单个服务的最大资源占用，防止单点服务挤占整机资源（嘈杂邻居问题）。",
                    },
                    "reading_traps": [
                        "`replicas` defaults to `1` when omitted, NOT `0`—and when explicitly `0`, `cfg.get('replicas') or 1` would wrongly turn `0` into `1`!",
                        "`fits` requires BOTH aggregate host limits to hold AND `exceeding_services` to be empty",
                        "Exact equality (`==`) with `host_limits` or `per_service_cap` is valid and does NOT exceed",
                    ],
                    "entry_function": {
                        "python": "audit_host_resources",
                        "javascript": "auditHostResources",
                        "typescript": "auditHostResources",
                    },
                    "starter_code": {
                        "python": """def audit_host_resources(
    services: dict[str, dict],
    host_limits: dict[str, int],
    per_service_cap: dict[str, int],
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function auditHostResources(services, hostLimits, perServiceCap) {
  // Write your solution here
}
""",
                        "typescript": """function auditHostResources(
  services: Record<string, Record<string, any>>,
  hostLimits: { cpu_millicores: number; memory_mb: number },
  perServiceCap: { cpu_millicores: number; memory_mb: number }
): {
  fits: boolean;
  total_cpu_millicores: number;
  total_memory_mb: number;
  exceeding_services: string[];
} {
  return {
    fits: true,
    total_cpu_millicores: 0,
    total_memory_mb: 0,
    exceeding_services: [],
  };
}
""",
                    },
                    "reference_solution": {
                        "python": """def audit_host_resources(
    services: dict[str, dict],
    host_limits: dict[str, int],
    per_service_cap: dict[str, int],
) -> dict:
    total_cpu = 0
    total_mem = 0
    exceeding: list[str] = []

    cap_cpu = per_service_cap["cpu_millicores"]
    cap_mem = per_service_cap["memory_mb"]

    for svc_name, cfg in services.items():
        replicas = cfg["replicas"] if "replicas" in cfg and cfg["replicas"] is not None else 1
        svc_cpu = cfg.get("cpu_millicores", 0) * replicas
        svc_mem = cfg.get("memory_mb", 0) * replicas
        total_cpu += svc_cpu
        total_mem += svc_mem
        if svc_cpu > cap_cpu or svc_mem > cap_mem:
            exceeding.append(svc_name)

    exceeding.sort()
    fits = (
        total_cpu <= host_limits["cpu_millicores"]
        and total_mem <= host_limits["memory_mb"]
        and len(exceeding) == 0
    )
    return {
        "fits": fits,
        "total_cpu_millicores": total_cpu,
        "total_memory_mb": total_mem,
        "exceeding_services": exceeding,
    }
""",
                        "javascript": """function auditHostResources(services, hostLimits, perServiceCap) {
  let totalCpu = 0;
  let totalMem = 0;
  const exceeding = [];

  for (const [svcName, cfg] of Object.entries(services)) {
    const replicas =
      cfg && cfg.replicas !== undefined && cfg.replicas !== null ? cfg.replicas : 1;
    const svcCpu = ((cfg && cfg.cpu_millicores) || 0) * replicas;
    const svcMem = ((cfg && cfg.memory_mb) || 0) * replicas;
    totalCpu += svcCpu;
    totalMem += svcMem;
    if (svcCpu > perServiceCap.cpu_millicores || svcMem > perServiceCap.memory_mb) {
      exceeding.push(svcName);
    }
  }

  exceeding.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const fits =
    totalCpu <= hostLimits.cpu_millicores &&
    totalMem <= hostLimits.memory_mb &&
    exceeding.length === 0;

  return {
    fits,
    total_cpu_millicores: totalCpu,
    total_memory_mb: totalMem,
    exceeding_services: exceeding,
  };
}
""",
                        "typescript": """function auditHostResources(
  services: Record<string, Record<string, any>>,
  hostLimits: { cpu_millicores: number; memory_mb: number },
  perServiceCap: { cpu_millicores: number; memory_mb: number }
): {
  fits: boolean;
  total_cpu_millicores: number;
  total_memory_mb: number;
  exceeding_services: string[];
} {
  let totalCpu = 0;
  let totalMem = 0;
  const exceeding: string[] = [];

  for (const [svcName, cfg] of Object.entries(services)) {
    const replicas: number =
      cfg && cfg.replicas !== undefined && cfg.replicas !== null ? Number(cfg.replicas) : 1;
    const svcCpu = Number((cfg && cfg.cpu_millicores) || 0) * replicas;
    const svcMem = Number((cfg && cfg.memory_mb) || 0) * replicas;
    totalCpu += svcCpu;
    totalMem += svcMem;
    if (svcCpu > perServiceCap.cpu_millicores || svcMem > perServiceCap.memory_mb) {
      exceeding.push(svcName);
    }
  }

  exceeding.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const fits =
    totalCpu <= hostLimits.cpu_millicores &&
    totalMem <= hostLimits.memory_mb &&
    exceeding.length === 0;

  return {
    fits,
    total_cpu_millicores: totalCpu,
    total_memory_mb: totalMem,
    exceeding_services: exceeding,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "fits_host_but_one_service_exceeds_cap",
                            "args": [
                                {
                                    "web": {"cpu_millicores": 500, "memory_mb": 256, "replicas": 2},
                                    "db": {"cpu_millicores": 1500, "memory_mb": 1024},
                                },
                                {"cpu_millicores": 4000, "memory_mb": 4096},
                                {"cpu_millicores": 1200, "memory_mb": 1024},
                            ],
                            "expected": {
                                "fits": False,
                                "total_cpu_millicores": 2500,
                                "total_memory_mb": 1536,
                                "exceeding_services": ["db"],
                            },
                        },
                        {
                            "name": "exact_boundary_fits_all_limits",
                            "args": [
                                {
                                    "api": {"cpu_millicores": 500, "memory_mb": 512, "replicas": 2},
                                    "cache": {"cpu_millicores": 1000, "memory_mb": 1024},
                                },
                                {"cpu_millicores": 2000, "memory_mb": 2048},
                                {"cpu_millicores": 1000, "memory_mb": 1024},
                            ],
                            "expected": {
                                "fits": True,
                                "total_cpu_millicores": 2000,
                                "total_memory_mb": 2048,
                                "exceeding_services": [],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "each_service_within_cap_but_host_memory_exceeded",
                            "args": [
                                {
                                    "svc_a": {"cpu_millicores": 400, "memory_mb": 600},
                                    "svc_b": {"cpu_millicores": 400, "memory_mb": 600},
                                    "svc_c": {"cpu_millicores": 400, "memory_mb": 600},
                                },
                                {"cpu_millicores": 2000, "memory_mb": 1500},
                                {"cpu_millicores": 1000, "memory_mb": 1000},
                            ],
                            "expected": {
                                "fits": False,
                                "total_cpu_millicores": 1200,
                                "total_memory_mb": 1800,
                                "exceeding_services": [],
                            },
                        },
                        {
                            "name": "zero_replicas_and_multiple_exceeding_sorted",
                            "args": [
                                {
                                    "disabled_job": {"cpu_millicores": 4000, "memory_mb": 8192, "replicas": 0},
                                    "z_worker": {"cpu_millicores": 300, "memory_mb": 400, "replicas": 3},
                                    "a_ml": {"cpu_millicores": 1100, "memory_mb": 500},
                                },
                                {"cpu_millicores": 4000, "memory_mb": 4096},
                                {"cpu_millicores": 1000, "memory_mb": 1000},
                            ],
                            "expected": {
                                "fits": False,
                                "total_cpu_millicores": 2000,
                                "total_memory_mb": 1700,
                                "exceeding_services": ["a_ml", "z_worker"],
                            },
                        },
                        {
                            "name": "empty_services_fits",
                            "args": [
                                {},
                                {"cpu_millicores": 1000, "memory_mb": 1024},
                                {"cpu_millicores": 500, "memory_mb": 512},
                            ],
                            "expected": {
                                "fits": True,
                                "total_cpu_millicores": 0,
                                "total_memory_mb": 0,
                                "exceeding_services": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(S log S)", "space": "O(S)"},
                    "hint_ladder": [
                        "Check explicitly whether `'replicas'` is present (and not `None`/`null`) before defaulting to `1`, so `replicas: 0` is preserved.",
                        "Multiply per-replica CPU and memory by `replicas` for each service, accumulate totals, and compare against `per_service_cap`.",
                        "Sort `exceeding_services` alphabetically and compute `fits` using all three conditions.",
                    ],
                    "hint_ladder_zh": [
                        "读取 `replicas` 时显式判断键是否存在且非空，避免 `replicas: 0` 被误设为默认值 `1`。",
                        "将单副本 CPU 和内存乘以 `replicas` 后累加总消耗，并逐一检查是否超过 `per_service_cap`。",
                        "对 `exceeding_services` 升序排序，并结合宿主机总配额与超限列表是否为空计算 `fits`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Parallel Startup Wave Planner (`depends_on`)",
                    "title_zh": "Part 3：基于 `depends_on` 的并行启动波次编排",
                    "prompt_markdown_en": """### Problem Statement
Finally, orchestrate container startup in parallel waves while respecting `depends_on` relationships.

Write `plan_startup_waves(services)` (JS/TS: `planStartupWaves(services)`), where `services` is a dict mapping service name to a config dict with optional `"depends_on": list[str]` (default `[]`):
1. A service can start in **Wave 0** if it has no dependencies.
2. Once all services in earlier waves have started, the next wave contains **every remaining service** whose dependencies have all started, sorted alphabetically.
3. Return the ordered list of waves (`list[list[str]]`).
4. If **any** of the following invalid conditions occur, return `[]`:
   - A circular dependency exists (including a self-dependency `A -> A`).
   - A service declares a dependency on an unknown service name not present in `services`.
   - `services` is empty.

### Constraints & Notes
- Duplicate entries inside a service's `"depends_on"` list (e.g., `["db", "db"]`) should be deduplicated rather than double-counted.
- Every wave must be sorted alphabetically so startup order is deterministic.

### Example
```text
services = {
  "db": {"depends_on": []},
  "redis": {},
  "api": {"depends_on": ["db", "redis"]},
  "worker": {"depends_on": ["redis"]},
  "nginx": {"depends_on": ["api"]}
}

Output:
[
  ["db", "redis"],
  ["api", "worker"],
  ["nginx"]
]
```""",
                    "prompt_markdown_zh": """### 题目要求
最后需要根据服务间的 `depends_on` 依赖关系，编排可并行启动的波次计划。

实现 `plan_startup_waves(services)`（JS/TS 为 `planStartupWaves(services)`），参数 `services` 为服务配置字典，每个服务可选包含 `"depends_on": list[str]`（默认 `[]`）：
1. **第 0 波次**包含所有无依赖的服务，按字母升序排列。
2. 当之前所有波次的服务启动完成后，**下一波次**包含所有前置依赖均已满足的剩余服务，同样按字母升序排列。
3. 返回按顺序排列的波次列表（`list[list[str]]`）。
4. 若出现以下任一情况，直接返回 `[]`：
   - 存在循环依赖（包括自依赖 `A -> A`）。
   - 某服务依赖了 `services` 中未定义的未知服务名。
   - `services` 为空。

### 约束与说明
- 若某服务的 `"depends_on"` 中出现重复依赖名（如 `["db", "db"]`），应先去重，不得重复计入入度。
- 每一波次内部必须按字母升序排列，保证调度结果确定。

### 示例
```text
services = {
  "db": {"depends_on": []},
  "redis": {},
  "api": {"depends_on": ["db", "redis"]},
  "worker": {"depends_on": ["redis"]},
  "nginx": {"depends_on": ["api"]}
}

输出:
[
  ["db", "redis"],
  ["api", "worker"],
  ["nginx"]
]
```""",
                    "glossary_en": {
                        "topological sort": "Ordering directed-acyclic-graph nodes so every dependency appears before the nodes that depend on it.",
                        "startup wave": "A batch of independent services whose prerequisites are satisfied and can start in parallel.",
                        "circular dependency": "A cycle in `depends_on` (e.g., `A -> B -> A`) that makes valid startup ordering impossible.",
                    },
                    "glossary_zh": {
                        "拓扑排序": "对有向无环图节点排序，确保每个被依赖节点都出现在依赖方之前。",
                        "启动波次": "前置依赖均已满足、可同时并行拉起的一组服务。",
                        "循环依赖": "`depends_on` 中形成的闭环（如 `A -> B -> A`），会导致无法确定合法启动顺序。",
                    },
                    "reading_traps": [
                        "Deduplicate each service's `depends_on` list before computing in-degrees so `['db', 'db']` only counts as in-degree 1",
                        "Check for unknown dependencies (names not in `services`) and return `[]` immediately",
                        "Process one full wave at a time (level-by-level BFS / Kahn's algorithm) rather than popping a single node at a time, and return `[]` if scheduled count < total services (cycle detected)",
                    ],
                    "entry_function": {
                        "python": "plan_startup_waves",
                        "javascript": "planStartupWaves",
                        "typescript": "planStartupWaves",
                    },
                    "starter_code": {
                        "python": """def plan_startup_waves(services: dict[str, dict]) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function planStartupWaves(services) {
  // Write your solution here
}
""",
                        "typescript": """function planStartupWaves(services: Record<string, Record<string, any>>): string[][] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def plan_startup_waves(services: dict[str, dict]) -> list[list[str]]:
    if not services:
        return []

    in_degree: dict[str, int] = {svc: 0 for svc in services}
    dependents: dict[str, list[str]] = {svc: [] for svc in services}

    for svc, cfg in services.items():
        deps = set((cfg or {}).get("depends_on") or [])
        for dep in deps:
            if dep not in services:
                return []
            in_degree[svc] += 1
            dependents[dep].append(svc)

    waves: list[list[str]] = []
    ready = sorted(svc for svc, deg in in_degree.items() if deg == 0)
    scheduled = 0

    while ready:
        waves.append(ready)
        scheduled += len(ready)
        next_ready: list[str] = []
        for svc in ready:
            for child in dependents[svc]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    next_ready.append(child)
        next_ready.sort()
        ready = next_ready

    if scheduled != len(services):
        return []
    return waves
""",
                        "javascript": """function planStartupWaves(services) {
  const names = Object.keys(services);
  if (names.length === 0) return [];

  const inDegree = new Map();
  const dependents = new Map();
  for (const svc of names) {
    inDegree.set(svc, 0);
    dependents.set(svc, []);
  }

  for (const svc of names) {
    const cfg = services[svc] || {};
    const deps = new Set(cfg.depends_on || []);
    for (const dep of deps) {
      if (!inDegree.has(dep)) return [];
      inDegree.set(svc, inDegree.get(svc) + 1);
      dependents.get(dep).push(svc);
    }
  }

  const waves = [];
  let ready = names
    .filter((svc) => inDegree.get(svc) === 0)
    .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  let scheduled = 0;

  while (ready.length > 0) {
    waves.push(ready);
    scheduled += ready.length;
    const nextReady = [];
    for (const svc of ready) {
      for (const child of dependents.get(svc)) {
        const nextDeg = inDegree.get(child) - 1;
        inDegree.set(child, nextDeg);
        if (nextDeg === 0) nextReady.push(child);
      }
    }
    nextReady.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    ready = nextReady;
  }

  return scheduled === names.length ? waves : [];
}
""",
                        "typescript": """function planStartupWaves(services: Record<string, Record<string, any>>): string[][] {
  const names = Object.keys(services);
  if (names.length === 0) return [];

  const inDegree = new Map<string, number>();
  const dependents = new Map<string, string[]>();
  for (const svc of names) {
    inDegree.set(svc, 0);
    dependents.set(svc, []);
  }

  for (const svc of names) {
    const cfg = services[svc] || {};
    const depList: string[] = cfg.depends_on || [];
    const deps = new Set<string>(depList);
    for (const dep of Array.from(deps)) {
      if (!inDegree.has(dep)) return [];
      inDegree.set(svc, (inDegree.get(svc) || 0) + 1);
      const children = dependents.get(dep);
      if (children) children.push(svc);
    }
  }

  const waves: string[][] = [];
  let ready = names
    .filter((svc) => inDegree.get(svc) === 0)
    .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  let scheduled = 0;

  while (ready.length > 0) {
    waves.push(ready);
    scheduled += ready.length;
    const nextReady: string[] = [];
    for (const svc of ready) {
      const children = dependents.get(svc) || [];
      for (const child of children) {
        const nextDeg = (inDegree.get(child) || 0) - 1;
        inDegree.set(child, nextDeg);
        if (nextDeg === 0) nextReady.push(child);
      }
    }
    nextReady.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    ready = nextReady;
  }

  return scheduled === names.length ? waves : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "multi_tier_web_stack_waves",
                            "args": [
                                {
                                    "db": {"depends_on": []},
                                    "redis": {},
                                    "api": {"depends_on": ["db", "redis"]},
                                    "worker": {"depends_on": ["redis"]},
                                    "nginx": {"depends_on": ["api"]},
                                }
                            ],
                            "expected": [["db", "redis"], ["api", "worker"], ["nginx"]],
                        },
                        {
                            "name": "circular_dependency_returns_empty",
                            "args": [
                                {
                                    "db": {},
                                    "api": {"depends_on": ["auth", "db"]},
                                    "auth": {"depends_on": ["api"]},
                                }
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "duplicate_depends_on_deduplicated_and_diamond_graph",
                            "args": [
                                {
                                    "base": {},
                                    "left": {"depends_on": ["base", "base"]},
                                    "right": {"depends_on": ["base"]},
                                    "top": {"depends_on": ["right", "left", "left"]},
                                }
                            ],
                            "expected": [["base"], ["left", "right"], ["top"]],
                        },
                        {
                            "name": "unknown_dependency_and_self_cycle",
                            "args": [
                                {
                                    "web": {"depends_on": ["missing_api"]},
                                }
                            ],
                            "expected": [],
                        },
                        {
                            "name": "self_dependency_returns_empty",
                            "args": [
                                {
                                    "app": {"depends_on": ["app"]},
                                }
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O((V + E) + V log V)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Build an `in_degree` map and reverse adjacency list `dependents[dep].append(svc)` after deduplicating each service's `depends_on` list.",
                        "Run level-by-level Kahn's topological sort: start with all zero-in-degree services sorted alphabetically, decrement children's in-degrees, and collect newly ready services for the next wave.",
                        "If any dependency is missing from `services`, or total scheduled services < `len(services)`, return `[]`.",
                    ],
                    "hint_ladder_zh": [
                        "先对每个服务的 `depends_on` 去重，再构建入度表 `in_degree` 与反向邻接表 `dependents[dep].append(svc)`。",
                        "使用按层推进的 Kahn 拓扑排序：每轮取出所有入度为 0 的服务并升序排成一波，递减其下游入度并收集下一波就绪节点。",
                        "若遇到未定义依赖，或最终已编排服务数小于总服务数（存在环），则返回 `[]`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # DEVOPS JUNIOR 3: Backup Checksum Auditor, GFS Retention Cleaner & Disk Quota
    # =========================================================================
    {
        "slug": "devops-cron-backup-junior",
        "title": "Backup Checksum Auditor, GFS Retention Cleaner & Disk Quota",
        "domain": "devops",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Backup Checksum Auditor, GFS Retention Cleaner & Disk Quota",
            "title_zh": "备份校验和巡检、留存策略清理与磁盘水位保护",
            "domain": "devops",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a backup operations toolkit: verify SHA-256 backup integrity against manifests, enforce Grandfather-Father-Son (daily + monthly) snapshot retention, and reclaim disk quota by pruning oldest unpinned snapshots.",
            "summary_zh": "实现自动化备份运维工具集：比对清单与存储对象的 SHA-256 校验和，执行每日/每月混合留存策略识别过期快照，并在磁盘触及水位时优先清理最旧的未锁定快照。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Full vs Incremental Backups & RPO vs RTO",
                    "topic_zh": "全量备份与增量备份对比，以及 RPO 与 RTO 指标",
                    "prompt_en": "Compare full backups and incremental backups in terms of storage usage, backup window duration, and restore complexity. Then define RPO (Recovery Point Objective) and RTO (Recovery Time Objective) using a concrete database outage example.",
                    "prompt_zh": "请从存储占用、备份耗时和恢复复杂度三个维度对比全量备份与增量备份，并结合一个具体的数据库宕机场景解释 RPO（恢复点目标）和 RTO（恢复时间目标）的含义。",
                    "key_points": [
                        "Full backups copy the entire dataset every run—highest storage and backup time, but simplest and fastest single-step restore",
                        "Incremental backups copy only blocks/changes since the previous backup—minimal daily storage and network I/O, but restoring requires replaying the base full backup plus every link in the chain sequentially",
                        "RPO (Recovery Point Objective) is the maximum tolerable data loss measured in time (e.g., 15-minute RPO requires frequent WAL archiving or snapshots, not just nightly dumps)",
                        "RTO (Recovery Time Objective) is the maximum tolerable downtime until the service is restored (improved via automated restore scripts, pre-provisioned standby capacity, and periodic restore drills)",
                    ],
                    "follow_ups": [
                        "If one incremental backup file in the middle of a 7-day chain is corrupted, what happens during a restore and how does backup scheduling mitigate this?",
                        "Why do experienced SRE teams treat an untested backup as equivalent to having no backup at all?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Linux Cron Pitfalls & Monitoring Automated Backup Jobs",
                    "topic_zh": "Linux Cron 定时任务陷阱与备份任务可观测性",
                    "prompt_en": "A nightly Linux `cron` database backup script silently stopped producing valid backups for ten days without anyone noticing. What common `cron` pitfalls cause overlapping runs, missing logs, or silent failures, and how would you redesign the job so failures alert reliably?",
                    "prompt_zh": "一条运行在 Linux `cron` 中的夜间数据库备份脚本连续十天静默失败却无人察觉。请分析 `cron` 容易导致任务重叠、日志丢失和静默失败的常见原因，并说明你会如何加固和监控备份任务。",
                    "key_points": [
                        "Minimal `cron` environment (`PATH`, locale, env vars) differs from an interactive login shell, causing commands found manually to fail under cron",
                        "Overlapping runs occur when a slow backup exceeds the schedule interval—prevent them using `flock -n /var/lock/backup.lock` or `systemd` timers",
                        "Silent failures happen when scripts omit `set -euo pipefail`, ignore pipeline exit codes (e.g. `pg_dump | gzip`), or discard stdout/stderr instead of redirecting to rotated logs / `logger`",
                        "Use dead-man's-switch monitoring (heartbeat ping on verified success, or Prometheus metric `last_backup_success_timestamp` with an alert if older than 26h) so even a dead host or deleted crontab triggers an alert",
                    ],
                    "follow_ups": [
                        "Why is alerting only when a backup script exits non-zero not enough to detect all backup failures?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Backup SHA-256 Checksum Integrity Auditor",
                    "title_zh": "Part 1：备份 SHA-256 校验和完整性巡检",
                    "prompt_markdown_en": """### Background
After nightly database dumps finish uploading to object storage, your verification job compares the expected SHA-256 checksum manifest against the actual checksums reported by storage.

### Problem Statement
Write `audit_backup_checksums(manifests, storage_files)` (JS/TS: `auditBackupChecksums(manifests, storageFiles)`):
- `manifests`: list of expected backup records, each `{"id": str, "sha256": str}`.
- `storage_files`: dictionary mapping backup ID (`str`) to the actual SHA-256 hex string stored in object storage (may also contain untracked IDs not listed in `manifests`, or empty/`None` values).

Classify every backup `id` from `manifests` into one of three categories:
1. `"missing"`: `id` is absent from `storage_files`, OR its value in `storage_files` is `None`/`null`, OR its value is empty/whitespace-only.
2. `"valid"`: `id` is present with a non-empty checksum that matches `manifest["sha256"]` **case-insensitively after trimming leading/trailing whitespace**.
3. `"corrupted"`: `id` is present with a non-empty checksum that does **not** match `manifest["sha256"]`.

Return `{"valid": [...], "corrupted": [...], "missing": [...]}` where each list is sorted alphabetically.

### Constraints & Notes
- Ignore any extra keys in `storage_files` that do not appear in `manifests`.
- Backup IDs in `manifests` are unique.
- Always include all three keys (`"valid"`, `"corrupted"`, `"missing"`) in the returned dictionary.

### Example
```text
manifests = [
  {"id": "bk-001", "sha256": "ABCD1234"},
  {"id": "bk-002", "sha256": "deadbeef"},
  {"id": "bk-003", "sha256": "9999aaaa"}
]
storage_files = {
  "bk-001": "  abcd1234 ",
  "bk-002": "dead0000",
  "untracked-99": "1111"
}

Output:
{
  "valid": ["bk-001"],
  "corrupted": ["bk-002"],
  "missing": ["bk-003"]
}
```""",
                    "prompt_markdown_zh": """### 背景
每晚数据库备份上传至对象存储后，巡检任务需要对比预期备份清单中的 SHA-256 校验和与存储端实际计算的校验和，及时发现缺失或损坏的备份。

### 题目要求
实现 `audit_backup_checksums(manifests, storage_files)`（JS/TS 为 `auditBackupChecksums(manifests, storageFiles)`）：
- `manifests`：预期备份清单列表，每项为 `{"id": str, "sha256": str}`。
- `storage_files`：对象存储实际文件校验和字典，键为备份 ID，值为实际 SHA-256 十六进制字符串（可能包含清单之外的未追踪文件，或空值/`None`）。

将 `manifests` 中的每个备份 `id` 归入以下三类之一：
1. `"missing"`：`id` 不在 `storage_files` 中，或对应值为 `None`/`null`，或去除首尾空白后为空字符串。
2. `"valid"`：`id` 存在且非空，去除首尾空白并忽略大小写后与 `manifest["sha256"]` 一致。
3. `"corrupted"`：`id` 存在且非空，但归一化后的校验和与预期不一致。

返回 `{"valid": [...], "corrupted": [...], "missing": [...]}`，三个列表均按字母升序排列。

### 约束与说明
- 忽略 `storage_files` 中未出现在 `manifests` 里的多余条目。
- `manifests` 中的备份 ID 互不重复。
- 返回字典必须始终包含 `"valid"`、`"corrupted"`、`"missing"` 三个键。

### 示例
```text
manifests = [
  {"id": "bk-001", "sha256": "ABCD1234"},
  {"id": "bk-002", "sha256": "deadbeef"},
  {"id": "bk-003", "sha256": "9999aaaa"}
]
storage_files = {
  "bk-001": "  abcd1234 ",
  "bk-002": "dead0000",
  "untracked-99": "1111"
}

输出:
{
  "valid": ["bk-001"],
  "corrupted": ["bk-002"],
  "missing": ["bk-003"]
}
```""",
                    "glossary_en": {
                        "SHA-256 checksum": "A 256-bit cryptographic digest used to verify that a stored backup file has not been altered or truncated.",
                        "backup manifest": "The authoritative index listing expected backup archive IDs and their recorded digests.",
                        "bit rot / corruption": "Silent data degradation or incomplete transfer causing actual storage checksums to diverge from the manifest.",
                    },
                    "glossary_zh": {
                        "SHA-256 校验和": "用于校验备份文件是否完整且未被篡改或截断的 256 位哈希摘要。",
                        "备份清单（Manifest）": "记录预期备份 ID 及其对应摘要的基准元数据列表。",
                        "数据损坏": "因传输截断或存储异常导致实际校验和与预期不符的现象。",
                    },
                    "reading_traps": [
                        "Normalize both expected and actual checksums with `.strip().lower()`—hex digests frequently differ in casing or carry trailing newlines",
                        "A key present in `storage_files` with value `None`/`null` or whitespace-only string `''` is `missing`, NOT `corrupted`",
                        "Ignore extra untracked files in `storage_files` that are not listed in `manifests`, and sort all three output arrays",
                    ],
                    "entry_function": {
                        "python": "audit_backup_checksums",
                        "javascript": "auditBackupChecksums",
                        "typescript": "auditBackupChecksums",
                    },
                    "starter_code": {
                        "python": """def audit_backup_checksums(
    manifests: list[dict], storage_files: dict[str, str]
) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function auditBackupChecksums(manifests, storageFiles) {
  // Write your solution here
}
""",
                        "typescript": """function auditBackupChecksums(
  manifests: { id: string; sha256: string }[],
  storageFiles: Record<string, string | null>
): { valid: string[]; corrupted: string[]; missing: string[] } {
  return { valid: [], corrupted: [], missing: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def audit_backup_checksums(
    manifests: list[dict], storage_files: dict[str, str]
) -> dict[str, list[str]]:
    valid: list[str] = []
    corrupted: list[str] = []
    missing: list[str] = []

    for entry in manifests:
        bid = entry["id"]
        expected = str(entry["sha256"]).strip().lower()
        raw_actual = storage_files.get(bid)
        if raw_actual is None or not str(raw_actual).strip():
            missing.append(bid)
        elif str(raw_actual).strip().lower() == expected:
            valid.append(bid)
        else:
            corrupted.append(bid)

    valid.sort()
    corrupted.sort()
    missing.sort()
    return {"valid": valid, "corrupted": corrupted, "missing": missing}
""",
                        "javascript": """function auditBackupChecksums(manifests, storageFiles) {
  const valid = [];
  const corrupted = [];
  const missing = [];

  for (const entry of manifests) {
    const bid = entry.id;
    const expected = String(entry.sha256).trim().toLowerCase();
    const hasFile = Object.prototype.hasOwnProperty.call(storageFiles, bid);
    const rawActual = hasFile ? storageFiles[bid] : null;
    if (rawActual === null || rawActual === undefined || String(rawActual).trim() === "") {
      missing.push(bid);
    } else if (String(rawActual).trim().toLowerCase() === expected) {
      valid.push(bid);
    } else {
      corrupted.push(bid);
    }
  }

  const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
  valid.sort(cmp);
  corrupted.sort(cmp);
  missing.sort(cmp);
  return { valid, corrupted, missing };
}
""",
                        "typescript": """function auditBackupChecksums(
  manifests: { id: string; sha256: string }[],
  storageFiles: Record<string, string | null>
): { valid: string[]; corrupted: string[]; missing: string[] } {
  const valid: string[] = [];
  const corrupted: string[] = [];
  const missing: string[] = [];

  for (const entry of manifests) {
    const bid = entry.id;
    const expected = String(entry.sha256).trim().toLowerCase();
    const hasFile = Object.prototype.hasOwnProperty.call(storageFiles, bid);
    const rawActual = hasFile ? storageFiles[bid] : null;
    if (rawActual === null || rawActual === undefined || String(rawActual).trim() === "") {
      missing.push(bid);
    } else if (String(rawActual).trim().toLowerCase() === expected) {
      valid.push(bid);
    } else {
      corrupted.push(bid);
    }
  }

  const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);
  valid.sort(cmp);
  corrupted.sort(cmp);
  missing.sort(cmp);
  return { valid, corrupted, missing };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "valid_corrupted_missing_and_untracked_ignored",
                            "args": [
                                [
                                    {"id": "bk-001", "sha256": "ABCD1234"},
                                    {"id": "bk-002", "sha256": "deadbeef"},
                                    {"id": "bk-003", "sha256": "9999aaaa"},
                                ],
                                {
                                    "bk-001": "  abcd1234 ",
                                    "bk-002": "dead0000",
                                    "untracked-99": "1111",
                                },
                            ],
                            "expected": {
                                "valid": ["bk-001"],
                                "corrupted": ["bk-002"],
                                "missing": ["bk-003"],
                            },
                        },
                        {
                            "name": "empty_string_treated_as_missing_and_sorted",
                            "args": [
                                [
                                    {"id": "z-dump", "sha256": "aa11"},
                                    {"id": "a-dump", "sha256": "bb22"},
                                    {"id": "m-dump", "sha256": "cc33"},
                                ],
                                {
                                    "z-dump": "AA11",
                                    "a-dump": "",
                                    "m-dump": "cc33",
                                },
                            ],
                            "expected": {
                                "valid": ["m-dump", "z-dump"],
                                "corrupted": [],
                                "missing": ["a-dump"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "null_and_whitespace_storage_values_are_missing",
                            "args": [
                                [
                                    {"id": "b3", "sha256": "111"},
                                    {"id": "b1", "sha256": "222"},
                                    {"id": "b2", "sha256": "333"},
                                    {"id": "b4", "sha256": "444"},
                                ],
                                {
                                    "b3": "999",
                                    "b1": "888",
                                    "b2": "   ",
                                    "b4": None,
                                },
                            ],
                            "expected": {
                                "valid": [],
                                "corrupted": ["b1", "b3"],
                                "missing": ["b2", "b4"],
                            },
                        },
                        {
                            "name": "empty_manifests_returns_empty_buckets",
                            "args": [[], {"orphan": "abc123"}],
                            "expected": {"valid": [], "corrupted": [], "missing": []},
                        },
                        {
                            "name": "all_valid_with_mixed_case_and_padding",
                            "args": [
                                [
                                    {"id": "db-02", "sha256": "  FeDcBa09\n"},
                                    {"id": "db-01", "sha256": "0123abcd"},
                                ],
                                {
                                    "db-02": "fedcba09",
                                    "db-01": "0123ABCD  ",
                                },
                            ],
                            "expected": {
                                "valid": ["db-01", "db-02"],
                                "corrupted": [],
                                "missing": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(M log M)", "space": "O(M)"},
                    "hint_ladder": [
                        "Iterate through `manifests` (not `storage_files`) so untracked files in storage are automatically ignored.",
                        "Check for `None`/`null` or empty trimmed string first to classify `missing`, then compare `.strip().lower()` digests for `valid` vs `corrupted`.",
                        "Sort all three lists alphabetically before returning.",
                    ],
                    "hint_ladder_zh": [
                        "遍历 `manifests`（而非 `storage_files`），即可自然忽略存储中的未追踪文件。",
                        "先判断缺失、`None`/`null` 或去空格后为空串归入 `missing`，再比较 `.strip().lower()` 区分 `valid` 与 `corrupted`。",
                        "返回前将三个结果列表分别升序排序。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: GFS Daily & Monthly Snapshot Retention Cleaner",
                    "title_zh": "Part 2：每日与每月混合留存策略（GFS）清理器",
                    "prompt_markdown_en": """### Problem Statement
To control object storage costs while preserving long-term audit history, your retention job implements a Grandfather-Father-Son (GFS) policy combining daily and monthly retention.

Write `find_expired_snapshots(snapshots, keep_daily, keep_monthly)` (JS/TS: `findExpiredSnapshots(snapshots, keepDaily, keepMonthly)`):
- `snapshots`: list of snapshot objects, each `{"id": str, "date": "YYYY-MM-DD", "created_ts": int}`.
- `keep_daily`: non-negative integer — keep the **latest `keep_daily` snapshots overall**.
- `keep_monthly`: non-negative integer — find all distinct `"YYYY-MM"` months present in `snapshots`, take the **most recent `keep_monthly` distinct months**, and for each of those months keep the **single latest snapshot** in that month.

Rules:
1. "Latest" means highest `created_ts` (breaking any exact timestamp tie by lexicographically largest `id`).
2. A snapshot is **kept** if it satisfies the daily rule **OR** the monthly rule (union of both kept sets—overlapping snapshots simply satisfy both without pulling extra replacements).
3. Return a **sorted** list of snapshot `id`s that are **NOT kept** (i.e., eligible for deletion).

### Constraints & Notes
- `snapshots` may be given in any order, and there may be gap months with no snapshots.
- If `keep_daily == 0` and `keep_monthly == 0`, all snapshot IDs are returned (sorted).
- If `snapshots` is empty, return `[]`.

### Example
```text
snapshots = [
  {"id": "s1", "date": "2025-01-15", "created_ts": 100},
  {"id": "s2", "date": "2025-01-31", "created_ts": 200},
  {"id": "s3", "date": "2025-02-10", "created_ts": 300},
  {"id": "s4", "date": "2025-02-28", "created_ts": 400},
  {"id": "s5", "date": "2025-03-01", "created_ts": 500},
  {"id": "s6", "date": "2025-03-02", "created_ts": 600}
]
keep_daily = 2, keep_monthly = 2

Kept:
- Latest 2 overall: s6, s5
- Most recent 2 distinct months (2025-03, 2025-02) -> latest per month: s6, s4
- Union kept: {s4, s5, s6}

Output (eligible for deletion, sorted):
["s1", "s2", "s3"]
```""",
                    "prompt_markdown_zh": """### 题目要求
为了在控制存储成本的同时保留长期历史审计快照，清理任务需要执行按日与按月结合的留存策略（GFS）。

实现 `find_expired_snapshots(snapshots, keep_daily, keep_monthly)`（JS/TS 为 `findExpiredSnapshots(snapshots, keepDaily, keepMonthly)`）：
- `snapshots`：快照列表，每项为 `{"id": str, "date": "YYYY-MM-DD", "created_ts": int}`。
- `keep_daily`：非负整数，保留**全局最新的 `keep_daily` 个快照**。
- `keep_monthly`：非负整数，统计 `snapshots` 中所有去重后的 `"YYYY-MM"` 月份，取**最近的 `keep_monthly` 个月份**，并在每个月份中保留**最新的 1 个快照**。

规则说明：
1. “最新”定义为 `created_ts` 最大（若 `created_ts` 相同，则按 `id` 字典序较大者胜出）。
2. 满足每日留存**或**每月留存的快照均予以**保留**（取二者并集；若某快照同时命中两条规则，直接计入并集，无需额外顺延补位）。
3. 返回所有**未被保留**（可删除）的快照 `id`，按**字母升序排列**。

### 约束与说明
- `snapshots` 输入顺序任意，且月份之间可能存在间隔。
- 若 `keep_daily == 0` 且 `keep_monthly == 0`，返回全部快照 ID（升序）。
- 若 `snapshots` 为空，返回 `[]`。

### 示例
```text
snapshots = [
  {"id": "s1", "date": "2025-01-15", "created_ts": 100},
  {"id": "s2", "date": "2025-01-31", "created_ts": 200},
  {"id": "s3", "date": "2025-02-10", "created_ts": 300},
  {"id": "s4", "date": "2025-02-28", "created_ts": 400},
  {"id": "s5", "date": "2025-03-01", "created_ts": 500},
  {"id": "s6", "date": "2025-03-02", "created_ts": 600}
]
keep_daily = 2, keep_monthly = 2

保留集合：
- 全局最新 2 个：s6, s5
- 最近 2 个月份（2025-03, 2025-02）各最新 1 个：s6, s4
- 并集保留：{s4, s5, s6}

输出（可删除 ID 升序）:
["s1", "s2", "s3"]
```""",
                    "glossary_en": {
                        "GFS retention": "Grandfather-Father-Son backup rotation keeping dense recent snapshots plus sparse historical snapshots (e.g., monthly).",
                        "distinct month": "A unique `YYYY-MM` calendar month represented by at least one snapshot.",
                        "union of retention rules": "Keeping any snapshot protected by at least one active rule; deletion applies strictly to the complement.",
                    },
                    "glossary_zh": {
                        "GFS 留存策略": "祖父-父亲-儿子分级备份留存方案，兼顾近期高密度快照与远期稀疏归档（如按月留存）。",
                        "去重月份": "至少包含一条快照记录的唯一 `YYYY-MM` 月份。",
                        "留存规则并集": "只要命中任一留存规则即受保护，仅对补集执行清理。",
                    },
                    "reading_traps": [
                        "Return the snapshots to **DELETE** (the complement of the kept set), NOT the snapshots to keep",
                        "Do not replace overlapping snapshots: if the latest snapshot of the current month is already kept by `keep_daily`, it still satisfies that month's slot",
                        "Extract `YYYY-MM` via `date[:7]` and pick the most recent `keep_monthly` DISTINCT months present in the dataset (even across year boundaries or gap months)",
                    ],
                    "entry_function": {
                        "python": "find_expired_snapshots",
                        "javascript": "findExpiredSnapshots",
                        "typescript": "findExpiredSnapshots",
                    },
                    "starter_code": {
                        "python": """def find_expired_snapshots(
    snapshots: list[dict], keep_daily: int, keep_monthly: int
) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function findExpiredSnapshots(snapshots, keepDaily, keepMonthly) {
  // Write your solution here
}
""",
                        "typescript": """function findExpiredSnapshots(
  snapshots: { id: string; date: string; created_ts: number }[],
  keepDaily: number,
  keepMonthly: number
): string[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_expired_snapshots(
    snapshots: list[dict], keep_daily: int, keep_monthly: int
) -> list[str]:
    if not snapshots:
        return []

    ordered = sorted(
        snapshots,
        key=lambda s: (s["created_ts"], s["id"]),
        reverse=True,
    )

    kept: set[str] = set()
    if keep_daily > 0:
        for snap in ordered[:keep_daily]:
            kept.add(snap["id"])

    if keep_monthly > 0:
        latest_by_month: dict[str, dict] = {}
        for snap in ordered:
            month = snap["date"][:7]
            if month not in latest_by_month:
                latest_by_month[month] = snap
        recent_months = sorted(latest_by_month.keys(), reverse=True)[:keep_monthly]
        for month in recent_months:
            kept.add(latest_by_month[month]["id"])

    return sorted(snap["id"] for snap in snapshots if snap["id"] not in kept)
""",
                        "javascript": """function findExpiredSnapshots(snapshots, keepDaily, keepMonthly) {
  if (!snapshots || snapshots.length === 0) return [];

  const ordered = snapshots.slice().sort((a, b) => {
    if (b.created_ts !== a.created_ts) return b.created_ts - a.created_ts;
    return a.id < b.id ? 1 : a.id > b.id ? -1 : 0;
  });

  const kept = new Set();
  if (keepDaily > 0) {
    for (const snap of ordered.slice(0, keepDaily)) {
      kept.add(snap.id);
    }
  }

  if (keepMonthly > 0) {
    const latestByMonth = new Map();
    for (const snap of ordered) {
      const month = snap.date.slice(0, 7);
      if (!latestByMonth.has(month)) {
        latestByMonth.set(month, snap);
      }
    }
    const recentMonths = Array.from(latestByMonth.keys())
      .sort((a, b) => (a < b ? 1 : a > b ? -1 : 0))
      .slice(0, keepMonthly);
    for (const month of recentMonths) {
      kept.add(latestByMonth.get(month).id);
    }
  }

  return snapshots
    .map((s) => s.id)
    .filter((id) => !kept.has(id))
    .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
}
""",
                        "typescript": """function findExpiredSnapshots(
  snapshots: { id: string; date: string; created_ts: number }[],
  keepDaily: number,
  keepMonthly: number
): string[] {
  if (!snapshots || snapshots.length === 0) return [];

  const ordered = snapshots.slice().sort((a, b) => {
    if (b.created_ts !== a.created_ts) return b.created_ts - a.created_ts;
    return a.id < b.id ? 1 : a.id > b.id ? -1 : 0;
  });

  const kept = new Set<string>();
  if (keepDaily > 0) {
    for (const snap of ordered.slice(0, keepDaily)) {
      kept.add(snap.id);
    }
  }

  if (keepMonthly > 0) {
    const latestByMonth = new Map<string, { id: string; date: string; created_ts: number }>();
    for (const snap of ordered) {
      const month = snap.date.slice(0, 7);
      if (!latestByMonth.has(month)) {
        latestByMonth.set(month, snap);
      }
    }
    const recentMonths = Array.from(latestByMonth.keys())
      .sort((a, b) => (a < b ? 1 : a > b ? -1 : 0))
      .slice(0, keepMonthly);
    for (const month of recentMonths) {
      const chosen = latestByMonth.get(month);
      if (chosen) kept.add(chosen.id);
    }
  }

  return snapshots
    .map((s) => s.id)
    .filter((id) => !kept.has(id))
    .sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "daily_and_monthly_overlap_two_months",
                            "args": [
                                [
                                    {"id": "s1", "date": "2025-01-15", "created_ts": 100},
                                    {"id": "s2", "date": "2025-01-31", "created_ts": 200},
                                    {"id": "s3", "date": "2025-02-10", "created_ts": 300},
                                    {"id": "s4", "date": "2025-02-28", "created_ts": 400},
                                    {"id": "s5", "date": "2025-03-01", "created_ts": 500},
                                    {"id": "s6", "date": "2025-03-02", "created_ts": 600},
                                ],
                                2,
                                2,
                            ],
                            "expected": ["s1", "s2", "s3"],
                        },
                        {
                            "name": "keep_one_daily_and_three_monthly",
                            "args": [
                                [
                                    {"id": "s1", "date": "2025-01-15", "created_ts": 100},
                                    {"id": "s2", "date": "2025-01-31", "created_ts": 200},
                                    {"id": "s3", "date": "2025-02-10", "created_ts": 300},
                                    {"id": "s4", "date": "2025-02-28", "created_ts": 400},
                                    {"id": "s5", "date": "2025-03-01", "created_ts": 500},
                                    {"id": "s6", "date": "2025-03-02", "created_ts": 600},
                                ],
                                1,
                                3,
                            ],
                            "expected": ["s1", "s3", "s5"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "unsorted_gap_months_and_same_day_snapshots",
                            "args": [
                                [
                                    {"id": "c", "date": "2025-01-05", "created_ts": 100},
                                    {"id": "e", "date": "2025-04-02", "created_ts": 250},
                                    {"id": "d", "date": "2024-11-20", "created_ts": 50},
                                    {"id": "a", "date": "2025-04-01", "created_ts": 200},
                                    {"id": "b", "date": "2025-01-05", "created_ts": 150},
                                ],
                                2,
                                2,
                            ],
                            "expected": ["c", "d"],
                        },
                        {
                            "name": "zero_retention_deletes_all_sorted",
                            "args": [
                                [
                                    {"id": "snap-b", "date": "2025-02-01", "created_ts": 200},
                                    {"id": "snap-a", "date": "2025-01-01", "created_ts": 100},
                                ],
                                0,
                                0,
                            ],
                            "expected": ["snap-a", "snap-b"],
                        },
                        {
                            "name": "keep_daily_exceeds_count_deletes_none",
                            "args": [
                                [
                                    {"id": "x", "date": "2025-05-01", "created_ts": 10},
                                    {"id": "y", "date": "2025-05-02", "created_ts": 20},
                                ],
                                5,
                                1,
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Sort a copy of `snapshots` by `(created_ts, id)` descending so the newest snapshot always comes first.",
                        "Add the first `keep_daily` snapshot IDs to a `kept` set, and record the first snapshot seen per `date[:7]` month in a map.",
                        "Sort the distinct month keys descending, take the first `keep_monthly` months to add their winners to `kept`, then return all remaining IDs sorted ascending.",
                    ],
                    "hint_ladder_zh": [
                        "将 `snapshots` 拷贝并按 `(created_ts, id)` 降序排序，保证最新快照排在最前。",
                        "先取前 `keep_daily` 个加入 `kept` 集合；同时遍历有序列表记录每个 `date[:7]` 月份首次出现（即最新）的快照。",
                        "将去重月份键降序排列，取前 `keep_monthly` 个月份的胜出快照加入 `kept`，最后返回补集 ID 的升序列表。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Disk Watermark Protection & Unpinned Pruning",
                    "title_zh": "Part 3：磁盘水位保护与未锁定快照紧急清理",
                    "prompt_markdown_en": """### Problem Statement
When a backup volume's disk usage spikes above its high-watermark threshold, an emergency cleanup job must free space by deleting the **oldest unpinned** snapshots while preserving compliance-pinned snapshots.

Write `reclaim_disk_space(snapshots, capacity_gb, target_used_gb)` (JS/TS: `reclaimDiskSpace(snapshots, capacityGb, targetUsedGb)`):
- `snapshots`: list of snapshot dicts, each `{"id": str, "size_gb": int, "created_ts": int, "pinned": bool}` (`size_gb > 0`).
- `capacity_gb`: total disk capacity in GB (`>= 0`).
- `target_used_gb`: desired maximum used disk space in GB (`>= 0`).

Rules:
1. Effective max allowed usage is `limit = min(capacity_gb, target_used_gb)` (usage may never exceed disk capacity even if `target_used_gb > capacity_gb`).
2. Compute `total_used` as the sum of `size_gb` across all snapshots.
3. If `total_used <= limit`, no deletions are needed—return `[]`.
4. Otherwise, collect all **unpinned** snapshots (`pinned == False`) and sort them **oldest first**: `created_ts` ascending, breaking ties by `id` ascending.
5. Delete unpinned snapshots one by one in that order, subtracting each deleted snapshot's `size_gb` from `total_used`, and **stop immediately** once `total_used <= limit`.
6. If `total_used <= limit` is achieved, return the deleted snapshot IDs **sorted alphabetically**.
7. If `total_used > limit` even after deleting every unpinned snapshot, return `None` (JS/TS: `null`).

### Constraints & Notes
- Pinned snapshots (`pinned == True`) can **never** be deleted.
- Do not mutate input objects or lists.

### Example
```text
snapshots = [
  {"id": "s1", "size_gb": 30, "created_ts": 100, "pinned": True},
  {"id": "s2", "size_gb": 25, "created_ts": 200, "pinned": False},
  {"id": "s3", "size_gb": 20, "created_ts": 300, "pinned": False},
  {"id": "s4", "size_gb": 15, "created_ts": 400, "pinned": False}
]
capacity_gb = 100
target_used_gb = 50

Total = 90 GB -> delete s2 (65 GB) -> delete s3 (45 GB <= 50 GB, stop!)
Output: ["s2", "s3"]
```""",
                    "prompt_markdown_zh": """### 题目要求
当备份磁盘占用突破高水位告警阈值时，紧急清理任务必须通过删除**最旧的未锁定快照**来释放空间，同时严格保护已锁定（`pinned`）的合规快照。

实现 `reclaim_disk_space(snapshots, capacity_gb, target_used_gb)`（JS/TS 为 `reclaimDiskSpace(snapshots, capacityGb, targetUsedGb)`）：
- `snapshots`：快照列表，每项为 `{"id": str, "size_gb": int, "created_ts": int, "pinned": bool}`（`size_gb > 0`）。
- `capacity_gb`：磁盘总容量（GB，`>= 0`）。
- `target_used_gb`：期望的目标最大占用（GB，`>= 0`）。

规则说明：
1. 实际允许的最大占用上限为 `limit = min(capacity_gb, target_used_gb)`（即使 `target_used_gb > capacity_gb`，也不能超过磁盘容量）。
2. 计算所有快照的当前总占用 `total_used = sum(size_gb)`。
3. 若 `total_used <= limit`，无需删除任何快照，直接返回 `[]`。
4. 否则筛选出所有**未锁定**（`pinned == False`）的快照，按**最旧优先**排序：`created_ts` 升序，若相同则按 `id` 升序。
5. 按该顺序逐个删除未锁定快照并扣减 `total_used`，一旦满足 `total_used <= limit` 立即停止。
6. 若成功降至上限及以下，返回被删除快照 ID 的**字母升序列表**。
7. 若删除全部未锁定快照后仍满足 `total_used > limit`，返回 `None`（JS/TS 为 `null`）。

### 约束与说明
- 已锁定快照（`pinned == True`）**绝不允许**被删除。
- 不应原地修改输入列表或对象。

### 示例
```text
snapshots = [
  {"id": "s1", "size_gb": 30, "created_ts": 100, "pinned": True},
  {"id": "s2", "size_gb": 25, "created_ts": 200, "pinned": False},
  {"id": "s3", "size_gb": 20, "created_ts": 300, "pinned": False},
  {"id": "s4", "size_gb": 15, "created_ts": 400, "pinned": False}
]
capacity_gb = 100
target_used_gb = 50

当前总计 90 GB -> 删除 s2（剩 65 GB）-> 删除 s3（剩 45 GB <= 50 GB，停止！）
输出: ["s2", "s3"]
```""",
                    "glossary_en": {
                        "high watermark": "A storage usage threshold that triggers automated eviction or cleanup to prevent disk-full outages.",
                        "pinned snapshot": "A legally or operationally locked backup exempt from automated pruning.",
                        "quota reclamation": "Iteratively removing oldest eligible archives until disk consumption drops back to or below the target cap.",
                    },
                    "glossary_zh": {
                        "高水位阈值": "触发自动清理或告警的磁盘使用上限，用于避免磁盘写满引发业务中断。",
                        "锁定快照（Pinned）": "因合规或重要节点保护而禁止被自动清理脚本删除的备份。",
                        "配额回收": "按从旧到新顺序删除可清理归档，直至总占用回落至目标上限以内。",
                    },
                    "reading_traps": [
                        "Stop deleting immediately as soon as `total_used <= limit`—do NOT keep deleting newer unpinned snapshots",
                        "Effective limit is `min(capacity_gb, target_used_gb)`, and if total still exceeds `limit` after deleting all unpinned snapshots return `None`/`null` (not `[]`!)",
                        "Sort deletion candidates by `(created_ts asc, id asc)` while pruning, then sort the final deleted ID list alphabetically before returning",
                    ],
                    "entry_function": {
                        "python": "reclaim_disk_space",
                        "javascript": "reclaimDiskSpace",
                        "typescript": "reclaimDiskSpace",
                    },
                    "starter_code": {
                        "python": """def reclaim_disk_space(
    snapshots: list[dict], capacity_gb: int, target_used_gb: int
) -> list[str] | None:
    # Write your solution here
    pass
""",
                        "javascript": """function reclaimDiskSpace(snapshots, capacityGb, targetUsedGb) {
  // Write your solution here
}
""",
                        "typescript": """function reclaimDiskSpace(
  snapshots: { id: string; size_gb: number; created_ts: number; pinned: boolean }[],
  capacityGb: number,
  targetUsedGb: number
): string[] | null {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def reclaim_disk_space(
    snapshots: list[dict], capacity_gb: int, target_used_gb: int
) -> list[str] | None:
    limit = min(capacity_gb, target_used_gb)
    total_used = sum(s["size_gb"] for s in snapshots)
    if total_used <= limit:
        return []

    unpinned = sorted(
        (s for s in snapshots if not s.get("pinned", False)),
        key=lambda s: (s["created_ts"], s["id"]),
    )
    deleted: list[str] = []
    for snap in unpinned:
        total_used -= snap["size_gb"]
        deleted.append(snap["id"])
        if total_used <= limit:
            deleted.sort()
            return deleted
    return None
""",
                        "javascript": """function reclaimDiskSpace(snapshots, capacityGb, targetUsedGb) {
  const limit = Math.min(capacityGb, targetUsedGb);
  let totalUsed = 0;
  for (const s of snapshots) {
    totalUsed += s.size_gb;
  }
  if (totalUsed <= limit) return [];

  const unpinned = snapshots
    .filter((s) => !s.pinned)
    .sort((a, b) => {
      if (a.created_ts !== b.created_ts) return a.created_ts - b.created_ts;
      return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
    });

  const deleted = [];
  for (const snap of unpinned) {
    totalUsed -= snap.size_gb;
    deleted.push(snap.id);
    if (totalUsed <= limit) {
      deleted.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
      return deleted;
    }
  }
  return null;
}
""",
                        "typescript": """function reclaimDiskSpace(
  snapshots: { id: string; size_gb: number; created_ts: number; pinned: boolean }[],
  capacityGb: number,
  targetUsedGb: number
): string[] | null {
  const limit = Math.min(capacityGb, targetUsedGb);
  let totalUsed = 0;
  for (const s of snapshots) {
    totalUsed += s.size_gb;
  }
  if (totalUsed <= limit) return [];

  const unpinned = snapshots
    .filter((s) => !s.pinned)
    .sort((a, b) => {
      if (a.created_ts !== b.created_ts) return a.created_ts - b.created_ts;
      return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
    });

  const deleted: string[] = [];
  for (const snap of unpinned) {
    totalUsed -= snap.size_gb;
    deleted.push(snap.id);
    if (totalUsed <= limit) {
      deleted.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
      return deleted;
    }
  }
  return null;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "skip_pinned_and_stop_once_under_target",
                            "args": [
                                [
                                    {"id": "s1", "size_gb": 30, "created_ts": 100, "pinned": True},
                                    {"id": "s2", "size_gb": 25, "created_ts": 200, "pinned": False},
                                    {"id": "s3", "size_gb": 20, "created_ts": 300, "pinned": False},
                                    {"id": "s4", "size_gb": 15, "created_ts": 400, "pinned": False},
                                ],
                                100,
                                50,
                            ],
                            "expected": ["s2", "s3"],
                        },
                        {
                            "name": "impossible_due_to_pinned_returns_null",
                            "args": [
                                [
                                    {"id": "p1", "size_gb": 60, "created_ts": 100, "pinned": True},
                                    {"id": "u1", "size_gb": 20, "created_ts": 200, "pinned": False},
                                ],
                                100,
                                50,
                            ],
                            "expected": None,
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "already_at_exact_target_deletes_none",
                            "args": [
                                [
                                    {"id": "s1", "size_gb": 40, "created_ts": 100, "pinned": False},
                                ],
                                100,
                                40,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "target_capped_by_capacity_and_timestamp_tie_break",
                            "args": [
                                [
                                    {"id": "b", "size_gb": 40, "created_ts": 100, "pinned": False},
                                    {"id": "a", "size_gb": 40, "created_ts": 100, "pinned": False},
                                    {"id": "c", "size_gb": 40, "created_ts": 200, "pinned": False},
                                ],
                                100,
                                110,
                            ],
                            "expected": ["a"],
                        },
                        {
                            "name": "delete_all_unpinned_reaches_exact_limit_sorted_output",
                            "args": [
                                [
                                    {"id": "z-old", "size_gb": 25, "created_ts": 100, "pinned": False},
                                    {"id": "m-pin", "size_gb": 30, "created_ts": 200, "pinned": True},
                                    {"id": "a-new", "size_gb": 10, "created_ts": 300, "pinned": False},
                                ],
                                100,
                                30,
                            ],
                            "expected": ["a-new", "z-old"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Compute `limit = min(capacity_gb, target_used_gb)` and `total_used = sum(size_gb)`; return `[]` immediately if `total_used <= limit`.",
                        "Filter snapshots where `pinned` is `False` and sort them by `(created_ts, id)` ascending.",
                        "Iterate and subtract `size_gb` until `total_used <= limit`, returning the sorted deleted IDs; if the loop finishes without reaching `limit`, return `None`/`null`.",
                    ],
                    "hint_ladder_zh": [
                        "先计算 `limit = min(capacity_gb, target_used_gb)` 与总占用 `total_used`，若已满足 `total_used <= limit` 直接返回 `[]`。",
                        "筛选出未锁定快照并按 `(created_ts, id)` 升序排序。",
                        "依次删除并扣减空间，一旦 `total_used <= limit` 立刻将已删 ID 升序返回；遍历结束仍超限则返回 `None`/`null`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # DEVOPS JUNIOR 4: TLS Certificate Expiry Scanner, DNS Audit & Renewal Scheduler
    # =========================================================================
    {
        "slug": "devops-ssl-dns-audit-junior",
        "title": "TLS Certificate Expiry Scanner, DNS Audit & Renewal Scheduler",
        "domain": "devops",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "TLS Certificate Expiry Scanner, DNS Audit & Renewal Scheduler",
            "title_zh": "TLS 证书过期巡检、DNS 记录核对与批量续签调度",
            "domain": "devops",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build an edge TLS & DNS reliability toolkit: classify domain certificates by expiration urgency, audit live DNS records against desired manifests, and schedule prioritized ACME renewal batches for domains with valid DNS ownership.",
            "summary_zh": "实现边界 TLS 与 DNS 稳定性巡检工具：按剩余有效期对域名证书分级预警，核对线上 DNS 记录与期望清单的偏差，并为通过 DNS 校验的临期证书编排优先级续签批次。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "How HTTPS/TLS Certificates Work & Automated ACME Renewal",
                    "topic_zh": "HTTPS/TLS 证书原理与 Let's Encrypt ACME 自动续签",
                    "prompt_en": "Explain how an HTTPS/TLS certificate proves a server's identity to a browser and enables encrypted traffic. Then explain how Let's Encrypt ACME automated renewal prevents certificate-expiry outages.",
                    "prompt_zh": "请解释 HTTPS/TLS 证书是如何向浏览器证明服务器身份并建立加密通信的，并说明 Let's Encrypt ACME 自动续签机制如何避免线上证书过期事故。",
                    "key_points": [
                        "During the TLS handshake, the server presents an X.509 certificate binding its domain name and public key, signed by a trusted Certificate Authority (CA) chain (root -> intermediate -> leaf)",
                        "The client verifies the CA signature chain, hostname match (SAN), and validity dates, proves the server owns the matching private key, and negotiates symmetric session keys for fast encrypted traffic",
                        "Let's Encrypt issues short-lived 90-day certificates via ACME (Certbot / cert-manager), automating domain validation via HTTP-01 (`/.well-known/acme-challenge/`) or DNS-01 (`_acme-challenge` TXT record)",
                        "Automated renewal typically runs daily and renews ~30 days before expiry, followed by a graceful web server reload (`nginx -s reload`) plus external expiry monitoring as a safety net",
                    ],
                    "follow_ups": [
                        "When do you need to use an ACME `DNS-01` challenge instead of `HTTP-01`?",
                        "What goes wrong if Certbot renews the certificate files on disk, yet users still see the old expired certificate in their browser?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Common DNS Record Types (A, AAAA, CNAME, TXT) & TTL Cutovers",
                    "topic_zh": "常见 DNS 记录类型（A/AAAA/CNAME/TXT）与 TTL 切换策略",
                    "prompt_en": "Briefly explain the purpose of `A`, `AAAA`, `CNAME`, and `TXT` DNS records. If you are migrating a production domain to a new load balancer IP this weekend, how does DNS `TTL` affect cutover speed and rollback safety?",
                    "prompt_zh": "请简要说明 `A`、`AAAA`、`CNAME` 和 `TXT` 四种 DNS 记录的作用。如果本周末需要将生产域名切换到新的负载均衡器 IP，DNS `TTL` 会如何影响切换速度与回滚安全性？",
                    "key_points": [
                        "`A` maps a hostname to an IPv4 address; `AAAA` maps to an IPv6 address; `CNAME` aliases one hostname to another canonical name; `TXT` stores text metadata (SPF/DKIM email auth, domain verification, ACME DNS-01 tokens)",
                        "TTL (Time To Live) instructs recursive DNS resolvers how many seconds they may cache an answer before re-querying the authoritative nameserver",
                        "Migration playbook: lower TTL (e.g., from 3600s down to 60s) at least one old-TTL period BEFORE the cutover so cached records expire cleanly, keep both old and new backends live during transition, switch the record, and restore a higher TTL after validation",
                        "A low TTL makes both forward cutover and emergency rollback converge quickly, whereas leaving TTL high (e.g. 24h) strands clients on the old IP long after a rollback",
                    ],
                    "follow_ups": [
                        "Why does the DNS specification forbid placing a standard `CNAME` record at the zone apex (e.g. `example.com`), and how do modern DNS providers work around it?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: TLS Certificate Expiry Urgency Scanner",
                    "title_zh": "Part 1：TLS 证书过期紧急程度巡检分类",
                    "prompt_markdown_en": """### Background
Your certificate monitoring cron scans all production domains daily and buckets each certificate by remaining lifetime so alerts route to the right on-call severity channel.

### Problem Statement
Write `scan_cert_expiry(certificates, now_day)` (JS/TS: `scanCertExpiry(certificates, nowDay)`):
- `certificates`: list of certificate objects, each `{"domain": str, "expires_day": int}`.
- `now_day`: current day number (integer).

For each certificate, compute `days_left = expires_day - now_day` and place `domain` into one of four buckets:
- `"expired"`: `days_left <= 0`
- `"critical"`: `1 <= days_left <= 7`
- `"warning"`: `8 <= days_left <= 30`
- `"healthy"`: `days_left > 30`

Return `{"expired": [...], "critical": [...], "warning": [...], "healthy": [...]}` where every bucket key is always present and each list is sorted alphabetically.

### Constraints & Notes
- Each `domain` appears at most once in `certificates`.
- If `certificates` is empty, return all four keys mapped to `[]`.

### Example
```text
certificates = [
  {"domain": "api.example.com", "expires_day": 100},
  {"domain": "old.example.com", "expires_day": 95},
  {"domain": "pay.example.com", "expires_day": 107},
  {"domain": "shop.example.com", "expires_day": 108},
  {"domain": "www.example.com", "expires_day": 131}
]
now_day = 100

Output:
{
  "expired": ["api.example.com", "old.example.com"],
  "critical": ["pay.example.com"],
  "warning": ["shop.example.com"],
  "healthy": ["www.example.com"]
}
```""",
                    "prompt_markdown_zh": """### 背景
证书巡检定时任务每天扫描所有生产域名的证书有效期，并根据剩余天数分级告警，确保值班团队及时续签。

### 题目要求
实现 `scan_cert_expiry(certificates, now_day)`（JS/TS 为 `scanCertExpiry(certificates, nowDay)`）：
- `certificates`：证书列表，每项为 `{"domain": str, "expires_day": int}`。
- `now_day`：当前日期编号（整数）。

对每个证书计算 `days_left = expires_day - now_day`，并按以下规则将 `domain` 归入四个分组之一：
- `"expired"`：`days_left <= 0`
- `"critical"`：`1 <= days_left <= 7`
- `"warning"`：`8 <= days_left <= 30`
- `"healthy"`：`days_left > 30`

返回 `{"expired": [...], "critical": [...], "warning": [...], "healthy": [...]}`，四个键必须始终存在，且每个列表均按字母升序排列。

### 约束与说明
- `certificates` 中的 `domain` 互不重复。
- 若 `certificates` 为空，四个键均映射为空列表 `[]`。

### 示例
```text
certificates = [
  {"domain": "api.example.com", "expires_day": 100},
  {"domain": "old.example.com", "expires_day": 95},
  {"domain": "pay.example.com", "expires_day": 107},
  {"domain": "shop.example.com", "expires_day": 108},
  {"domain": "www.example.com", "expires_day": 131}
]
now_day = 100

输出:
{
  "expired": ["api.example.com", "old.example.com"],
  "critical": ["pay.example.com"],
  "warning": ["shop.example.com"],
  "healthy": ["www.example.com"]
}
```""",
                    "glossary_en": {
                        "days_left": "Remaining certificate validity computed as `expires_day - now_day`.",
                        "severity bucket": "Alert tier (`expired`, `critical`, `warning`, `healthy`) determining escalation urgency.",
                        "certificate expiry outage": "Production downtime caused when browsers and API clients reject an expired TLS certificate.",
                    },
                    "glossary_zh": {
                        "剩余有效天数（days_left）": "通过 `expires_day - now_day` 计算得到的证书剩余有效期。",
                        "告警分级桶": "按紧迫程度划分的告警级别（`expired`、`critical`、`warning`、`healthy`）。",
                        "证书过期故障": "TLS 证书过期后导致浏览器与客户端拒绝建立 HTTPS 连接的线上中断。",
                    },
                    "reading_traps": [
                        "Boundary precision: `days_left == 0` is `expired`, `7` is `critical`, `8` and `30` are `warning`, and `31` is `healthy`",
                        "Always include all four keys in the output object even when some buckets are empty",
                        "Sort the domain names alphabetically inside every bucket",
                    ],
                    "entry_function": {
                        "python": "scan_cert_expiry",
                        "javascript": "scanCertExpiry",
                        "typescript": "scanCertExpiry",
                    },
                    "starter_code": {
                        "python": """def scan_cert_expiry(
    certificates: list[dict], now_day: int
) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function scanCertExpiry(certificates, nowDay) {
  // Write your solution here
}
""",
                        "typescript": """function scanCertExpiry(
  certificates: { domain: string; expires_day: number }[],
  nowDay: number
): { expired: string[]; critical: string[]; warning: string[]; healthy: string[] } {
  return { expired: [], critical: [], warning: [], healthy: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def scan_cert_expiry(
    certificates: list[dict], now_day: int
) -> dict[str, list[str]]:
    buckets: dict[str, list[str]] = {
        "expired": [],
        "critical": [],
        "warning": [],
        "healthy": [],
    }
    for cert in certificates:
        domain = cert["domain"]
        days_left = cert["expires_day"] - now_day
        if days_left <= 0:
            buckets["expired"].append(domain)
        elif days_left <= 7:
            buckets["critical"].append(domain)
        elif days_left <= 30:
            buckets["warning"].append(domain)
        else:
            buckets["healthy"].append(domain)

    for key in buckets:
        buckets[key].sort()
    return buckets
""",
                        "javascript": """function scanCertExpiry(certificates, nowDay) {
  const buckets = { expired: [], critical: [], warning: [], healthy: [] };
  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft <= 0) buckets.expired.push(cert.domain);
    else if (daysLeft <= 7) buckets.critical.push(cert.domain);
    else if (daysLeft <= 30) buckets.warning.push(cert.domain);
    else buckets.healthy.push(cert.domain);
  }
  const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
  buckets.expired.sort(cmp);
  buckets.critical.sort(cmp);
  buckets.warning.sort(cmp);
  buckets.healthy.sort(cmp);
  return buckets;
}
""",
                        "typescript": """function scanCertExpiry(
  certificates: { domain: string; expires_day: number }[],
  nowDay: number
): { expired: string[]; critical: string[]; warning: string[]; healthy: string[] } {
  const buckets: {
    expired: string[];
    critical: string[];
    warning: string[];
    healthy: string[];
  } = { expired: [], critical: [], warning: [], healthy: [] };

  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft <= 0) buckets.expired.push(cert.domain);
    else if (daysLeft <= 7) buckets.critical.push(cert.domain);
    else if (daysLeft <= 30) buckets.warning.push(cert.domain);
    else buckets.healthy.push(cert.domain);
  }

  const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);
  buckets.expired.sort(cmp);
  buckets.critical.sort(cmp);
  buckets.warning.sort(cmp);
  buckets.healthy.sort(cmp);
  return buckets;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "all_four_buckets_with_exact_thresholds",
                            "args": [
                                [
                                    {"domain": "api.example.com", "expires_day": 100},
                                    {"domain": "old.example.com", "expires_day": 95},
                                    {"domain": "pay.example.com", "expires_day": 107},
                                    {"domain": "shop.example.com", "expires_day": 108},
                                    {"domain": "www.example.com", "expires_day": 131},
                                ],
                                100,
                            ],
                            "expected": {
                                "expired": ["api.example.com", "old.example.com"],
                                "critical": ["pay.example.com"],
                                "warning": ["shop.example.com"],
                                "healthy": ["www.example.com"],
                            },
                        },
                        {
                            "name": "boundary_1_and_30_days_left",
                            "args": [
                                [
                                    {"domain": "b.io", "expires_day": 51},
                                    {"domain": "a.io", "expires_day": 80},
                                    {"domain": "c.io", "expires_day": 81},
                                ],
                                50,
                            ],
                            "expected": {
                                "expired": [],
                                "critical": ["b.io"],
                                "warning": ["a.io"],
                                "healthy": ["c.io"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_certificates_list",
                            "args": [[], 200],
                            "expected": {
                                "expired": [],
                                "critical": [],
                                "warning": [],
                                "healthy": [],
                            },
                        },
                        {
                            "name": "multiple_items_per_bucket_sorted_alphabetically",
                            "args": [
                                [
                                    {"domain": "z.dev", "expires_day": 10},
                                    {"domain": "a.dev", "expires_day": 0},
                                    {"domain": "m.dev", "expires_day": 11},
                                    {"domain": "b.dev", "expires_day": 17},
                                    {"domain": "y.dev", "expires_day": 25},
                                    {"domain": "c.dev", "expires_day": 40},
                                    {"domain": "x.dev", "expires_day": 99},
                                    {"domain": "d.dev", "expires_day": 41},
                                ],
                                10,
                            ],
                            "expected": {
                                "expired": ["a.dev", "z.dev"],
                                "critical": ["b.dev", "m.dev"],
                                "warning": ["c.dev", "y.dev"],
                                "healthy": ["d.dev", "x.dev"],
                            },
                        },
                        {
                            "name": "all_expired_far_in_past",
                            "args": [
                                [
                                    {"domain": "s2.net", "expires_day": 1},
                                    {"domain": "s1.net", "expires_day": 5},
                                ],
                                1000,
                            ],
                            "expected": {
                                "expired": ["s1.net", "s2.net"],
                                "critical": [],
                                "warning": [],
                                "healthy": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Initialize the 4 buckets (`expired`, `critical`, `warning`, `healthy`) as empty lists.",
                        "Compute `days_left = expires_day - now_day` and use ordered `if / elif` checks at `<= 0`, `<= 7`, `<= 30`, and `else`.",
                        "Sort each bucket list alphabetically before returning.",
                    ],
                    "hint_ladder_zh": [
                        "先将四个分组桶初始化为空列表。",
                        "计算 `days_left = expires_day - now_day`，依次按 `<= 0`、`<= 7`、`<= 30` 与 `else` 分类。",
                        "返回前将每个桶中的域名升序排序。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Desired vs Live DNS Record Drift Auditor",
                    "title_zh": "Part 2：期望 DNS 清单与线上记录漂移核对",
                    "prompt_markdown_en": """### Problem Statement
Before running automated DNS-01/HTTP-01 renewals or traffic cutovers, your drift detector compares the Infrastructure-as-Code desired DNS manifest against live DNS zone records.

Write `audit_dns_records(desired_records, live_records)` (JS/TS: `auditDnsRecords(desiredRecords, liveRecords)`):
- `desired_records`: dict mapping record keys (e.g., `"api.example.com:A"`, `"www.example.com:CNAME"`, `"_acme.api.example.com:TXT"`) to `{"value": str, "ttl": int}`.
- `live_records`: dict of the same shape representing what is currently published in DNS.

Classify every record key that differs into:
1. `"missing"`: key is in `desired_records` but NOT in `live_records`.
2. `"extra"`: key is in `live_records` but NOT in `desired_records`.
3. `"mismatch"`: key is in **both** dictionaries, but either its normalized `"value"` differs OR its integer `"ttl"` differs.
   - **Value normalization**: trim outer whitespace, strip any trailing `"."` characters (FQDN root dot), and lowercase.
   - **TTL comparison**: exact integer equality.
4. Matching keys are omitted from the output.

Return `{"missing": [...], "mismatch": [...], "extra": [...]}` with each list sorted alphabetically.

### Constraints & Notes
- Always include all three keys (`"missing"`, `"mismatch"`, `"extra"`) in the output.
- Do not mutate the input dictionaries.

### Example
```text
desired_records = {
  "api.example.com:A": {"value": "203.0.113.10", "ttl": 300},
  "www.example.com:CNAME": {"value": "web.example.com", "ttl": 600},
  "auth.example.com:A": {"value": "203.0.113.20", "ttl": 300},
  "_acme.api.example.com:TXT": {"value": "token-abc", "ttl": 60}
}
live_records = {
  "api.example.com:A": {"value": "203.0.113.99", "ttl": 300},
  "www.example.com:CNAME": {"value": "WEB.EXAMPLE.COM.", "ttl": 600},
  "auth.example.com:A": {"value": "203.0.113.20", "ttl": 3600},
  "legacy.example.com:A": {"value": "198.51.100.5", "ttl": 300}
}

Output:
{
  "missing": ["_acme.api.example.com:TXT"],
  "mismatch": ["api.example.com:A", "auth.example.com:A"],
  "extra": ["legacy.example.com:A"]
}
```""",
                    "prompt_markdown_zh": """### 题目要求
在执行自动证书续签或流量切换前，漂移检测工具需要对比基础设施代码（IaC）中的期望 DNS 清单与线上实际生效的 DNS 记录。

实现 `audit_dns_records(desired_records, live_records)`（JS/TS 为 `auditDnsRecords(desiredRecords, liveRecords)`）：
- `desired_records`：期望 DNS 记录字典，键为记录标识（如 `"api.example.com:A"`、`"www.example.com:CNAME"`、`"_acme.api.example.com:TXT"`），值为 `{"value": str, "ttl": int}`。
- `live_records`：同结构的线上实际 DNS 记录字典。

对存在差异的记录键进行分类：
1. `"missing"`：存在于 `desired_records`，但不在 `live_records` 中。
2. `"extra"`：存在于 `live_records`，但不在 `desired_records` 中。
3. `"mismatch"`：同时存在于两个字典中，但归一化后的 `"value"` 不同**或**整数 `"ttl"` 不同。
   - **`value` 归一化规则**：去除首尾空白、去除末尾的所有 `"."`（FQDN 根域点号）并转为小写。
   - **`ttl` 比较规则**：整数精确相等。
4. 完全一致的记录不出现在结果中。

返回 `{"missing": [...], "mismatch": [...], "extra": [...]}`，三个列表均按字母升序排列。

### 约束与说明
- 返回字典必须始终包含 `"missing"`、`"mismatch"`、`"extra"` 三个键。
- 不应原地修改输入字典。

### 示例
```text
desired_records = {
  "api.example.com:A": {"value": "203.0.113.10", "ttl": 300},
  "www.example.com:CNAME": {"value": "web.example.com", "ttl": 600},
  "auth.example.com:A": {"value": "203.0.113.20", "ttl": 300},
  "_acme.api.example.com:TXT": {"value": "token-abc", "ttl": 60}
}
live_records = {
  "api.example.com:A": {"value": "203.0.113.99", "ttl": 300},
  "www.example.com:CNAME": {"value": "WEB.EXAMPLE.COM.", "ttl": 600},
  "auth.example.com:A": {"value": "203.0.113.20", "ttl": 3600},
  "legacy.example.com:A": {"value": "198.51.100.5", "ttl": 300}
}

输出:
{
  "missing": ["_acme.api.example.com:TXT"],
  "mismatch": ["api.example.com:A", "auth.example.com:A"],
  "extra": ["legacy.example.com:A"]
}
```""",
                    "glossary_en": {
                        "DNS drift": "Divergence between declared Infrastructure-as-Code DNS manifests and live authoritative DNS records.",
                        "FQDN trailing dot": "The optional root dot at the end of a fully qualified domain name (e.g., `web.example.com.`), equivalent to `web.example.com`.",
                        "TTL mismatch": "A record whose target value matches, yet its cache Time To Live differs from the desired manifest.",
                    },
                    "glossary_zh": {
                        "DNS 配置漂移": "声明式 IaC 配置清单与权威 DNS 线上实际记录之间的不一致。",
                        "FQDN 末尾点号": "完全限定域名末尾可选的根域点号（如 `web.example.com.`），语义等价于 `web.example.com`。",
                        "TTL 不一致": "目标值相同但缓存生存时间（TTL）与期望清单不符的差异项。",
                    },
                    "reading_traps": [
                        "Normalize DNS values by trimming whitespace, stripping trailing `.` characters, and lowercasing so `WEB.EXAMPLE.COM.` matches `web.example.com`",
                        "Do not forget to compare `ttl` as well as `value`—a TTL difference alone makes a key a `mismatch`",
                        "Record keys themselves are compared directly as dictionary keys, and all three output lists must be sorted alphabetically",
                    ],
                    "entry_function": {
                        "python": "audit_dns_records",
                        "javascript": "auditDnsRecords",
                        "typescript": "auditDnsRecords",
                    },
                    "starter_code": {
                        "python": """def audit_dns_records(
    desired_records: dict[str, dict], live_records: dict[str, dict]
) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function auditDnsRecords(desiredRecords, liveRecords) {
  // Write your solution here
}
""",
                        "typescript": """function auditDnsRecords(
  desiredRecords: Record<string, { value: string; ttl: number }>,
  liveRecords: Record<string, { value: string; ttl: number }>
): { missing: string[]; mismatch: string[]; extra: string[] } {
  return { missing: [], mismatch: [], extra: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def audit_dns_records(
    desired_records: dict[str, dict], live_records: dict[str, dict]
) -> dict[str, list[str]]:
    def norm_val(v: str) -> str:
        return str(v).strip().rstrip(".").lower()

    missing: list[str] = []
    mismatch: list[str] = []
    extra: list[str] = []

    for key, desired in desired_records.items():
        if key not in live_records:
            missing.append(key)
        else:
            live = live_records[key]
            if norm_val(desired["value"]) != norm_val(live["value"]) or desired["ttl"] != live["ttl"]:
                mismatch.append(key)

    for key in live_records:
        if key not in desired_records:
            extra.append(key)

    missing.sort()
    mismatch.sort()
    extra.sort()
    return {"missing": missing, "mismatch": mismatch, "extra": extra}
""",
                        "javascript": """function auditDnsRecords(desiredRecords, liveRecords) {
  const normVal = (v) => String(v).trim().replace(/\\.+$/, "").toLowerCase();
  const missing = [];
  const mismatch = [];
  const extra = [];

  for (const [key, desired] of Object.entries(desiredRecords)) {
    if (!Object.prototype.hasOwnProperty.call(liveRecords, key)) {
      missing.push(key);
    } else {
      const live = liveRecords[key];
      if (normVal(desired.value) !== normVal(live.value) || desired.ttl !== live.ttl) {
        mismatch.push(key);
      }
    }
  }

  for (const key of Object.keys(liveRecords)) {
    if (!Object.prototype.hasOwnProperty.call(desiredRecords, key)) {
      extra.push(key);
    }
  }

  const cmp = (a, b) => (a < b ? -1 : a > b ? 1 : 0);
  missing.sort(cmp);
  mismatch.sort(cmp);
  extra.sort(cmp);
  return { missing, mismatch, extra };
}
""",
                        "typescript": """function auditDnsRecords(
  desiredRecords: Record<string, { value: string; ttl: number }>,
  liveRecords: Record<string, { value: string; ttl: number }>
): { missing: string[]; mismatch: string[]; extra: string[] } {
  const normVal = (v: string): string => String(v).trim().replace(/\\.+$/, "").toLowerCase();
  const missing: string[] = [];
  const mismatch: string[] = [];
  const extra: string[] = [];

  for (const [key, desired] of Object.entries(desiredRecords)) {
    if (!Object.prototype.hasOwnProperty.call(liveRecords, key)) {
      missing.push(key);
    } else {
      const live = liveRecords[key];
      if (normVal(desired.value) !== normVal(live.value) || desired.ttl !== live.ttl) {
        mismatch.push(key);
      }
    }
  }

  for (const key of Object.keys(liveRecords)) {
    if (!Object.prototype.hasOwnProperty.call(desiredRecords, key)) {
      extra.push(key);
    }
  }

  const cmp = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);
  missing.sort(cmp);
  mismatch.sort(cmp);
  extra.sort(cmp);
  return { missing, mismatch, extra };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "missing_mismatch_extra_and_fqdn_normalization",
                            "args": [
                                {
                                    "api.example.com:A": {"value": "203.0.113.10", "ttl": 300},
                                    "www.example.com:CNAME": {"value": "web.example.com", "ttl": 600},
                                    "auth.example.com:A": {"value": "203.0.113.20", "ttl": 300},
                                    "_acme.api.example.com:TXT": {"value": "token-abc", "ttl": 60},
                                },
                                {
                                    "api.example.com:A": {"value": "203.0.113.99", "ttl": 300},
                                    "www.example.com:CNAME": {"value": "WEB.EXAMPLE.COM.", "ttl": 600},
                                    "auth.example.com:A": {"value": "203.0.113.20", "ttl": 3600},
                                    "legacy.example.com:A": {"value": "198.51.100.5", "ttl": 300},
                                },
                            ],
                            "expected": {
                                "missing": ["_acme.api.example.com:TXT"],
                                "mismatch": ["api.example.com:A", "auth.example.com:A"],
                                "extra": ["legacy.example.com:A"],
                            },
                        },
                        {
                            "name": "all_records_match_in_sync",
                            "args": [
                                {
                                    "app.io:AAAA": {"value": "2001:DB8::1", "ttl": 120},
                                    "cdn.io:CNAME": {"value": "  edge.cdn.net. ", "ttl": 300},
                                },
                                {
                                    "app.io:AAAA": {"value": "2001:db8::1", "ttl": 120},
                                    "cdn.io:CNAME": {"value": "edge.cdn.net", "ttl": 300},
                                },
                            ],
                            "expected": {"missing": [], "mismatch": [], "extra": []},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "completely_disjoint_zones_sorted",
                            "args": [
                                {
                                    "z.com:A": {"value": "1.1.1.1", "ttl": 60},
                                    "a.com:A": {"value": "2.2.2.2", "ttl": 60},
                                },
                                {
                                    "y.com:TXT": {"value": "v=spf1", "ttl": 300},
                                    "b.com:A": {"value": "3.3.3.3", "ttl": 300},
                                },
                            ],
                            "expected": {
                                "missing": ["a.com:A", "z.com:A"],
                                "mismatch": [],
                                "extra": ["b.com:A", "y.com:TXT"],
                            },
                        },
                        {
                            "name": "empty_desired_and_live",
                            "args": [{}, {}],
                            "expected": {"missing": [], "mismatch": [], "extra": []},
                        },
                        {
                            "name": "same_domain_different_record_types",
                            "args": [
                                {
                                    "example.com:A": {"value": "10.0.0.1", "ttl": 300},
                                    "example.com:TXT": {"value": "v=spf1 -all", "ttl": 300},
                                },
                                {
                                    "example.com:A": {"value": "10.0.0.1", "ttl": 300},
                                    "example.com:TXT": {"value": "v=spf1 ~all", "ttl": 300},
                                },
                            ],
                            "expected": {
                                "missing": [],
                                "mismatch": ["example.com:TXT"],
                                "extra": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O((D + L) log(D + L))", "space": "O(D + L)"},
                    "hint_ladder": [
                        "Write a small helper `norm_val(s)` that trims whitespace, strips trailing `.`, and lowercases.",
                        "Loop over `desired_records` to detect `missing` and `mismatch` (checking both normalized `value` and integer `ttl`).",
                        "Loop over `live_records` to collect `extra` keys absent from `desired_records`, then sort all three lists.",
                    ],
                    "hint_ladder_zh": [
                        "先写归一化辅助函数 `norm_val(s)`：去首尾空白、去末尾点号并转小写。",
                        "遍历 `desired_records` 找出 `missing` 与 `mismatch`（同时比对归一化后的 `value` 和整数 `ttl`）。",
                        "再遍历 `live_records` 收集不在期望清单中的 `extra` 键，最后将三个列表升序返回。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Prioritized ACME Certificate Renewal Batch Scheduler",
                    "title_zh": "Part 3：高优先级 ACME 证书批量续签调度器",
                    "prompt_markdown_en": """### Problem Statement
Because Certificate Authorities enforce strict ACME rate limits, your renewal daemon schedules eligible certificates in small prioritized batches.

Write `schedule_cert_renewals(certificates, now_day, valid_dns_domains, max_per_batch)` (JS/TS: `scheduleCertRenewals(certificates, nowDay, validDnsDomains, maxPerBatch)`):
- `certificates`: list of `{"domain": str, "expires_day": int}` (unique domain names).
- `now_day`: current day number (integer).
- `valid_dns_domains`: list of domain names whose DNS ownership validation succeeded (may contain duplicates or domains not present in `certificates`).
- `max_per_batch`: maximum number of domains to renew in a single batch (integer).

Rules:
1. A certificate is **eligible** for renewal if and only if BOTH conditions hold:
   - `days_left = expires_day - now_day <= 30` (includes already-expired certificates where `days_left <= 0`, critical `1..7`, and warning `8..30`), AND
   - `domain` is in `valid_dns_domains`.
2. Sort all eligible domains by:
   - `days_left` **ascending** (most overdue / soonest expiring first)
   - then `domain` **ascending** (alphabetical tie-breaker)
3. Partition the sorted eligible domain names into consecutive batches of size at most `max_per_batch` (`list[list[str]]`).
4. If no certificates are eligible or `max_per_batch <= 0`, return `[]`.

### Constraints & Notes
- Healthy domains (`days_left > 30`) and domains failing DNS ownership checks must NOT be scheduled.
- Already-expired certificates (`days_left <= 0`) have the highest priority (e.g., `-5` before `0` before `2`).

### Example
```text
certificates = [
  {"domain": "healthy.com", "expires_day": 140},
  {"domain": "no-dns.com", "expires_day": 101},
  {"domain": "b.com", "expires_day": 105},
  {"domain": "a.com", "expires_day": 105},
  {"domain": "c.com", "expires_day": 98},
  {"domain": "d.com", "expires_day": 130}
]
now_day = 100
valid_dns_domains = ["b.com", "a.com", "c.com", "d.com", "healthy.com"]
max_per_batch = 2

Eligible sorted: c.com (-2), a.com (5), b.com (5), d.com (30)
Output:
[["c.com", "a.com"], ["b.com", "d.com"]]
```""",
                    "prompt_markdown_zh": """### 题目要求
由于证书颁发机构（CA）对 ACME 续签接口有严格的速率限制，续签守护进程需要将符合条件的域名按优先级分批调度。

实现 `schedule_cert_renewals(certificates, now_day, valid_dns_domains, max_per_batch)`（JS/TS 为 `scheduleCertRenewals(certificates, nowDay, validDnsDomains, maxPerBatch)`）：
- `certificates`：证书列表，每项为 `{"domain": str, "expires_day": int}`（域名唯一）。
- `now_day`：当前日期编号（整数）。
- `valid_dns_domains`：已通过 DNS 归属校验的域名列表（可能包含重复项或不在 `certificates` 中的域名）。
- `max_per_batch`：每批最多续签的域名数量（整数）。

规则说明：
1. 证书满足以下**全部条件**时才纳入续签队列：
   - `days_left = expires_day - now_day <= 30`（包含已过期 `<= 0`、危急 `1..7` 与预警 `8..30`），且
   - `domain` 存在于 `valid_dns_domains` 中。
2. 将所有符合条件的域名按以下顺序排列：
   - `days_left` **升序**（过期越久或越快过期越优先）
   - `domain` **升序**（字母序兜底）
3. 将排序后的域名按每批最多 `max_per_batch` 个切分为连续批次（`list[list[str]]`）。
4. 若无可续签域名或 `max_per_batch <= 0`，返回 `[]`。

### 约束与说明
- 健康证书（`days_left > 30`）以及未通过 DNS 校验的域名不得进入续签计划。
- 已过期证书（`days_left <= 0`）优先级最高（如 `-5` 优先于 `0`，`0` 优先于 `2`）。

### 示例
```text
certificates = [
  {"domain": "healthy.com", "expires_day": 140},
  {"domain": "no-dns.com", "expires_day": 101},
  {"domain": "b.com", "expires_day": 105},
  {"domain": "a.com", "expires_day": 105},
  {"domain": "c.com", "expires_day": 98},
  {"domain": "d.com", "expires_day": 130}
]
now_day = 100
valid_dns_domains = ["b.com", "a.com", "c.com", "d.com", "healthy.com"]
max_per_batch = 2

符合条件排序后：c.com (-2), a.com (5), b.com (5), d.com (30)
输出:
[["c.com", "a.com"], ["b.com", "d.com"]]
```""",
                    "glossary_en": {
                        "ACME rate limit": "CA-enforced cap on certificate orders per time window, requiring controlled renewal batching.",
                        "DNS ownership check": "Pre-flight verification confirming DNS resolves/validates correctly before spending an ACME order.",
                        "batch partitioning": "Chunking a prioritized queue into fixed-size slices for bounded concurrent execution.",
                    },
                    "glossary_zh": {
                        "ACME 速率限制": "证书颁发机构对单位时间签发次数的限制，因此需分批控制续签速率。",
                        "DNS 归属校验": "发起续签前确认域名 DNS 解析/验证记录有效，避免浪费配额或触发失败限流。",
                        "分批切片": "将按优先级排好序的任务队列按固定上限切分为多个连续执行批次。",
                    },
                    "reading_traps": [
                        "Include already-expired certificates (`days_left <= 0`)—do NOT filter with `0 < days_left <= 30`!",
                        "Convert `valid_dns_domains` to a Set for O(1) lookup and ignore domains in `valid_dns_domains` that are not in `certificates`",
                        "Guard `max_per_batch <= 0` so slicing/stepping never throws a ValueError or infinite loop",
                    ],
                    "entry_function": {
                        "python": "schedule_cert_renewals",
                        "javascript": "scheduleCertRenewals",
                        "typescript": "scheduleCertRenewals",
                    },
                    "starter_code": {
                        "python": """def schedule_cert_renewals(
    certificates: list[dict],
    now_day: int,
    valid_dns_domains: list[str],
    max_per_batch: int,
) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function scheduleCertRenewals(certificates, nowDay, validDnsDomains, maxPerBatch) {
  // Write your solution here
}
""",
                        "typescript": """function scheduleCertRenewals(
  certificates: { domain: string; expires_day: number }[],
  nowDay: number,
  validDnsDomains: string[],
  maxPerBatch: number
): string[][] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def schedule_cert_renewals(
    certificates: list[dict],
    now_day: int,
    valid_dns_domains: list[str],
    max_per_batch: int,
) -> list[list[str]]:
    if max_per_batch <= 0:
        return []
    valid_set = set(valid_dns_domains)
    eligible: list[tuple[int, str]] = []
    for cert in certificates:
        domain = cert["domain"]
        days_left = cert["expires_day"] - now_day
        if days_left <= 30 and domain in valid_set:
            eligible.append((days_left, domain))

    eligible.sort(key=lambda item: (item[0], item[1]))
    domains = [domain for _, domain in eligible]
    return [
        domains[i : i + max_per_batch]
        for i in range(0, len(domains), max_per_batch)
    ]
""",
                        "javascript": """function scheduleCertRenewals(certificates, nowDay, validDnsDomains, maxPerBatch) {
  if (maxPerBatch <= 0) return [];
  const validSet = new Set(validDnsDomains);
  const eligible = [];
  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft <= 30 && validSet.has(cert.domain)) {
      eligible.push({ daysLeft, domain: cert.domain });
    }
  }
  eligible.sort((a, b) => {
    if (a.daysLeft !== b.daysLeft) return a.daysLeft - b.daysLeft;
    return a.domain < b.domain ? -1 : a.domain > b.domain ? 1 : 0;
  });
  const domains = eligible.map((item) => item.domain);
  const batches = [];
  for (let i = 0; i < domains.length; i += maxPerBatch) {
    batches.push(domains.slice(i, i + maxPerBatch));
  }
  return batches;
}
""",
                        "typescript": """function scheduleCertRenewals(
  certificates: { domain: string; expires_day: number }[],
  nowDay: number,
  validDnsDomains: string[],
  maxPerBatch: number
): string[][] {
  if (maxPerBatch <= 0) return [];
  const validSet = new Set<string>(validDnsDomains);
  const eligible: { daysLeft: number; domain: string }[] = [];
  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft <= 30 && validSet.has(cert.domain)) {
      eligible.push({ daysLeft, domain: cert.domain });
    }
  }
  eligible.sort((a, b) => {
    if (a.daysLeft !== b.daysLeft) return a.daysLeft - b.daysLeft;
    return a.domain < b.domain ? -1 : a.domain > b.domain ? 1 : 0;
  });
  const domains = eligible.map((item) => item.domain);
  const batches: string[][] = [];
  for (let i = 0; i < domains.length; i += maxPerBatch) {
    batches.push(domains.slice(i, i + maxPerBatch));
  }
  return batches;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "prioritize_expired_and_tie_break_across_batches",
                            "args": [
                                [
                                    {"domain": "healthy.com", "expires_day": 140},
                                    {"domain": "no-dns.com", "expires_day": 101},
                                    {"domain": "b.com", "expires_day": 105},
                                    {"domain": "a.com", "expires_day": 105},
                                    {"domain": "c.com", "expires_day": 98},
                                    {"domain": "d.com", "expires_day": 130},
                                ],
                                100,
                                ["b.com", "a.com", "c.com", "d.com", "healthy.com"],
                                2,
                            ],
                            "expected": [["c.com", "a.com"], ["b.com", "d.com"]],
                        },
                        {
                            "name": "partial_final_batch_and_exact_day_30_included",
                            "args": [
                                [
                                    {"domain": "z.org", "expires_day": 80},
                                    {"domain": "a.org", "expires_day": 50},
                                    {"domain": "m.org", "expires_day": 60},
                                    {"domain": "skip.org", "expires_day": 81},
                                ],
                                50,
                                ["z.org", "a.org", "m.org", "skip.org", "extra.org"],
                                2,
                            ],
                            "expected": [["a.org", "m.org"], ["z.org"]],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "no_eligible_domains_returns_empty",
                            "args": [
                                [
                                    {"domain": "fresh.com", "expires_day": 200},
                                    {"domain": "bad-dns.com", "expires_day": 101},
                                ],
                                100,
                                ["fresh.com"],
                                3,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "batch_size_one_and_duplicate_valid_dns_entries",
                            "args": [
                                [
                                    {"domain": "two.io", "expires_day": 10},
                                    {"domain": "one.io", "expires_day": 10},
                                    {"domain": "zero.io", "expires_day": 5},
                                ],
                                10,
                                ["two.io", "one.io", "one.io", "zero.io"],
                                1,
                            ],
                            "expected": [["zero.io"], ["one.io"], ["two.io"]],
                        },
                        {
                            "name": "batch_size_exceeds_count_single_batch",
                            "args": [
                                [
                                    {"domain": "b.net", "expires_day": 12},
                                    {"domain": "a.net", "expires_day": 12},
                                ],
                                10,
                                ["a.net", "b.net"],
                                10,
                            ],
                            "expected": [["a.net", "b.net"]],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N + D)", "space": "O(N + D)"},
                    "hint_ladder": [
                        "Convert `valid_dns_domains` into a Set for fast O(1) membership checks.",
                        "Filter `certificates` where `expires_day - now_day <= 30` and `domain in valid_set`, storing `(days_left, domain)` pairs.",
                        "Sort by `(days_left, domain)` ascending and chunk the resulting domain list into slices of length `max_per_batch`.",
                    ],
                    "hint_ladder_zh": [
                        "先将 `valid_dns_domains` 转为集合以实现 O(1) 查询。",
                        "筛选满足 `expires_day - now_day <= 30` 且位于有效 DNS 集合中的证书，记录 `(days_left, domain)`。",
                        "按 `(days_left, domain)` 升序排序后，以步长 `max_per_batch` 切分为多个批次返回。",
                    ],
                },
            ],
        },
    },
]
