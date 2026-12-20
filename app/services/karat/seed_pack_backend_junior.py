"""Junior-level Karat bilingual (EN + ZH) seed question sets for Backend Engineering.

Contains 4 high-fidelity progressive mock interview sets (all junior, standard_60):
1. backend-url-shortener-junior: URL Shortener Aliases, Click Analytics & Bot Dedup
2. backend-shopping-cart-junior: Shopping Cart Pricing, Promo Coupons & Best-Deal Picker
3. backend-meeting-rooms-junior: Meeting Room Conflict Checker, Free Slots & Room Allocation
4. backend-support-tickets-junior: Support Ticket Priority Queue, SLA Breach Tracker & Agent Routing
"""
from __future__ import annotations

BACKEND_JUNIOR_SEED_SETS: list[dict] = [
    # =========================================================================
    # BACKEND JUNIOR 1: URL Shortener Aliases, Click Analytics & Bot Dedup
    # =========================================================================
    {
        "slug": "backend-url-shortener-junior",
        "title": "URL Shortener Aliases, Click Analytics & Bot Dedup",
        "domain": "backend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "URL Shortener Aliases, Click Analytics & Bot Dedup",
            "title_zh": "短链别名校验、点击聚合统计与防刷去重",
            "domain": "backend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a custom alias validator and normalizer, a non-bot click aggregator with Top-K ranking, and a per-user cooldown click deduplicator for a URL shortener backend.",
            "summary_zh": "面向短链服务后端，依次实现自定义别名规范化与唯一性校验、过滤爬虫后的点击聚合与 Top-K 排行，以及基于冷却窗口的用户防刷点击去重统计。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "HTTP 301 vs 302 Redirect Caching Trade-offs",
                    "topic_zh": "HTTP 301 与 302 重定向缓存权衡",
                    "prompt_en": "When a user visits a short link like `https://sho.rt/launch`, should your URL shortener respond with HTTP 301 (Moved Permanently) or HTTP 302 (Found / Temporary Redirect)? Explain how browser and CDN caching behave for each, and how that choice affects click analytics and destination URL edits.",
                    "prompt_zh": "当用户访问 `https://sho.rt/launch` 这样的短链时，后端应该返回 HTTP 301（永久重定向）还是 HTTP 302（临时重定向）？请分析两者在浏览器与 CDN 缓存行为上的差异，以及这一选择对点击统计准确性和目标链接修改能力的影响。",
                    "key_points": [
                        "HTTP 301 is aggressively cached by browsers and CDNs, so repeat clicks bypass the origin server—reducing server load but undercounting analytics and making destination updates slow to propagate",
                        "HTTP 302 instructs clients not to cache the redirect permanently, ensuring click requests reach the shortener so analytics stay accurate and destination URLs can be changed safely",
                        "Explicit Cache-Control headers (e.g., `no-store` or short `max-age`) should accompany 302 responses when exact click telemetry is required",
                        "Choose 302 when click analytics, A/B routing, or editable targets matter; choose 301 for static permanent links where SEO equity and minimal origin load are top priorities",
                    ],
                    "follow_ups": [
                        "If you choose HTTP 302 for analytics accuracy, how do you keep redirect latency low without hitting the primary database on every click?",
                        "How do HTTP 307 and 308 differ from 302 and 301 for non-GET requests?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "SQL Indexing & Avoiding N+1 Queries in Analytics",
                    "topic_zh": "SQL 索引设计与链接统计中的 N+1 查询陷阱",
                    "prompt_en": "A user dashboard displays a user's 50 short links along with each link's total click count. A teammate implements this by fetching the 50 links with one SQL query and then running `SELECT COUNT(*) FROM clicks WHERE short_code = ?` inside a loop. What is wrong with this pattern, how would you fix it in SQL, and what indexes should you add?",
                    "prompt_zh": "用户控制台需要展示名下 50 条短链及其各自的总点击量。有同事先用一条 SQL 查出 50 条短链，再在循环里对每条短链执行一次 `SELECT COUNT(*) FROM clicks WHERE short_code = ?`。这种写法有什么问题？你会如何用 SQL 优化它，又需要建立哪些索引？",
                    "key_points": [
                        "This is the classic N+1 query problem: 1 query for links plus 50 extra round trips inflates latency, saturates DB connection pools, and scales poorly as link counts grow",
                        "Fix it in a single query using `LEFT JOIN clicks` with `GROUP BY links.short_code` (or a second batched query `WHERE short_code IN (...) GROUP BY short_code`) so links with zero clicks are preserved",
                        "Add indexes on `links(owner_id)` to find a user's links quickly and on `clicks(short_code)` (or composite `(short_code, is_bot)`) to avoid full table scans during aggregation",
                        "At higher write volume, maintain pre-aggregated click counters or flush Redis counters periodically instead of running `COUNT(*)` over millions of raw click rows",
                    ],
                    "follow_ups": [
                        "Why is `LEFT JOIN` required instead of `INNER JOIN` when listing links alongside their click counts?",
                        "What downside does adding too many indexes to the `clicks` table introduce?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Custom Alias Validation & Normalization",
                    "title_zh": "Part 1：自定义短链别名校验与规范化",
                    "prompt_markdown_en": """### Background
Your URL shortener allows users to request vanity short aliases (for example, `sho.rt/launch-2026`). Before saving aliases to the database, the backend must normalize and validate each batch of requests.

### Problem Statement
Write `validate_aliases(requests, existing_aliases, reserved_words)` (JS/TS: `validateAliases(requests, existingAliases, reservedWords)`) that processes `requests` in order and returns:
```json
{
  "accepted": [...],
  "rejected": [...]
}
```

Validation rules for each requested alias string `raw`:
1. **Normalize**: strip leading and trailing whitespace and convert to lowercase.
2. **Length**: the normalized alias must have length between `3` and `16` inclusive (`3 <= len <= 16`).
3. **Characters**: every character must be an ASCII lowercase letter (`a-z`), ASCII digit (`0-9`), or hyphen (`-`). The alias must **not** start or end with `-`.
4. **Reserved words**: the normalized alias must not match any entry in `reserved_words` (compared case-insensitively after trimming whitespace).
5. **Uniqueness**: the normalized alias must not match any entry in `existing_aliases` (compared case-insensitively after trimming whitespace) **and** must not duplicate an earlier **accepted** alias in the same `requests` list.
6. **Output format**:
   - `"accepted"`: list of **normalized** valid aliases in request order.
   - `"rejected"`: list of **original (unmodified)** request strings that failed any check, in request order.

### Constraints & Notes
- `requests`, `existing_aliases`, and `reserved_words` are lists of strings (any may be empty).
- Rejected requests do **not** reserve their alias for later requests.

### Example
```text
requests = ["  Launch-2026 ", "ab", "admin", "Launch-2026", "-bad", "good_no", "ok-1"]
existing_aliases = ["Existing-1"]
reserved_words = ["Admin", "api", "health"]

Output: {
  "accepted": ["launch-2026", "ok-1"],
  "rejected": ["ab", "admin", "Launch-2026", "-bad", "good_no"]
}
```""",
                    "prompt_markdown_zh": """### 背景
短链服务允许用户申请自定义短链别名（例如 `sho.rt/launch-2026`）。在入库前，后端需要对批量申请的别名执行规范化与合法性校验。

### 题目要求
实现 `validate_aliases(requests, existing_aliases, reserved_words)`（JS/TS 为 `validateAliases(requests, existingAliases, reservedWords)`），按顺序处理 `requests` 并返回：
```json
{
  "accepted": [...],
  "rejected": [...]
}
```

每条申请字符串 `raw` 的校验规则：
1. **规范化**：去除首尾空白字符并转为小写。
2. **长度限制**：规范化后的长度必须在 `3` 到 `16` 之间（含两端，即 `3 <= len <= 16`）。
3. **字符限制**：只能包含 ASCII 小写字母（`a-z`）、数字（`0-9`）或连字符（`-`），且**不能**以 `-` 开头或结尾。
4. **保留字限制**：规范化后的别名不能命中 `reserved_words`（去空白、不区分大小写比较）。
5. **唯一性限制**：规范化后的别名不能与 `existing_aliases` 冲突（去空白、不区分大小写比较），且不能与当前批次中**前面已被接受**的别名重复。
6. **输出格式**：
   - `"accepted"`：按请求顺序存放**规范化后**的通过别名。
   - `"rejected"`：按请求顺序存放**原始未修改**的被拒字符串。

### 示例
输入 `requests = ["  Launch-2026 ", "ab", "admin", "Launch-2026", "-bad", "good_no", "ok-1"]`、`existing_aliases = ["Existing-1"]`、`reserved_words = ["Admin", "api", "health"]`，输出：
`{"accepted": ["launch-2026", "ok-1"], "rejected": ["ab", "admin", "Launch-2026", "-bad", "good_no"]}`。""",
                    "glossary_en": {
                        "vanity alias": "A human-readable custom slug (e.g. `launch-2026`) chosen instead of a random base62 short code.",
                        "normalization": "Transforming input into a canonical form (trimming whitespace and lowercasing) before validation and storage.",
                        "reserved word": "A protected path segment (such as `admin` or `api`) blocked from user registration to avoid route collisions.",
                    },
                    "glossary_zh": {
                        "自定义别名 (Vanity Alias)": "用户自定义的可读短链标识（如 `launch-2026`），区别于随机生成的短码。",
                        "规范化 (Normalization)": "在校验和存储前将输入统一为标准形态（去首尾空白并转小写）。",
                        "保留字 (Reserved Word)": "系统路由占用的受保护路径（如 `admin`、`api`），禁止用户注册。",
                    },
                    "reading_traps": [
                        "Return normalized strings in `accepted`, but original unmodified strings in `rejected`",
                        "Normalize `existing_aliases` and `reserved_words` (trim + lowercase) before checking membership",
                        "Add each newly accepted normalized alias to the seen set immediately so duplicate requests later in the same batch are rejected",
                        "Ensure hyphens cannot appear at index 0 or the last index, and reject underscores or internal spaces",
                    ],
                    "entry_function": {
                        "python": "validate_aliases",
                        "javascript": "validateAliases",
                        "typescript": "validateAliases",
                    },
                    "starter_code": {
                        "python": """def validate_aliases(
    requests: list[str],
    existing_aliases: list[str],
    reserved_words: list[str],
) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function validateAliases(requests, existingAliases, reservedWords) {
  // Write your solution here
}
""",
                        "typescript": """function validateAliases(
  requests: string[],
  existingAliases: string[],
  reservedWords: string[]
): { accepted: string[]; rejected: string[] } {
  // Write your solution here
  return { accepted: [], rejected: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """import re

_ALIAS_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{1,14}[a-z0-9])$")


def validate_aliases(
    requests: list[str],
    existing_aliases: list[str],
    reserved_words: list[str],
) -> dict[str, list[str]]:
    reserved = {w.strip().lower() for w in reserved_words}
    seen = {a.strip().lower() for a in existing_aliases}
    accepted: list[str] = []
    rejected: list[str] = []

    for raw in requests:
        norm = raw.strip().lower()
        if (
            not _ALIAS_RE.match(norm)
            or norm in reserved
            or norm in seen
        ):
            rejected.append(raw)
            continue
        seen.add(norm)
        accepted.append(norm)

    return {"accepted": accepted, "rejected": rejected}
""",
                        "javascript": """function validateAliases(requests, existingAliases, reservedWords) {
  const aliasRe = /^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$/;
  const reserved = new Set(reservedWords.map((w) => w.trim().toLowerCase()));
  const seen = new Set(existingAliases.map((a) => a.trim().toLowerCase()));
  const accepted = [];
  const rejected = [];

  for (const raw of requests) {
    const norm = raw.trim().toLowerCase();
    if (!aliasRe.test(norm) || reserved.has(norm) || seen.has(norm)) {
      rejected.push(raw);
      continue;
    }
    seen.add(norm);
    accepted.push(norm);
  }

  return { accepted, rejected };
}
""",
                        "typescript": """function validateAliases(
  requests: string[],
  existingAliases: string[],
  reservedWords: string[]
): { accepted: string[]; rejected: string[] } {
  const aliasRe = /^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$/;
  const reserved = new Set<string>(reservedWords.map((w) => w.trim().toLowerCase()));
  const seen = new Set<string>(existingAliases.map((a) => a.trim().toLowerCase()));
  const accepted: string[] = [];
  const rejected: string[] = [];

  for (const raw of requests) {
    const norm = raw.trim().toLowerCase();
    if (!aliasRe.test(norm) || reserved.has(norm) || seen.has(norm)) {
      rejected.push(raw);
      continue;
    }
    seen.add(norm);
    accepted.push(norm);
  }

  return { accepted, rejected };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "basic_validation_and_normalization",
                            "args": [
                                ["  Launch-2026 ", "ab", "admin", "Launch-2026", "-bad", "good_no", "ok-1"],
                                ["Existing-1"],
                                ["Admin", "api", "health"],
                            ],
                            "expected": {
                                "accepted": ["launch-2026", "ok-1"],
                                "rejected": ["ab", "admin", "Launch-2026", "-bad", "good_no"],
                            },
                        },
                        {
                            "name": "length_boundaries_and_existing_collision",
                            "args": [
                                ["abc", "a123456789012345", "a1234567890123456", "PROMO-1", "end-"],
                                ["  promo-1 "],
                                ["login"],
                            ],
                            "expected": {
                                "accepted": ["abc", "a123456789012345"],
                                "rejected": ["a1234567890123456", "PROMO-1", "end-"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_and_whitespace_requests",
                            "args": [
                                ["", "   ", "a b", "123", "A-1-b"],
                                [],
                                [],
                            ],
                            "expected": {
                                "accepted": ["123", "a-1-b"],
                                "rejected": ["", "   ", "a b"],
                            },
                        },
                        {
                            "name": "reserved_case_insensitive_and_batch_dedup",
                            "args": [
                                ["  API ", "Health", "my-link", "MY-LINK", "bad!char", "ok9"],
                                ["OK9"],
                                ["api", " HEALTH "],
                            ],
                            "expected": {
                                "accepted": ["my-link"],
                                "rejected": ["  API ", "Health", "MY-LINK", "bad!char", "ok9"],
                            },
                        },
                        {
                            "name": "empty_request_list",
                            "args": [[], ["abc"], ["api"]],
                            "expected": {"accepted": [], "rejected": []},
                        },
                    ],
                    "expected_complexity": {"time": "O(R + E + W)", "space": "O(R + E + W)"},
                    "hint_ladder": [
                        "Pre-load `reserved_words` and `existing_aliases` into hash sets after trimming and lowercasing each entry.",
                        "A single regex `^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$` checks length 3..16, allowed ASCII characters, and no leading/trailing hyphen all at once.",
                        "Whenever an alias passes all checks, append `norm` to `accepted` and add `norm` to `seen`; otherwise append the original `raw` string to `rejected`.",
                    ],
                    "hint_ladder_zh": [
                        "先将 `reserved_words` 和 `existing_aliases` 去空白转小写后存入集合（Set），以便 O(1) 查询。",
                        "使用正则 `^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$` 可一次性校验 3..16 长度、合法 ASCII 字符及首尾非连字符。",
                        "校验通过时将 `norm` 加入 `accepted` 并立刻写入 `seen` 集合；失败时将原始未修改的 `raw` 加入 `rejected`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Non-Bot Click Aggregation & Top-K Ranking",
                    "title_zh": "Part 2：过滤爬虫的点击聚合与 Top-K 排行",
                    "prompt_markdown_en": """### Background
Your analytics service collects redirect click logs and needs to show the top-performing short links while excluding automated bot traffic.

### Problem Statement
Write `top_k_links(click_events, k)` (JS/TS: `topKLinks(clickEvents, k)`) where each event in `click_events` has the shape:
```json
{
  "code": "launch-2026",
  "is_bot": false
}
```

Rules:
1. Ignore all events where `is_bot` is `True` (`true`).
2. Normalize `code` by trimming whitespace and converting to lowercase so `"Docs"` and `"docs"` aggregate together.
3. Count valid non-bot clicks per normalized `code`. Codes that only received bot clicks must **not** appear in the result.
4. Sort codes by `count` **descending**, then by `code` **ascending** (standard ASCII lexicographical order).
5. Return the first `k` entries as a list of `[code, count]` pairs. If `k <= 0` or there are no valid clicks, return `[]`. If fewer than `k` unique codes exist, return all of them.

### Example
```text
click_events = [
  {"code": "docs", "is_bot": false},
  {"code": "blog", "is_bot": false},
  {"code": "DOCS", "is_bot": false},
  {"code": "blog", "is_bot": false},
  {"code": "botonly", "is_bot": true},
  {"code": "api", "is_bot": false}
]
k = 2
Output: [["blog", 2], ["docs", 2]]
```""",
                    "prompt_markdown_zh": """### 背景
短链分析服务收集了重定向点击日志，需要过滤自动化爬虫流量并统计热门短链的 Top-K 排行榜。

### 题目要求
实现 `top_k_links(click_events, k)`（JS/TS 为 `topKLinks(clickEvents, k)`），每条点击事件格式为：
```json
{
  "code": "launch-2026",
  "is_bot": false
}
```

处理规则：
1. 忽略所有 `is_bot` 为 `True`（`true`）的爬虫点击。
2. 对 `code` 去首尾空白并转为小写后再聚合（例如 `"Docs"` 与 `"docs"` 合并统计）。
3. 仅保留至少有 1 次非爬虫点击的短码；只有爬虫点击的短码不计入结果。
4. 按 `count` **降序**排序，次数相同时按 `code` **升序**（标准 ASCII 字典序）排序。
5. 返回前 `k` 项，每项格式为 `[code, count]`。若 `k <= 0` 或无有效点击则返回 `[]`；若有效短码不足 `k` 个则返回全部。

### 示例
`"docs"` 与 `"blog"` 各有 2 次非爬虫点击，`"api"` 有 1 次，`"botonly"` 仅有爬虫点击；当 `k = 2` 时输出 `[["blog", 2], ["docs", 2]]`。""",
                    "glossary_en": {
                        "bot traffic": "Automated crawler, preview fetcher, or scraper requests flagged with `is_bot: true` that should be excluded from human click metrics.",
                        "top-K ranking": "Selecting the K highest-ranked entries after applying primary and tie-breaker sort keys.",
                    },
                    "glossary_zh": {
                        "爬虫流量 (Bot Traffic)": "被标记为 `is_bot: true` 的自动化爬虫或预览抓取请求，不应计入真实点击统计。",
                        "Top-K 排行": "按主排序键与次级平局规则排序后截取前 K 条记录。",
                    },
                    "reading_traps": [
                        "Normalize `code` (trim + lowercase) before counting so mixed-case clicks merge into one counter",
                        "Do not include codes that only received bot clicks (zero non-bot clicks)",
                        "Handle `k <= 0` safely by returning `[]` (avoid Python `list[:negative]` slicing traps!)",
                        "Use standard ASCII comparison (`a < b ? -1 : a > b ? 1 : 0`) in JS/TS instead of locale-dependent `localeCompare`",
                    ],
                    "entry_function": {
                        "python": "top_k_links",
                        "javascript": "topKLinks",
                        "typescript": "topKLinks",
                    },
                    "starter_code": {
                        "python": """def top_k_links(click_events: list[dict], k: int) -> list[list]:
    # Write your solution here
    pass
""",
                        "javascript": """function topKLinks(clickEvents, k) {
  // Write your solution here
}
""",
                        "typescript": """function topKLinks(
  clickEvents: Array<{ code: string; is_bot: boolean }>,
  k: number
): Array<[string, number]> {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def top_k_links(click_events: list[dict], k: int) -> list[list]:
    if k <= 0:
        return []
    counts: dict[str, int] = {}
    for ev in click_events:
        if ev.get("is_bot"):
            continue
        code = ev["code"].strip().lower()
        counts[code] = counts.get(code, 0) + 1
    ranked = sorted(counts.items(), key=lambda item: (-item[1], item[0]))
    return [[code, cnt] for code, cnt in ranked[:k]]
""",
                        "javascript": """function topKLinks(clickEvents, k) {
  if (k <= 0) return [];
  const counts = new Map();
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const code = ev.code.trim().toLowerCase();
    counts.set(code, (counts.get(code) || 0) + 1);
  }
  const ranked = Array.from(counts.entries()).sort((a, b) => {
    if (b[1] !== a[1]) return b[1] - a[1];
    return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;
  });
  return ranked.slice(0, k);
}
""",
                        "typescript": """function topKLinks(
  clickEvents: Array<{ code: string; is_bot: boolean }>,
  k: number
): Array<[string, number]> {
  if (k <= 0) return [];
  const counts = new Map<string, number>();
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const code = ev.code.trim().toLowerCase();
    counts.set(code, (counts.get(code) || 0) + 1);
  }
  const ranked: Array<[string, number]> = Array.from(counts.entries()).sort((a, b) => {
    if (b[1] !== a[1]) return b[1] - a[1];
    return a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0;
  });
  return ranked.slice(0, k);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "filter_bots_and_tie_break",
                            "args": [
                                [
                                    {"code": "docs", "is_bot": False},
                                    {"code": "blog", "is_bot": False},
                                    {"code": "DOCS", "is_bot": False},
                                    {"code": "blog", "is_bot": False},
                                    {"code": "botonly", "is_bot": True},
                                    {"code": "api", "is_bot": False},
                                    {"code": "api", "is_bot": True},
                                ],
                                2,
                            ],
                            "expected": [["blog", 2], ["docs", 2]],
                        },
                        {
                            "name": "k_larger_than_unique_codes",
                            "args": [
                                [
                                    {"code": "zeta", "is_bot": False},
                                    {"code": "alpha", "is_bot": False},
                                    {"code": "alpha", "is_bot": False},
                                ],
                                5,
                            ],
                            "expected": [["alpha", 2], ["zeta", 1]],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "k_zero_returns_empty",
                            "args": [
                                [{"code": "home", "is_bot": False}],
                                0,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "all_bot_clicks_excluded",
                            "args": [
                                [
                                    {"code": "a", "is_bot": True},
                                    {"code": "b", "is_bot": True},
                                ],
                                3,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "ascii_lex_tie_break",
                            "args": [
                                [
                                    {"code": "link10", "is_bot": False},
                                    {"code": "link2", "is_bot": False},
                                    {"code": "link1", "is_bot": False},
                                    {"code": "top", "is_bot": False},
                                    {"code": " TOP ", "is_bot": False},
                                ],
                                3,
                            ],
                            "expected": [["top", 2], ["link1", 1], ["link10", 1]],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + U log U)", "space": "O(U)"},
                    "hint_ladder": [
                        "Guard `k <= 0` up front, then loop over `click_events` skipping any event with `is_bot == True`.",
                        "Aggregate counts in a dictionary/Map keyed by `code.strip().lower()`.",
                        "Sort `(code, count)` entries by `(-count, code)` and slice the first `k` pairs.",
                    ],
                    "hint_ladder_zh": [
                        "先特判 `k <= 0` 返回 `[]`，然后遍历事件跳过 `is_bot` 为真的记录。",
                        "以 `code.strip().lower()` 为键，在哈希表中累加点击次数。",
                        "按 `(-count, code)` 排序后截取前 `k` 项返回 `[code, count]`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Bot Filtering & Per-User Cooldown Click Deduplication",
                    "title_zh": "Part 3：基于冷却窗口的用户点击防刷去重",
                    "prompt_markdown_en": """### Background
To prevent users from inflating link metrics by rapidly double-clicking or refreshing, your shortener applies a per-`(user_id, code)` cooldown window in addition to bot filtering.

### Problem Statement
Write `count_unique_clicks(click_events, cooldown_sec)` (JS/TS: `countUniqueClicks(clickEvents, cooldownSec)`) that returns `{code: unique_click_count}`.

Each event in `click_events` has the shape:
```json
{
  "code": "promo",
  "user_id": "u1",
  "timestamp": 100,
  "is_bot": false
}
```

Rules:
1. Ignore all events where `is_bot` is `True` (`true`). Normalize `code` by trimming whitespace and converting to lowercase.
2. `click_events` may arrive **out of chronological order**. Process remaining non-bot events in ascending `timestamp` order.
3. For each `(user_id, code)` pair, track `last_counted_ts`, the timestamp of the most recent **counted** click:
   - If `(user_id, code)` has never been counted before, **or** `timestamp - last_counted_ts >= cooldown_sec`, count this click (`counts[code] += 1`) and update `last_counted_ts = timestamp`.
   - Otherwise (`timestamp - last_counted_ts < cooldown_sec`), ignore the click and **do not** update `last_counted_ts`. Only counted clicks reset the cooldown window.
4. Return `{code: unique_click_count}` including only codes with at least 1 counted click.

### Constraints & Notes
- `cooldown_sec` is a non-negative integer (`cooldown_sec >= 0`).
- Cooldowns are independent across different users and across different short codes.

### Example
```text
cooldown_sec = 60
events = [
  {"code": "promo", "user_id": "u1", "timestamp": 100, "is_bot": false}, // counted (last=100)
  {"code": "promo", "user_id": "u1", "timestamp": 130, "is_bot": false}, // 130-100 < 60, ignored (last stays 100)
  {"code": "promo", "user_id": "u1", "timestamp": 159, "is_bot": false}, // 159-100 < 60, ignored (last stays 100)
  {"code": "promo", "user_id": "u1", "timestamp": 160, "is_bot": false}, // 160-100 == 60, counted (last=160)
  {"code": "promo", "user_id": "u2", "timestamp": 110, "is_bot": false}  // counted (different user)
]
Output: {"promo": 3}
```""",
                    "prompt_markdown_zh": """### 背景
为防止用户快速双击或刷屏导致短链点击量虚高，系统在过滤爬虫的基础上，针对每个 `(user_id, code)` 维度增加了冷却去重窗口。

### 题目要求
实现 `count_unique_clicks(click_events, cooldown_sec)`（JS/TS 为 `countUniqueClicks(clickEvents, cooldownSec)`），返回 `{code: unique_click_count}`。

每条事件包含字段：`code`、`user_id`、`timestamp`（整数秒）、`is_bot`（布尔值）。

处理规则：
1. 过滤掉所有 `is_bot` 为 `True`（`true`）的事件，并将 `code` 去首尾空白转小写。
2. 输入事件**不保证按时间有序**，必须先按 `timestamp` 升序排列后再依次处理。
3. 针对每个 `(user_id, code)` 维护最近一次**被计入有效统计**的点击时间戳 `last_counted_ts`：
   - 若该 `(user_id, code)` 尚无有效点击，**或者** `timestamp - last_counted_ts >= cooldown_sec`，则计为有效点击（`counts[code] += 1`）并更新 `last_counted_ts = timestamp`。
   - 否则（`timestamp - last_counted_ts < cooldown_sec`）视为防刷重复点击，直接忽略，且**不更新** `last_counted_ts`（只有被计入的点击才会重置冷却时间）。
4. 返回 `{code: unique_click_count}`，仅包含有效点击数至少为 1 的短码。

### 示例
冷却时间 `60` 秒，同一用户对 `"promo"` 在 `100, 130, 159, 160` 点击：`100` 计入，`130` 与 `159` 被忽略且不重置冷却，`160 - 100 == 60` 再次计入。""",
                    "glossary_en": {
                        "cooldown window": "Minimum elapsed time required after a counted click before another click from the same user on the same link is counted.",
                        "out-of-order ingestion": "Distributed log pipelines often deliver events slightly out of timestamp order, requiring explicit chronological sorting.",
                    },
                    "glossary_zh": {
                        "冷却窗口 (Cooldown Window)": "同一用户对同一短链产生有效点击后，再次被计入所需等待的最短时间间隔。",
                        "乱序日志到达 (Out-of-Order Ingestion)": "分布式日志收集常导致事件未严格按时间戳排序，需先排序再执行状态判定。",
                    },
                    "reading_traps": [
                        "Sort non-bot events by `timestamp` ascending before evaluating cooldowns",
                        "Do NOT update `last_counted_ts` when a click is ignored within cooldown",
                        "Boundary check: `timestamp - last_counted_ts >= cooldown_sec` IS counted (`<` is ignored)",
                        "Track cooldown state per `(user_id, code)` pair, not globally per user or per code",
                    ],
                    "entry_function": {
                        "python": "count_unique_clicks",
                        "javascript": "countUniqueClicks",
                        "typescript": "countUniqueClicks",
                    },
                    "starter_code": {
                        "python": """def count_unique_clicks(click_events: list[dict], cooldown_sec: int) -> dict[str, int]:
    # Write your solution here
    pass
""",
                        "javascript": """function countUniqueClicks(clickEvents, cooldownSec) {
  // Write your solution here
}
""",
                        "typescript": """function countUniqueClicks(
  clickEvents: Array<{ code: string; user_id: string; timestamp: number; is_bot: boolean }>,
  cooldownSec: number
): Record<string, number> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def count_unique_clicks(click_events: list[dict], cooldown_sec: int) -> dict[str, int]:
    valid = [
        (int(ev["timestamp"]), ev["user_id"], ev["code"].strip().lower())
        for ev in click_events
        if not ev.get("is_bot")
    ]
    valid.sort(key=lambda item: item[0])

    last_counted: dict[tuple[str, str], int] = {}
    counts: dict[str, int] = {}

    for ts, user_id, code in valid:
        key = (user_id, code)
        if key not in last_counted or ts - last_counted[key] >= cooldown_sec:
            last_counted[key] = ts
            counts[code] = counts.get(code, 0) + 1

    return counts
""",
                        "javascript": """function countUniqueClicks(clickEvents, cooldownSec) {
  const valid = [];
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    valid.push({
      ts: ev.timestamp,
      userId: ev.user_id,
      code: ev.code.trim().toLowerCase(),
    });
  }
  valid.sort((a, b) => a.ts - b.ts);

  const lastCounted = new Map();
  const counts = {};

  for (const ev of valid) {
    const key = ev.userId + "\\0" + ev.code;
    if (!lastCounted.has(key) || ev.ts - lastCounted.get(key) >= cooldownSec) {
      lastCounted.set(key, ev.ts);
      counts[ev.code] = (counts[ev.code] || 0) + 1;
    }
  }

  return counts;
}
""",
                        "typescript": """function countUniqueClicks(
  clickEvents: Array<{ code: string; user_id: string; timestamp: number; is_bot: boolean }>,
  cooldownSec: number
): Record<string, number> {
  const valid: Array<{ ts: number; userId: string; code: string }> = [];
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    valid.push({
      ts: ev.timestamp,
      userId: ev.user_id,
      code: ev.code.trim().toLowerCase(),
    });
  }
  valid.sort((a, b) => a.ts - b.ts);

  const lastCounted = new Map<string, number>();
  const counts: Record<string, number> = {};

  for (const ev of valid) {
    const key = ev.userId + "\\0" + ev.code;
    const prev = lastCounted.get(key);
    if (prev === undefined || ev.ts - prev >= cooldownSec) {
      lastCounted.set(key, ev.ts);
      counts[ev.code] = (counts[ev.code] || 0) + 1;
    }
  }

  return counts;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "cooldown_only_reset_by_counted_clicks",
                            "args": [
                                [
                                    {"code": "promo", "user_id": "u1", "timestamp": 100, "is_bot": False},
                                    {"code": "promo", "user_id": "u1", "timestamp": 130, "is_bot": False},
                                    {"code": "promo", "user_id": "u1", "timestamp": 159, "is_bot": False},
                                    {"code": "promo", "user_id": "u1", "timestamp": 160, "is_bot": False},
                                    {"code": "promo", "user_id": "u2", "timestamp": 110, "is_bot": False},
                                    {"code": "promo", "user_id": "u1", "timestamp": 165, "is_bot": True},
                                ],
                                60,
                            ],
                            "expected": {"promo": 3},
                        },
                        {
                            "name": "unsorted_timestamps_and_multiple_codes",
                            "args": [
                                [
                                    {"code": "DOCS", "user_id": "u1", "timestamp": 200, "is_bot": False},
                                    {"code": "docs", "user_id": "u1", "timestamp": 170, "is_bot": False},
                                    {"code": "docs", "user_id": "u1", "timestamp": 185, "is_bot": False},
                                    {"code": "blog", "user_id": "u1", "timestamp": 175, "is_bot": False},
                                ],
                                30,
                            ],
                            "expected": {"docs": 2, "blog": 1},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "zero_cooldown_counts_all_non_bot",
                            "args": [
                                [
                                    {"code": "sale", "user_id": "u1", "timestamp": 10, "is_bot": False},
                                    {"code": "sale", "user_id": "u1", "timestamp": 10, "is_bot": False},
                                    {"code": "sale", "user_id": "u1", "timestamp": 10, "is_bot": False},
                                    {"code": "sale", "user_id": "u1", "timestamp": 10, "is_bot": True},
                                ],
                                0,
                            ],
                            "expected": {"sale": 3},
                        },
                        {
                            "name": "same_timestamp_dedup_positive_cooldown",
                            "args": [
                                [
                                    {"code": "a", "user_id": "u1", "timestamp": 50, "is_bot": False},
                                    {"code": "a", "user_id": "u1", "timestamp": 50, "is_bot": False},
                                    {"code": "a", "user_id": "u1", "timestamp": 59, "is_bot": False},
                                    {"code": "a", "user_id": "u1", "timestamp": 60, "is_bot": False},
                                ],
                                10,
                            ],
                            "expected": {"a": 2},
                        },
                        {
                            "name": "only_bots_returns_empty",
                            "args": [
                                [
                                    {"code": "x", "user_id": "u1", "timestamp": 5, "is_bot": True},
                                ],
                                30,
                            ],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "First filter out bot events and sort the remaining events by `timestamp` ascending.",
                        "Use a map `last_counted` keyed by `(user_id, normalized_code)` storing the timestamp of the last accepted click.",
                        "Only update `last_counted[key] = ts` and increment `counts[code]` when the key is unseen or `ts - last_counted[key] >= cooldown_sec`.",
                    ],
                    "hint_ladder_zh": [
                        "先过滤掉爬虫事件，并将剩余事件按 `timestamp` 升序排序。",
                        "用 `last_counted` 哈希表记录每个 `(user_id, normalized_code)` 最近一次被计入的点击时间。",
                        "仅当首次出现或 `ts - last_counted[key] >= cooldown_sec` 时才累加计数并更新 `last_counted`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # BACKEND JUNIOR 2: Shopping Cart Pricing, Promo Coupons & Best-Deal Picker
    # =========================================================================
    {
        "slug": "backend-shopping-cart-junior",
        "title": "Shopping Cart Pricing, Promo Coupons & Best-Deal Picker",
        "domain": "backend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Shopping Cart Pricing, Promo Coupons & Best-Deal Picker",
            "title_zh": "电商购物车计价、优惠券叠加与最优满减选择",
            "domain": "backend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Implement an integer-cents shopping cart calculator, a category-aware promo coupon engine, and a best-deal picker that minimizes total payable cents including tiered shipping fees.",
            "summary_zh": "使用整数分实现电商购物车小计汇总、支持排除品类与满减门槛的优惠券计算引擎，以及结合阶梯运费自动筛选最优优惠券的结账模块。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Integer Cents vs Floating-Point Arithmetic for Money",
                    "topic_zh": "金融金额为何必须使用整数分而非浮点数",
                    "prompt_en": "Why do backend e-commerce and billing services represent prices as integer minor units (such as cents) or fixed-point decimals instead of IEEE 754 `float`/`double`? Give a concrete bug example and explain how you handle percentage discount rounding cleanly.",
                    "prompt_zh": "为什么电商与计费后端通常用整数最小货币单位（如美分/分）或定点数（Decimal）表示金额，而不是 IEEE 754 浮点数？请举一个具体出错示例，并说明百分比折扣舍入该如何保持一致。",
                    "key_points": [
                        "Binary floating-point cannot represent many base-10 fractions accurately (`0.1 + 0.2 == 0.30000000000000004`), causing penny drift, broken equality checks, and accounting mismatches",
                        "Integer minor units make addition, subtraction, and quantity multiplication exact across Python, JavaScript, JSON payloads, and SQL integer/bigint columns",
                        "Percentage discounts or taxes must follow an explicit deterministic rounding rule (e.g., integer floor `amount * pct // 100` or half-up) agreed upon by product and finance",
                        "Multi-currency platforms pair minor-unit integers with an ISO currency code because not all currencies have 2 decimal places (e.g., JPY has 0, KWD has 3)",
                    ],
                    "follow_ups": [
                        "What happens in JavaScript if an integer cent total exceeds `Number.MAX_SAFE_INTEGER` (2^53 - 1)?",
                        "If a customer applies one `$10` coupon across 3 items and later refunds 1 item, how should the refund amount be calculated?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Database Transactions & Stock Decrement Consistency",
                    "topic_zh": "下单扣减库存中的数据库事务基础",
                    "prompt_en": "When a customer places an order, your backend inserts into `orders`, inserts into `order_items`, and decrements `stock` in `products`. Why must these operations execute inside a database transaction, and how do you stop two concurrent buyers from overselling the last unit in stock?",
                    "prompt_zh": "当用户下单时，后端需要写入 `orders`、写入 `order_items` 并扣减 `products.stock`。为什么这些操作必须放在同一个数据库事务中？当两个用户同时抢购最后一件商品时，如何避免超卖？",
                    "key_points": [
                        "Transaction atomicity guarantees all-or-nothing writes: if stock is insufficient or an insert fails, the entire order rolls back cleanly without orphan records",
                        "A naive read-then-write (`SELECT stock`, check in app memory, `UPDATE stock = old - qty`) suffers from race conditions and overselling under concurrency",
                        "Use an atomic conditional update (`UPDATE products SET stock = stock - :qty WHERE sku = :sku AND stock >= :qty`) and verify 1 row was updated, or lock the product row with `SELECT ... FOR UPDATE`",
                        "Add a database `CHECK (stock >= 0)` constraint as a safety net against application bugs",
                    ],
                    "follow_ups": [
                        "Why is calling an external payment gateway HTTP API while holding a database row lock dangerous?",
                        "How does optimistic concurrency control (conditional update or version column) compare with `SELECT ... FOR UPDATE`?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Cart Line Normalization & Subtotal Calculation",
                    "title_zh": "Part 1：购物车商品归并与整数分小计计算",
                    "prompt_markdown_en": """### Background
A storefront checkout API receives raw cart line items from the client. Before pricing or applying promotions, you must sanitize unknown SKUs, filter invalid quantities, merge duplicate SKU entries, and compute the subtotal in integer cents.

### Problem Statement
Write `compute_cart_subtotal(catalog, cart_items)` (JS/TS: `computeCartSubtotal(catalog, cartItems)`):
- `catalog`: dict mapping `sku` -> `{"price_cents": int, "category": str}`
- `cart_items`: list of dicts `{"sku": str, "qty": int}`

Rules:
1. Ignore any cart item whose `sku` is not present in `catalog` **or** whose `qty <= 0`.
2. If the same valid `sku` appears multiple times in `cart_items`, merge its quantities by summing all of its valid (`qty > 0`) entries.
3. Compute:
   - `"merged_items"`: dict `{sku: total_qty}` containing only valid SKUs with `total_qty > 0`
   - `"total_units"`: integer sum of quantities across all valid items
   - `"subtotal_cents"`: integer sum of `catalog[sku]["price_cents"] * total_qty`

Return:
```json
{
  "merged_items": {"mug": 3, "tea": 1},
  "total_units": 4,
  "subtotal_cents": 4550
}
```

### Constraints & Notes
- All prices in `catalog` are non-negative integers (`price_cents >= 0`).
- If no valid cart items exist, return `{"merged_items": {}, "total_units": 0, "subtotal_cents": 0}`.

### Example
```text
catalog = {
  "mug": {"price_cents": 1250, "category": "home"},
  "tea": {"price_cents": 800, "category": "grocery"}
}
cart_items = [
  {"sku": "mug", "qty": 2},
  {"sku": "tea", "qty": 1},
  {"sku": "mug", "qty": 1},
  {"sku": "unknown", "qty": 5},
  {"sku": "tea", "qty": 0},
  {"sku": "mug", "qty": -2}
]
Output: {"merged_items": {"mug": 3, "tea": 1}, "total_units": 4, "subtotal_cents": 4550}
```""",
                    "prompt_markdown_zh": """### 背景
电商结账接口收到前端提交的原始购物车明细。在进行优惠与运费计算之前，需要先过滤无效 SKU 与非正数数量，合并重复的 SKU 条目，并以整数分计算购物车小计。

### 题目要求
实现 `compute_cart_subtotal(catalog, cart_items)`（JS/TS 为 `computeCartSubtotal(catalog, cartItems)`）：
- `catalog`：字典 `{sku: {"price_cents": int, "category": str}}`
- `cart_items`：列表，每项为 `{"sku": str, "qty": int}`

处理规则：
1. 忽略所有 `sku` 不在 `catalog` 中，**或** `qty <= 0` 的条目。
2. 同一个有效 `sku` 若出现多次，将其所有 `qty > 0` 的数量相加合并。
3. 计算并返回：
   - `"merged_items"`：`{sku: total_qty}`（仅包含有效商品）
   - `"total_units"`：所有有效商品的总件数（整数）
   - `"subtotal_cents"`：整数分小计 `sum(catalog[sku]["price_cents"] * total_qty)`

若没有任何有效商品，返回 `{"merged_items": {}, "total_units": 0, "subtotal_cents": 0}`。""",
                    "glossary_en": {
                        "SKU": "Stock Keeping Unit — a unique product identifier used to look up price and category in the catalog.",
                        "minor units (cents)": "Representing currency as integer cents (e.g., `$12.50` -> `1250`) to eliminate floating-point drift.",
                    },
                    "glossary_zh": {
                        "SKU（库存量单位）": "唯一标识商品规格的编码，用于在商品目录中查询价格与品类。",
                        "整数分 (Cents)": "用整数最小货币单位表示金额（如 `$12.50` 记为 `1250`），彻底避免浮点误差。",
                    },
                    "reading_traps": [
                        "Ignore individual entries with `qty <= 0` rather than subtracting negative quantities from earlier positive entries",
                        "Ignore unknown SKUs not present in `catalog`",
                        "Free promotional items (`price_cents == 0`) are still valid items and count toward `merged_items` and `total_units`",
                    ],
                    "entry_function": {
                        "python": "compute_cart_subtotal",
                        "javascript": "computeCartSubtotal",
                        "typescript": "computeCartSubtotal",
                    },
                    "starter_code": {
                        "python": """def compute_cart_subtotal(catalog: dict[str, dict], cart_items: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function computeCartSubtotal(catalog, cartItems) {
  // Write your solution here
}
""",
                        "typescript": """function computeCartSubtotal(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>
): { merged_items: Record<string, number>; total_units: number; subtotal_cents: number } {
  // Write your solution here
  return { merged_items: {}, total_units: 0, subtotal_cents: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def compute_cart_subtotal(catalog: dict[str, dict], cart_items: list[dict]) -> dict:
    merged_items: dict[str, int] = {}
    for item in cart_items:
        sku = item["sku"]
        qty = int(item["qty"])
        if sku not in catalog or qty <= 0:
            continue
        merged_items[sku] = merged_items.get(sku, 0) + qty

    total_units = 0
    subtotal_cents = 0
    for sku, qty in merged_items.items():
        total_units += qty
        subtotal_cents += int(catalog[sku]["price_cents"]) * qty

    return {
        "merged_items": merged_items,
        "total_units": total_units,
        "subtotal_cents": subtotal_cents,
    }
""",
                        "javascript": """function computeCartSubtotal(catalog, cartItems) {
  const mergedItems = {};
  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    mergedItems[sku] = (mergedItems[sku] || 0) + qty;
  }

  let totalUnits = 0;
  let subtotalCents = 0;
  for (const sku of Object.keys(mergedItems)) {
    const qty = mergedItems[sku];
    totalUnits += qty;
    subtotalCents += catalog[sku].price_cents * qty;
  }

  return {
    merged_items: mergedItems,
    total_units: totalUnits,
    subtotal_cents: subtotalCents,
  };
}
""",
                        "typescript": """function computeCartSubtotal(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>
): { merged_items: Record<string, number>; total_units: number; subtotal_cents: number } {
  const mergedItems: Record<string, number> = {};
  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    mergedItems[sku] = (mergedItems[sku] || 0) + qty;
  }

  let totalUnits = 0;
  let subtotalCents = 0;
  for (const sku of Object.keys(mergedItems)) {
    const qty = mergedItems[sku];
    totalUnits += qty;
    subtotalCents += catalog[sku].price_cents * qty;
  }

  return {
    merged_items: mergedItems,
    total_units: totalUnits,
    subtotal_cents: subtotalCents,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "merge_duplicates_and_ignore_invalid",
                            "args": [
                                {
                                    "mug": {"price_cents": 1250, "category": "home"},
                                    "tea": {"price_cents": 800, "category": "grocery"},
                                },
                                [
                                    {"sku": "mug", "qty": 2},
                                    {"sku": "tea", "qty": 1},
                                    {"sku": "mug", "qty": 1},
                                    {"sku": "unknown", "qty": 5},
                                    {"sku": "tea", "qty": 0},
                                    {"sku": "mug", "qty": -2},
                                ],
                            ],
                            "expected": {
                                "merged_items": {"mug": 3, "tea": 1},
                                "total_units": 4,
                                "subtotal_cents": 4550,
                            },
                        },
                        {
                            "name": "all_invalid_cart_items",
                            "args": [
                                {"mug": {"price_cents": 1250, "category": "home"}},
                                [
                                    {"sku": "ghost", "qty": 2},
                                    {"sku": "mug", "qty": 0},
                                ],
                            ],
                            "expected": {
                                "merged_items": {},
                                "total_units": 0,
                                "subtotal_cents": 0,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "single_item_bulk_quantity",
                            "args": [
                                {"pen": {"price_cents": 199, "category": "office"}},
                                [{"sku": "pen", "qty": 100}],
                            ],
                            "expected": {
                                "merged_items": {"pen": 100},
                                "total_units": 100,
                                "subtotal_cents": 19900,
                            },
                        },
                        {
                            "name": "empty_cart",
                            "args": [
                                {"pen": {"price_cents": 199, "category": "office"}},
                                [],
                            ],
                            "expected": {
                                "merged_items": {},
                                "total_units": 0,
                                "subtotal_cents": 0,
                            },
                        },
                        {
                            "name": "zero_price_promo_item_retained",
                            "args": [
                                {
                                    "sticker": {"price_cents": 0, "category": "promo"},
                                    "book": {"price_cents": 1599, "category": "books"},
                                },
                                [
                                    {"sku": "sticker", "qty": 2},
                                    {"sku": "book", "qty": 2},
                                ],
                            ],
                            "expected": {
                                "merged_items": {"sticker": 2, "book": 2},
                                "total_units": 4,
                                "subtotal_cents": 3198,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(U)"},
                    "hint_ladder": [
                        "Iterate through `cart_items` and skip any entry where `sku` is missing from `catalog` or `qty <= 0`.",
                        "Accumulate merged quantities in a dictionary `merged_items[sku] += qty`.",
                        "Loop over `merged_items` to sum `total_units` and `price_cents * qty`.",
                    ],
                    "hint_ladder_zh": [
                        "遍历 `cart_items`，跳过不在 `catalog` 中或 `qty <= 0` 的条目。",
                        "在字典 `merged_items` 中按 `sku` 累加数量。",
                        "遍历 `merged_items` 汇总 `total_units` 与整数分 `subtotal_cents`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Promo Coupon Eligibility & Discount Calculation",
                    "title_zh": "Part 2：优惠券资格校验与品类排除折扣计算",
                    "prompt_markdown_en": """### Background
Marketing launches promo coupons that exclude specific product categories (such as gift cards) and require a minimum eligible spend.

### Problem Statement
Write `apply_coupon(catalog, cart_items, coupon)` (JS/TS: `applyCoupon(catalog, cartItems, coupon)`) where `coupon` has the shape:
```json
{
  "code": "SAVE15",
  "type": "percent",
  "value": 15,
  "min_spend_cents": 1500,
  "excluded_categories": ["gift_card"]
}
```

Rules:
1. Normalize valid cart items using the exact same rules as Part 1 (ignore unknown SKUs and `qty <= 0`, merge duplicate SKUs) and compute `subtotal_cents`.
2. Compute `eligible_subtotal_cents`: the sum of `price_cents * qty` across valid items whose `catalog[sku]["category"]` is **not** in `coupon["excluded_categories"]`.
3. **Eligibility check**: the coupon can be applied if and only if `eligible_subtotal_cents > 0` **and** `eligible_subtotal_cents >= coupon["min_spend_cents"]`.
   - If not eligible: `applied = False`, `discount_cents = 0`.
4. **Discount calculation** (when eligible, `applied = True`):
   - If `coupon["type"] == "percent"`: `discount_cents = (eligible_subtotal_cents * coupon["value"]) // 100` (integer floor division), capped at `eligible_subtotal_cents`.
   - If `coupon["type"] == "fixed"`: `discount_cents = min(coupon["value"], eligible_subtotal_cents)`.
5. `final_subtotal_cents = subtotal_cents - discount_cents`.

Return:
```json
{
  "applied": true,
  "subtotal_cents": 6999,
  "eligible_subtotal_cents": 1999,
  "discount_cents": 299,
  "final_subtotal_cents": 6700
}
```

### Constraints & Notes
- `coupon["value"]` is a positive integer (`1 <= value <= 100` for `"percent"`, `value > 0` for `"fixed"`).
- `min_spend_cents` is a non-negative integer and is checked against `eligible_subtotal_cents` (NOT total `subtotal_cents`).

### Example
```text
shirt ($19.99, apparel) + gift card ($50.00, gift_card), SAVE15 (15% off, min 1500, excludes gift_card):
subtotal_cents = 6999, eligible_subtotal_cents = 1999 >= 1500
discount_cents = (1999 * 15) // 100 = 299
final_subtotal_cents = 6999 - 299 = 6700
```""",
                    "prompt_markdown_zh": """### 背景
运营团队推出促销优惠券，支持百分比折扣或固定立减金额，同时要求排除特定品类（如礼品卡）并满足最低可用消费门槛。

### 题目要求
实现 `apply_coupon(catalog, cart_items, coupon)`（JS/TS 为 `applyCoupon(catalog, cartItems, coupon)`），其中 `coupon` 结构为：
```json
{
  "code": "SAVE15",
  "type": "percent",
  "value": 15,
  "min_spend_cents": 1500,
  "excluded_categories": ["gift_card"]
}
```

处理规则：
1. 按 Part 1 相同规则清洗并归并有效商品，计算总小计 `subtotal_cents`。
2. 计算符合优惠条件的商品小计 `eligible_subtotal_cents`：仅汇总 `catalog[sku]["category"]` **不在** `coupon["excluded_categories"]` 中的有效商品金额。
3. **门槛校验**：当且仅当 `eligible_subtotal_cents > 0` **且** `eligible_subtotal_cents >= coupon["min_spend_cents"]` 时优惠券生效（`applied = True`）；否则 `applied = False` 且 `discount_cents = 0`。
4. **折扣计算**（生效时）：
   - `"percent"`：采用整数向下取整 `discount_cents = (eligible_subtotal_cents * coupon["value"]) // 100`，且不超过 `eligible_subtotal_cents`。
   - `"fixed"`：`discount_cents = min(coupon["value"], eligible_subtotal_cents)`。
5. `final_subtotal_cents = subtotal_cents - discount_cents`。

返回包含 `applied`、`subtotal_cents`、`eligible_subtotal_cents`、`discount_cents`、`final_subtotal_cents` 的字典。

### 注意
`min_spend_cents` 是与 **排除受限品类后的** `eligible_subtotal_cents` 比较，而不是与整单 `subtotal_cents` 比较。""",
                    "glossary_en": {
                        "eligible subtotal": "Total price in cents of cart items that are not in any excluded category of the coupon.",
                        "integer floor division": "Truncating fractional cents downward via `// 100` in Python or `Math.floor(x / 100)` in JS/TS.",
                    },
                    "glossary_zh": {
                        "符合条件小计 (Eligible Subtotal)": "购物车中未被优惠券排除品类的有效商品金额总和（整数分）。",
                        "整数向下取整 (Floor Division)": "百分比折扣通过 Python `// 100` 或 JS/TS `Math.floor(x / 100)` 舍去不足 1 分的小数部分。",
                    },
                    "reading_traps": [
                        "Compare `min_spend_cents` against `eligible_subtotal_cents`, NOT total `subtotal_cents`",
                        "If all items are excluded (`eligible_subtotal_cents == 0`), the coupon is NOT applied even when `min_spend_cents == 0`",
                        "Cap fixed discounts at `eligible_subtotal_cents`, not `subtotal_cents`, so excluded items are never discounted",
                        "Use integer floor division (`Math.floor` in JS/TS, `//` in Python) for percent discounts",
                    ],
                    "entry_function": {
                        "python": "apply_coupon",
                        "javascript": "applyCoupon",
                        "typescript": "applyCoupon",
                    },
                    "starter_code": {
                        "python": """def apply_coupon(catalog: dict[str, dict], cart_items: list[dict], coupon: dict) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function applyCoupon(catalog, cartItems, coupon) {
  // Write your solution here
}
""",
                        "typescript": """function applyCoupon(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>,
  coupon: {
    code: string;
    type: string;
    value: number;
    min_spend_cents: number;
    excluded_categories: string[];
  }
): {
  applied: boolean;
  subtotal_cents: number;
  eligible_subtotal_cents: number;
  discount_cents: number;
  final_subtotal_cents: number;
} {
  // Write your solution here
  return {
    applied: false,
    subtotal_cents: 0,
    eligible_subtotal_cents: 0,
    discount_cents: 0,
    final_subtotal_cents: 0,
  };
}
""",
                    },
                    "reference_solution": {
                        "python": """def apply_coupon(catalog: dict[str, dict], cart_items: list[dict], coupon: dict) -> dict:
    excluded = set(coupon.get("excluded_categories") or [])
    subtotal_cents = 0
    eligible_subtotal_cents = 0

    for item in cart_items:
        sku = item["sku"]
        qty = int(item["qty"])
        if sku not in catalog or qty <= 0:
            continue
        info = catalog[sku]
        line_cents = int(info["price_cents"]) * qty
        subtotal_cents += line_cents
        if info["category"] not in excluded:
            eligible_subtotal_cents += line_cents

    min_spend = int(coupon.get("min_spend_cents", 0))
    if eligible_subtotal_cents == 0 or eligible_subtotal_cents < min_spend:
        return {
            "applied": False,
            "subtotal_cents": subtotal_cents,
            "eligible_subtotal_cents": eligible_subtotal_cents,
            "discount_cents": 0,
            "final_subtotal_cents": subtotal_cents,
        }

    coupon_type = coupon["type"]
    value = int(coupon["value"])
    if coupon_type == "percent":
        discount_cents = min((eligible_subtotal_cents * value) // 100, eligible_subtotal_cents)
    elif coupon_type == "fixed":
        discount_cents = min(value, eligible_subtotal_cents)
    else:
        discount_cents = 0

    return {
        "applied": True,
        "subtotal_cents": subtotal_cents,
        "eligible_subtotal_cents": eligible_subtotal_cents,
        "discount_cents": discount_cents,
        "final_subtotal_cents": subtotal_cents - discount_cents,
    }
""",
                        "javascript": """function applyCoupon(catalog, cartItems, coupon) {
  const excluded = new Set(coupon.excluded_categories || []);
  let subtotalCents = 0;
  let eligibleSubtotalCents = 0;

  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    const info = catalog[sku];
    const lineCents = info.price_cents * qty;
    subtotalCents += lineCents;
    if (!excluded.has(info.category)) {
      eligibleSubtotalCents += lineCents;
    }
  }

  const minSpend = coupon.min_spend_cents || 0;
  if (eligibleSubtotalCents === 0 || eligibleSubtotalCents < minSpend) {
    return {
      applied: false,
      subtotal_cents: subtotalCents,
      eligible_subtotal_cents: eligibleSubtotalCents,
      discount_cents: 0,
      final_subtotal_cents: subtotalCents,
    };
  }

  let discountCents = 0;
  if (coupon.type === "percent") {
    discountCents = Math.min(
      Math.floor((eligibleSubtotalCents * coupon.value) / 100),
      eligibleSubtotalCents
    );
  } else if (coupon.type === "fixed") {
    discountCents = Math.min(coupon.value, eligibleSubtotalCents);
  }

  return {
    applied: true,
    subtotal_cents: subtotalCents,
    eligible_subtotal_cents: eligibleSubtotalCents,
    discount_cents: discountCents,
    final_subtotal_cents: subtotalCents - discountCents,
  };
}
""",
                        "typescript": """function applyCoupon(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>,
  coupon: {
    code: string;
    type: string;
    value: number;
    min_spend_cents: number;
    excluded_categories: string[];
  }
): {
  applied: boolean;
  subtotal_cents: number;
  eligible_subtotal_cents: number;
  discount_cents: number;
  final_subtotal_cents: number;
} {
  const excluded = new Set<string>(coupon.excluded_categories || []);
  let subtotalCents = 0;
  let eligibleSubtotalCents = 0;

  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    const info = catalog[sku];
    const lineCents = info.price_cents * qty;
    subtotalCents += lineCents;
    if (!excluded.has(info.category)) {
      eligibleSubtotalCents += lineCents;
    }
  }

  const minSpend = coupon.min_spend_cents || 0;
  if (eligibleSubtotalCents === 0 || eligibleSubtotalCents < minSpend) {
    return {
      applied: false,
      subtotal_cents: subtotalCents,
      eligible_subtotal_cents: eligibleSubtotalCents,
      discount_cents: 0,
      final_subtotal_cents: subtotalCents,
    };
  }

  let discountCents = 0;
  if (coupon.type === "percent") {
    discountCents = Math.min(
      Math.floor((eligibleSubtotalCents * coupon.value) / 100),
      eligibleSubtotalCents
    );
  } else if (coupon.type === "fixed") {
    discountCents = Math.min(coupon.value, eligibleSubtotalCents);
  }

  return {
    applied: true,
    subtotal_cents: subtotalCents,
    eligible_subtotal_cents: eligibleSubtotalCents,
    discount_cents: discountCents,
    final_subtotal_cents: subtotalCents - discountCents,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "percent_coupon_with_excluded_category_and_floor",
                            "args": [
                                {
                                    "shirt": {"price_cents": 1999, "category": "apparel"},
                                    "gc": {"price_cents": 5000, "category": "gift_card"},
                                },
                                [
                                    {"sku": "shirt", "qty": 1},
                                    {"sku": "gc", "qty": 1},
                                ],
                                {
                                    "code": "SAVE15",
                                    "type": "percent",
                                    "value": 15,
                                    "min_spend_cents": 1500,
                                    "excluded_categories": ["gift_card"],
                                },
                            ],
                            "expected": {
                                "applied": True,
                                "subtotal_cents": 6999,
                                "eligible_subtotal_cents": 1999,
                                "discount_cents": 299,
                                "final_subtotal_cents": 6700,
                            },
                        },
                        {
                            "name": "fixed_coupon_capped_at_eligible_subtotal",
                            "args": [
                                {
                                    "socks": {"price_cents": 700, "category": "apparel"},
                                    "gc": {"price_cents": 2000, "category": "gift_card"},
                                },
                                [
                                    {"sku": "socks", "qty": 1},
                                    {"sku": "gc", "qty": 1},
                                ],
                                {
                                    "code": "TENOFF",
                                    "type": "fixed",
                                    "value": 1000,
                                    "min_spend_cents": 500,
                                    "excluded_categories": ["gift_card"],
                                },
                            ],
                            "expected": {
                                "applied": True,
                                "subtotal_cents": 2700,
                                "eligible_subtotal_cents": 700,
                                "discount_cents": 700,
                                "final_subtotal_cents": 2000,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "below_min_spend_after_exclusions",
                            "args": [
                                {
                                    "socks": {"price_cents": 700, "category": "apparel"},
                                    "gc": {"price_cents": 5000, "category": "gift_card"},
                                },
                                [
                                    {"sku": "socks", "qty": 1},
                                    {"sku": "gc", "qty": 1},
                                ],
                                {
                                    "code": "BIG20",
                                    "type": "percent",
                                    "value": 20,
                                    "min_spend_cents": 2000,
                                    "excluded_categories": ["gift_card"],
                                },
                            ],
                            "expected": {
                                "applied": False,
                                "subtotal_cents": 5700,
                                "eligible_subtotal_cents": 700,
                                "discount_cents": 0,
                                "final_subtotal_cents": 5700,
                            },
                        },
                        {
                            "name": "all_items_excluded_with_zero_min_spend",
                            "args": [
                                {"gc": {"price_cents": 2500, "category": "gift_card"}},
                                [{"sku": "gc", "qty": 1}],
                                {
                                    "code": "ANY5",
                                    "type": "fixed",
                                    "value": 500,
                                    "min_spend_cents": 0,
                                    "excluded_categories": ["gift_card"],
                                },
                            ],
                            "expected": {
                                "applied": False,
                                "subtotal_cents": 2500,
                                "eligible_subtotal_cents": 0,
                                "discount_cents": 0,
                                "final_subtotal_cents": 2500,
                            },
                        },
                        {
                            "name": "exact_min_spend_boundary_with_duplicates",
                            "args": [
                                {"tea": {"price_cents": 500, "category": "grocery"}},
                                [
                                    {"sku": "tea", "qty": 2},
                                    {"sku": "tea", "qty": 2},
                                    {"sku": "bad", "qty": 3},
                                ],
                                {
                                    "code": "EXACT",
                                    "type": "fixed",
                                    "value": 300,
                                    "min_spend_cents": 2000,
                                    "excluded_categories": [],
                                },
                            ],
                            "expected": {
                                "applied": True,
                                "subtotal_cents": 2000,
                                "eligible_subtotal_cents": 2000,
                                "discount_cents": 300,
                                "final_subtotal_cents": 1700,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N + E)", "space": "O(E)"},
                    "hint_ladder": [
                        "Put `excluded_categories` in a Set and compute `subtotal_cents` and `eligible_subtotal_cents` in a single pass over valid cart items.",
                        "Reject the coupon when `eligible_subtotal_cents == 0` or `eligible_subtotal_cents < min_spend_cents`.",
                        "Compute `discount_cents` using integer floor division for `percent` and `min(value, eligible_subtotal_cents)` for `fixed`.",
                    ],
                    "hint_ladder_zh": [
                        "将 `excluded_categories` 存入集合，在一次遍历中同时累加 `subtotal_cents` 和 `eligible_subtotal_cents`。",
                        "若 `eligible_subtotal_cents == 0` 或小于 `min_spend_cents`，则判定优惠券不生效（折扣为 0）。",
                        "百分比折扣使用整数向下取整，固定满减对 `eligible_subtotal_cents` 取最小值封顶。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Best-Deal Coupon Picker with Tiered Shipping",
                    "title_zh": "Part 3：结合阶梯运费的最优优惠券选择器",
                    "prompt_markdown_en": """### Background
Customers often have several promo coupons in their wallet, and only **one** coupon can be applied per order. Shipping is free only if the **post-discount subtotal** reaches the free-shipping threshold—meaning a small coupon can sometimes cost the customer *more* overall by disqualifying them from free shipping!

### Problem Statement
Write `pick_best_coupon(catalog, cart_items, coupons, shipping_config)` (JS/TS: `pickBestCoupon(catalog, cartItems, coupons, shippingConfig)`):
- `catalog`, `cart_items`: same as Parts 1 & 2
- `coupons`: list of candidate coupon dicts (same schema as Part 2, with unique `code` strings)
- `shipping_config`: `{"free_shipping_threshold_cents": int, "shipping_fee_cents": int}`

Rules:
1. Compute the valid `subtotal_cents`.
2. **Empty valid cart**: if `subtotal_cents == 0`, return:
   `{"best_coupon": None, "subtotal_cents": 0, "discount_cents": 0, "shipping_cents": 0, "total_payable_cents": 0}` (JS/TS `null` for `best_coupon`).
3. **Shipping fee**: given `after_discount = subtotal_cents - discount_cents`:
   - If `after_discount >= free_shipping_threshold_cents`: `shipping_cents = 0`
   - Else: `shipping_cents = shipping_fee_cents`
   - `total_payable_cents = after_discount + shipping_cents`
4. **Selection & tie-breaking**:
   - Compute the no-coupon baseline (`best_coupon = None`, `discount_cents = 0`).
   - Evaluate every coupon in `coupons` using Part 2's eligibility and discount rules (skip ineligible coupons).
   - Pick the option that minimizes `total_payable_cents`:
     - If an eligible coupon produces the **same** `total_payable_cents` as the no-coupon baseline (0 net savings), prefer **no coupon** (`None`/`null`) so the customer does not waste a coupon.
     - If multiple eligible coupons tie for the lowest `total_payable_cents` (strictly below the baseline), pick the coupon with the lexicographically smallest `code` (standard ASCII order).

Return:
```json
{
  "best_coupon": "ALPHA2000",
  "subtotal_cents": 10000,
  "discount_cents": 2000,
  "shipping_cents": 0,
  "total_payable_cents": 8000
}
```

### Example
If subtotal is `5000`, free shipping threshold is `5000`, shipping fee is `800`, and the only coupon gives `500` off:
- No coupon: `5000 + 0 = 5000`
- With coupon: `(5000 - 500) + 800 = 5300`
So the best choice is `best_coupon = None` with `total_payable_cents = 5000`.""",
                    "prompt_markdown_zh": """### 背景
用户钱包中通常有多张候选优惠券，但每笔订单仅限使用 **1 张**。同时免邮门槛按**折后商品小计**判定——有时使用一张小额优惠券反而会跌破免邮门槛，导致实付总额变贵！

### 题目要求
实现 `pick_best_coupon(catalog, cart_items, coupons, shipping_config)`（JS/TS 为 `pickBestCoupon(catalog, cartItems, coupons, shippingConfig)`）：
- `catalog`、`cart_items`：同 Part 1 & 2
- `coupons`：候选优惠券字典列表（结构同 Part 2，`code` 唯一）
- `shipping_config`：`{"free_shipping_threshold_cents": int, "shipping_fee_cents": int}`

处理规则：
1. 计算有效购物车小计 `subtotal_cents`。若 `subtotal_cents == 0`，直接返回 `best_coupon = None`（JS/TS 为 `null`），其余金额均为 `0`。
2. **运费计算**：令折后金额 `after_discount = subtotal_cents - discount_cents`：
   - 若 `after_discount >= free_shipping_threshold_cents`，运费 `shipping_cents = 0`；
   - 否则 `shipping_cents = shipping_fee_cents`；
   - 最终实付 `total_payable_cents = after_discount + shipping_cents`。
3. **最优选择与平局规则**：
   - 先计算不使用优惠券的基准方案（`best_coupon = None`，`discount_cents = 0`）。
   - 依次按 Part 2 规则评估每张可用优惠券（跳过不满足条件的优惠券）。
   - 选择使 `total_payable_cents` **最小**的方案：
     - 若某优惠券最终实付与基准方案**相同**（净节省为 0），优先保留基准方案 `None`（不白白消耗用户优惠券）。
     - 若多张优惠券最终实付相同且严格优于基准方案，选择 `code` 字典序最小（标准 ASCII）的一张。

返回包含 `best_coupon`、`subtotal_cents`、`discount_cents`、`shipping_cents`、`total_payable_cents` 的字典。""",
                    "glossary_en": {
                        "free-shipping threshold": "Minimum post-discount subtotal required to waive the flat shipping fee.",
                        "no-coupon baseline": "The payable total when no coupon is applied, used as the upper bound so a coupon is never chosen if it makes checkout more expensive or saves nothing.",
                    },
                    "glossary_zh": {
                        "免邮门槛 (Free-Shipping Threshold)": "享受免运费所需的最低折后商品小计。",
                        "无券基准方案 (Baseline)": "不使用任何优惠券时的实付总额，确保所选优惠券一定能带来真实净优惠。",
                    },
                    "reading_traps": [
                        "Evaluate free shipping against `subtotal_cents - discount_cents`, NOT pre-discount `subtotal_cents`",
                        "Always compare against the no-coupon baseline—a small discount that triggers shipping can be worse than no coupon",
                        "If a coupon ties the no-coupon baseline, keep `best_coupon = None` (prefer strict improvement over baseline)",
                        "When the valid cart is empty (`subtotal_cents == 0`), `shipping_cents` must be `0`, not `shipping_fee_cents`",
                    ],
                    "entry_function": {
                        "python": "pick_best_coupon",
                        "javascript": "pickBestCoupon",
                        "typescript": "pickBestCoupon",
                    },
                    "starter_code": {
                        "python": """def pick_best_coupon(
    catalog: dict[str, dict],
    cart_items: list[dict],
    coupons: list[dict],
    shipping_config: dict,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function pickBestCoupon(catalog, cartItems, coupons, shippingConfig) {
  // Write your solution here
}
""",
                        "typescript": """function pickBestCoupon(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>,
  coupons: Array<{
    code: string;
    type: string;
    value: number;
    min_spend_cents: number;
    excluded_categories: string[];
  }>,
  shippingConfig: { free_shipping_threshold_cents: number; shipping_fee_cents: number }
): {
  best_coupon: string | null;
  subtotal_cents: number;
  discount_cents: number;
  shipping_cents: number;
  total_payable_cents: number;
} {
  // Write your solution here
  return {
    best_coupon: null,
    subtotal_cents: 0,
    discount_cents: 0,
    shipping_cents: 0,
    total_payable_cents: 0,
  };
}
""",
                    },
                    "reference_solution": {
                        "python": """def pick_best_coupon(
    catalog: dict[str, dict],
    cart_items: list[dict],
    coupons: list[dict],
    shipping_config: dict,
) -> dict:
    category_totals: dict[str, int] = {}
    subtotal_cents = 0
    for item in cart_items:
        sku = item["sku"]
        qty = int(item["qty"])
        if sku not in catalog or qty <= 0:
            continue
        info = catalog[sku]
        line_cents = int(info["price_cents"]) * qty
        subtotal_cents += line_cents
        cat = info["category"]
        category_totals[cat] = category_totals.get(cat, 0) + line_cents

    if subtotal_cents == 0:
        return {
            "best_coupon": None,
            "subtotal_cents": 0,
            "discount_cents": 0,
            "shipping_cents": 0,
            "total_payable_cents": 0,
        }

    threshold = int(shipping_config["free_shipping_threshold_cents"])
    ship_fee = int(shipping_config["shipping_fee_cents"])

    def calc_shipping(after_discount: int) -> int:
        return 0 if after_discount >= threshold else ship_fee

    base_shipping = calc_shipping(subtotal_cents)
    best = {
        "best_coupon": None,
        "subtotal_cents": subtotal_cents,
        "discount_cents": 0,
        "shipping_cents": base_shipping,
        "total_payable_cents": subtotal_cents + base_shipping,
    }

    for coupon in coupons:
        excluded = set(coupon.get("excluded_categories") or [])
        eligible = sum(
            amt for cat, amt in category_totals.items() if cat not in excluded
        )
        min_spend = int(coupon.get("min_spend_cents", 0))
        if eligible == 0 or eligible < min_spend:
            continue

        ctype = coupon["type"]
        val = int(coupon["value"])
        if ctype == "percent":
            discount = min((eligible * val) // 100, eligible)
        elif ctype == "fixed":
            discount = min(val, eligible)
        else:
            discount = 0

        after_discount = subtotal_cents - discount
        shipping = calc_shipping(after_discount)
        total = after_discount + shipping
        code = coupon["code"]

        if total < best["total_payable_cents"] or (
            total == best["total_payable_cents"]
            and best["best_coupon"] is not None
            and code < best["best_coupon"]
        ):
            best = {
                "best_coupon": code,
                "subtotal_cents": subtotal_cents,
                "discount_cents": discount,
                "shipping_cents": shipping,
                "total_payable_cents": total,
            }

    return best
""",
                        "javascript": """function pickBestCoupon(catalog, cartItems, coupons, shippingConfig) {
  const categoryTotals = {};
  let subtotalCents = 0;

  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    const info = catalog[sku];
    const lineCents = info.price_cents * qty;
    subtotalCents += lineCents;
    categoryTotals[info.category] = (categoryTotals[info.category] || 0) + lineCents;
  }

  if (subtotalCents === 0) {
    return {
      best_coupon: null,
      subtotal_cents: 0,
      discount_cents: 0,
      shipping_cents: 0,
      total_payable_cents: 0,
    };
  }

  const threshold = shippingConfig.free_shipping_threshold_cents;
  const shipFee = shippingConfig.shipping_fee_cents;
  const calcShipping = (afterDiscount) => (afterDiscount >= threshold ? 0 : shipFee);

  const baseShipping = calcShipping(subtotalCents);
  let best = {
    best_coupon: null,
    subtotal_cents: subtotalCents,
    discount_cents: 0,
    shipping_cents: baseShipping,
    total_payable_cents: subtotalCents + baseShipping,
  };

  for (const coupon of coupons) {
    const excluded = new Set(coupon.excluded_categories || []);
    let eligible = 0;
    for (const cat of Object.keys(categoryTotals)) {
      if (!excluded.has(cat)) {
        eligible += categoryTotals[cat];
      }
    }
    const minSpend = coupon.min_spend_cents || 0;
    if (eligible === 0 || eligible < minSpend) continue;

    let discount = 0;
    if (coupon.type === "percent") {
      discount = Math.min(Math.floor((eligible * coupon.value) / 100), eligible);
    } else if (coupon.type === "fixed") {
      discount = Math.min(coupon.value, eligible);
    }

    const afterDiscount = subtotalCents - discount;
    const shipping = calcShipping(afterDiscount);
    const total = afterDiscount + shipping;
    const code = coupon.code;

    if (
      total < best.total_payable_cents ||
      (total === best.total_payable_cents &&
        best.best_coupon !== null &&
        code < best.best_coupon)
    ) {
      best = {
        best_coupon: code,
        subtotal_cents: subtotalCents,
        discount_cents: discount,
        shipping_cents: shipping,
        total_payable_cents: total,
      };
    }
  }

  return best;
}
""",
                        "typescript": """function pickBestCoupon(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>,
  coupons: Array<{
    code: string;
    type: string;
    value: number;
    min_spend_cents: number;
    excluded_categories: string[];
  }>,
  shippingConfig: { free_shipping_threshold_cents: number; shipping_fee_cents: number }
): {
  best_coupon: string | null;
  subtotal_cents: number;
  discount_cents: number;
  shipping_cents: number;
  total_payable_cents: number;
} {
  const categoryTotals: Record<string, number> = {};
  let subtotalCents = 0;

  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty <= 0) {
      continue;
    }
    const info = catalog[sku];
    const lineCents = info.price_cents * qty;
    subtotalCents += lineCents;
    categoryTotals[info.category] = (categoryTotals[info.category] || 0) + lineCents;
  }

  if (subtotalCents === 0) {
    return {
      best_coupon: null,
      subtotal_cents: 0,
      discount_cents: 0,
      shipping_cents: 0,
      total_payable_cents: 0,
    };
  }

  const threshold = shippingConfig.free_shipping_threshold_cents;
  const shipFee = shippingConfig.shipping_fee_cents;
  const calcShipping = (afterDiscount: number): number =>
    afterDiscount >= threshold ? 0 : shipFee;

  const baseShipping = calcShipping(subtotalCents);
  let best: {
    best_coupon: string | null;
    subtotal_cents: number;
    discount_cents: number;
    shipping_cents: number;
    total_payable_cents: number;
  } = {
    best_coupon: null,
    subtotal_cents: subtotalCents,
    discount_cents: 0,
    shipping_cents: baseShipping,
    total_payable_cents: subtotalCents + baseShipping,
  };

  for (const coupon of coupons) {
    const excluded = new Set<string>(coupon.excluded_categories || []);
    let eligible = 0;
    for (const cat of Object.keys(categoryTotals)) {
      if (!excluded.has(cat)) {
        eligible += categoryTotals[cat];
      }
    }
    const minSpend = coupon.min_spend_cents || 0;
    if (eligible === 0 || eligible < minSpend) continue;

    let discount = 0;
    if (coupon.type === "percent") {
      discount = Math.min(Math.floor((eligible * coupon.value) / 100), eligible);
    } else if (coupon.type === "fixed") {
      discount = Math.min(coupon.value, eligible);
    }

    const afterDiscount = subtotalCents - discount;
    const shipping = calcShipping(afterDiscount);
    const total = afterDiscount + shipping;
    const code = coupon.code;

    if (
      total < best.total_payable_cents ||
      (total === best.total_payable_cents &&
        best.best_coupon !== null &&
        code < best.best_coupon)
    ) {
      best = {
        best_coupon: code,
        subtotal_cents: subtotalCents,
        discount_cents: discount,
        shipping_cents: shipping,
        total_payable_cents: total,
      };
    }
  }

  return best;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "coupon_loses_free_shipping_baseline_wins",
                            "args": [
                                {"shoes": {"price_cents": 5000, "category": "footwear"}},
                                [{"sku": "shoes", "qty": 1}],
                                [
                                    {
                                        "code": "SMALL5",
                                        "type": "fixed",
                                        "value": 500,
                                        "min_spend_cents": 1000,
                                        "excluded_categories": [],
                                    }
                                ],
                                {"free_shipping_threshold_cents": 5000, "shipping_fee_cents": 800},
                            ],
                            "expected": {
                                "best_coupon": None,
                                "subtotal_cents": 5000,
                                "discount_cents": 0,
                                "shipping_cents": 0,
                                "total_payable_cents": 5000,
                            },
                        },
                        {
                            "name": "pick_lowest_payable_with_code_tie_break",
                            "args": [
                                {"jacket": {"price_cents": 10000, "category": "apparel"}},
                                [{"sku": "jacket", "qty": 1}],
                                [
                                    {
                                        "code": "ZETA20",
                                        "type": "percent",
                                        "value": 20,
                                        "min_spend_cents": 5000,
                                        "excluded_categories": [],
                                    },
                                    {
                                        "code": "ALPHA2000",
                                        "type": "fixed",
                                        "value": 2000,
                                        "min_spend_cents": 5000,
                                        "excluded_categories": [],
                                    },
                                    {
                                        "code": "HALF",
                                        "type": "percent",
                                        "value": 50,
                                        "min_spend_cents": 15000,
                                        "excluded_categories": [],
                                    },
                                ],
                                {"free_shipping_threshold_cents": 7000, "shipping_fee_cents": 600},
                            ],
                            "expected": {
                                "best_coupon": "ALPHA2000",
                                "subtotal_cents": 10000,
                                "discount_cents": 2000,
                                "shipping_cents": 0,
                                "total_payable_cents": 8000,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "large_discount_beats_shipping_fee",
                            "args": [
                                {"shoes": {"price_cents": 5000, "category": "footwear"}},
                                [{"sku": "shoes", "qty": 1}],
                                [
                                    {
                                        "code": "SMALL500",
                                        "type": "fixed",
                                        "value": 500,
                                        "min_spend_cents": 1000,
                                        "excluded_categories": [],
                                    },
                                    {
                                        "code": "BIG1500",
                                        "type": "fixed",
                                        "value": 1500,
                                        "min_spend_cents": 1000,
                                        "excluded_categories": [],
                                    },
                                ],
                                {"free_shipping_threshold_cents": 5000, "shipping_fee_cents": 800},
                            ],
                            "expected": {
                                "best_coupon": "BIG1500",
                                "subtotal_cents": 5000,
                                "discount_cents": 1500,
                                "shipping_cents": 800,
                                "total_payable_cents": 4300,
                            },
                        },
                        {
                            "name": "tie_with_baseline_prefers_no_coupon",
                            "args": [
                                {"bag": {"price_cents": 5000, "category": "accessories"}},
                                [{"sku": "bag", "qty": 1}],
                                [
                                    {
                                        "code": "EVEN500",
                                        "type": "fixed",
                                        "value": 500,
                                        "min_spend_cents": 0,
                                        "excluded_categories": [],
                                    }
                                ],
                                {"free_shipping_threshold_cents": 5000, "shipping_fee_cents": 500},
                            ],
                            "expected": {
                                "best_coupon": None,
                                "subtotal_cents": 5000,
                                "discount_cents": 0,
                                "shipping_cents": 0,
                                "total_payable_cents": 5000,
                            },
                        },
                        {
                            "name": "empty_valid_cart_zero_shipping",
                            "args": [
                                {"bag": {"price_cents": 5000, "category": "accessories"}},
                                [{"sku": "missing", "qty": 2}],
                                [
                                    {
                                        "code": "TEN",
                                        "type": "fixed",
                                        "value": 1000,
                                        "min_spend_cents": 0,
                                        "excluded_categories": [],
                                    }
                                ],
                                {"free_shipping_threshold_cents": 5000, "shipping_fee_cents": 800},
                            ],
                            "expected": {
                                "best_coupon": None,
                                "subtotal_cents": 0,
                                "discount_cents": 0,
                                "shipping_cents": 0,
                                "total_payable_cents": 0,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N + C * K)", "space": "O(K + E)"},
                    "hint_ladder": [
                        "Pre-aggregate valid item totals by `category` once so evaluating each coupon is fast.",
                        "Initialize `best` with the no-coupon baseline (`best_coupon = None`, `discount_cents = 0`) and handle `subtotal_cents == 0` early.",
                        "Replace `best` only if `total < best.total`, or if `total == best.total` and `best.best_coupon` is not `None` and `code < best.best_coupon`.",
                    ],
                    "hint_ladder_zh": [
                        "先按商品品类 `category` 预汇总有效金额，以便快速评估每张候选优惠券。",
                        "先特判 `subtotal_cents == 0`，并用无券基准方案初始化 `best`。",
                        "仅当 `total < best.total`，或 `total == best.total` 且当前 `best_coupon` 非空且新 `code` 字典序更小时更新最优解。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # BACKEND JUNIOR 3: Meeting Room Conflict Checker, Free Slots & Room Allocation
    # =========================================================================
    {
        "slug": "backend-meeting-rooms-junior",
        "title": "Meeting Room Conflict Checker, Free Slots & Room Allocation",
        "domain": "backend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Meeting Room Conflict Checker, Free Slots & Room Allocation",
            "title_zh": "会议室日程冲突检测、空闲时段查找与房间分配",
            "domain": "backend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a single-room meeting conflict detector, a free-slot finder across merged busy intervals, and a greedy lowest-room-number meeting room allocator.",
            "summary_zh": "面向会议室预订后端，依次实现单房间预约冲突检测、合并忙碌区间后的空闲时段查找，以及按最小房间号贪心分配会议室的调度算法。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "HTTP Idempotency in Booking APIs",
                    "topic_zh": "预订接口中的 HTTP 幂等性设计",
                    "prompt_en": "In a meeting room booking REST API, explain the idempotency differences between `GET`, `PUT`, `DELETE`, and `POST`. If a user taps 'Book Room' on unstable Wi-Fi and the client retries `POST /bookings`, what can go wrong and how do you make booking creation retry-safe?",
                    "prompt_zh": "在会议室预订 REST API 中，请说明 `GET`、`PUT`、`DELETE` 与 `POST` 在幂等性上的区别。如果用户在弱网环境下点击预订触发了 `POST /bookings` 重试，可能会发生什么问题？你如何让创建预订接口具备防重能力？",
                    "key_points": [
                        "`GET` is safe and idempotent; `PUT` (replace) and `DELETE` are idempotent because repeating them leaves server state identical; `POST` is non-idempotent by default",
                        "Retrying `POST /bookings` after a timeout can create duplicate reservations or return a confusing 409 conflict against the user's own already-created booking",
                        "Require a client-generated `Idempotency-Key` header stored with a unique DB constraint so retries return the original booking response",
                        "Pair idempotency keys with database-level overlap/exclusion constraints so two distinct users still cannot double-book the same room",
                    ],
                    "follow_ups": [
                        "If a second `DELETE /bookings/42` returns 404 while the first returned 204, is `DELETE` still considered idempotent?",
                        "Why should state-changing actions like cancelling a booking never be exposed via `GET`?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Storing Timestamps in UTC vs Local Time Zones",
                    "topic_zh": "服务端 UTC 时间存储与客户端本地时区展示",
                    "prompt_en": "Your company operates offices in New York, London, and Tokyo on one shared calendar backend. Why should the backend store booking timestamps in UTC instead of local server time, and what edge case occurs for recurring meetings across Daylight Saving Time (DST) transitions?",
                    "prompt_zh": "公司跨纽约、伦敦与东京三地共用一套会议室系统。为什么后端应当统一用 UTC 存储预约时间，而不是服务器本地时间？此外，针对跨夏令时（DST）切换的周期性会议，仅存 UTC 会遇到什么边界问题？",
                    "key_points": [
                        "UTC provides a single, monotonic, unambiguous timeline without DST gaps or repeated hours, making overlap queries and cross-region scheduling simple",
                        "Convert UTC to each user's IANA time zone (e.g., `America/New_York`) only at display/API formatting boundaries",
                        "For future recurring meetings ('every Monday at 09:00 New York time'), storing only a fixed UTC hour shifts the meeting by 1 hour when DST begins or ends",
                        "Store recurring series using local wall-clock time plus the IANA time zone ID, and expand occurrences into UTC using current tzdata",
                    ],
                    "follow_ups": [
                        "Why should you store IANA time zone names like `America/New_York` instead of numeric offsets like `UTC-05:00`?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Single-Room Booking Conflict Detection",
                    "title_zh": "Part 1：单会议室预约冲突检测",
                    "prompt_markdown_en": """### Background
Before confirming a day's schedule for a single conference room, you need to detect every pair of overlapping bookings.

### Problem Statement
Write `find_conflicts(bookings)` (JS/TS: `findConflicts(bookings)`), where each booking dict has the shape:
```json
{
  "id": "b1",
  "start": 9,
  "end": 10
}
```

Rules:
1. Two bookings `a` and `b` conflict if and only if their intervals overlap strictly: `a["start"] < b["end"]` and `b["start"] < a["end"]`.
2. **Touching endpoints do NOT conflict**: `[9, 10]` and `[10, 11]` are back-to-back and valid.
3. Return a list of all conflicting ID pairs `[id1, id2]` such that:
   - Within each pair, `id1 < id2` (standard ASCII lexicographical order).
   - The list of pairs is sorted lexicographically by `[id1, id2]` (`id1` ascending, then `id2` ascending).
   - Each conflicting pair appears at most once.

### Constraints & Notes
- `start` and `end` are integers with `start < end`.
- All booking `id` values are unique strings.
- Bookings in the input are not guaranteed to be sorted.

### Example
```text
bookings = [
  {"id": "b1", "start": 9, "end": 10},
  {"id": "b2", "start": 10, "end": 11},
  {"id": "b3", "start": 9, "end": 12},
  {"id": "b4", "start": 11, "end": 13}
]
Output: [["b1", "b3"], ["b2", "b3"], ["b3", "b4"]]
```""",
                    "prompt_markdown_zh": """### 背景
在确认单个会议室的当日日程之前，后端需要检测出所有存在时间重叠的预约冲突对。

### 题目要求
实现 `find_conflicts(bookings)`（JS/TS 为 `findConflicts(bookings)`），每条预约格式为 `{"id": str, "start": int, "end": int}`（满足 `start < end` 且 `id` 唯一）。

处理规则：
1. 两条预约 `a` 和 `b` 发生冲突，当且仅当满足 `a["start"] < b["end"]` 且 `b["start"] < a["end"]`。
2. **端点相接不算冲突**：例如 `[9, 10]` 与 `[10, 11]` 首尾相连，不构成冲突。
3. 返回所有冲突预约 ID 对 `[id1, id2]`：
   - 每对内部满足 `id1 < id2`（标准 ASCII 字典序）。
   - 外层列表按 `[id1, id2]` 字典序升序排列且不重复。

### 示例
`b1=[9,10], b2=[10,11], b3=[9,12], b4=[11,13]` 中，`b1/b2` 与 `b2/b4` 端点相接不冲突，输出 `[["b1", "b3"], ["b2", "b3"], ["b3", "b4"]]`。""",
                    "glossary_en": {
                        "half-open interval": "An interval `[start, end)` where `end` is exclusive, allowing `[9, 10)` and `[10, 11)` to sit back-to-back without conflict.",
                        "lexicographical pair order": "Ordering `[id1, id2]` with `id1 < id2` and sorting all pairs by `id1` then `id2`.",
                    },
                    "glossary_zh": {
                        "左闭右开区间 (Half-Open Interval)": "将预约视作 `[start, end)`，因此 `[9, 10)` 与 `[10, 11)` 首尾相接不会重叠。",
                        "字典序配对": "每个冲突对满足 `id1 < id2`，整体列表按先 `id1` 后 `id2` 升序排列。",
                    },
                    "reading_traps": [
                        "Touching endpoints (`a.end == b.start`) are NOT conflicts—use strict `<` comparison",
                        "Input bookings may be unsorted, so do not assume adjacent items in input order are the only possible overlaps",
                        "Sort both inside each pair (`[min_id, max_id]`) and across the final list of pairs",
                    ],
                    "entry_function": {
                        "python": "find_conflicts",
                        "javascript": "findConflicts",
                        "typescript": "findConflicts",
                    },
                    "starter_code": {
                        "python": """def find_conflicts(bookings: list[dict]) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function findConflicts(bookings) {
  // Write your solution here
}
""",
                        "typescript": """function findConflicts(
  bookings: Array<{ id: string; start: number; end: number }>
): Array<[string, string]> {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_conflicts(bookings: list[dict]) -> list[list[str]]:
    ordered = sorted(bookings, key=lambda b: (b["start"], b["end"], b["id"]))
    conflicts: list[list[str]] = []
    n = len(ordered)
    for i in range(n):
        a = ordered[i]
        for j in range(i + 1, n):
            b = ordered[j]
            if b["start"] >= a["end"]:
                break
            id1, id2 = (a["id"], b["id"]) if a["id"] < b["id"] else (b["id"], a["id"])
            conflicts.append([id1, id2])
    conflicts.sort()
    return conflicts
""",
                        "javascript": """function findConflicts(bookings) {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const conflicts = [];
  for (let i = 0; i < ordered.length; i++) {
    const a = ordered[i];
    for (let j = i + 1; j < ordered.length; j++) {
      const b = ordered[j];
      if (b.start >= a.end) break;
      const pair = a.id < b.id ? [a.id, b.id] : [b.id, a.id];
      conflicts.push(pair);
    }
  }

  conflicts.sort((p1, p2) => {
    if (p1[0] !== p2[0]) return p1[0] < p2[0] ? -1 : 1;
    return p1[1] < p2[1] ? -1 : p1[1] > p2[1] ? 1 : 0;
  });
  return conflicts;
}
""",
                        "typescript": """function findConflicts(
  bookings: Array<{ id: string; start: number; end: number }>
): Array<[string, string]> {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const conflicts: Array<[string, string]> = [];
  for (let i = 0; i < ordered.length; i++) {
    const a = ordered[i];
    for (let j = i + 1; j < ordered.length; j++) {
      const b = ordered[j];
      if (b.start >= a.end) break;
      const pair: [string, string] = a.id < b.id ? [a.id, b.id] : [b.id, a.id];
      conflicts.push(pair);
    }
  }

  conflicts.sort((p1, p2) => {
    if (p1[0] !== p2[0]) return p1[0] < p2[0] ? -1 : 1;
    return p1[1] < p2[1] ? -1 : p1[1] > p2[1] ? 1 : 0;
  });
  return conflicts;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "overlap_vs_touching_endpoints",
                            "args": [
                                [
                                    {"id": "b1", "start": 9, "end": 10},
                                    {"id": "b2", "start": 10, "end": 11},
                                    {"id": "b3", "start": 9, "end": 12},
                                    {"id": "b4", "start": 11, "end": 13},
                                ]
                            ],
                            "expected": [["b1", "b3"], ["b2", "b3"], ["b3", "b4"]],
                        },
                        {
                            "name": "back_to_back_no_conflicts",
                            "args": [
                                [
                                    {"id": "m2", "start": 60, "end": 90},
                                    {"id": "m1", "start": 30, "end": 60},
                                    {"id": "m3", "start": 100, "end": 120},
                                ]
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "nested_and_identical_intervals",
                            "args": [
                                [
                                    {"id": "z", "start": 10, "end": 50},
                                    {"id": "a", "start": 10, "end": 50},
                                    {"id": "m", "start": 20, "end": 30},
                                ]
                            ],
                            "expected": [["a", "m"], ["a", "z"], ["m", "z"]],
                        },
                        {
                            "name": "empty_bookings",
                            "args": [[]],
                            "expected": [],
                        },
                        {
                            "name": "single_booking",
                            "args": [[{"id": "only", "start": 0, "end": 60}]],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N + K log K)", "space": "O(N + K)"},
                    "hint_ladder": [
                        "Sort bookings by `start` ascending so you can sweep forward and stop early.",
                        "For booking `i`, check subsequent bookings `j > i` while `bookings[j].start < bookings[i].end`; break as soon as `bookings[j].start >= bookings[i].end`.",
                        "Normalize each conflicting pair as `[min_id, max_id]` and sort the resulting list of pairs lexicographically.",
                    ],
                    "hint_ladder_zh": [
                        "先按 `start` 升序排序，便于向后扫描并提前剪枝。",
                        "对每条预约 `i`，向后遍历 `j > i`，一旦 `bookings[j].start >= bookings[i].end` 即可 `break`。",
                        "将每对冲突按 `[min_id, max_id]` 规范化，最后对冲突对列表整体按字典序排序。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Merged Busy Intervals & Available Free Slots",
                    "title_zh": "Part 2：忙碌区间合并与可用空闲时段查找",
                    "prompt_markdown_en": """### Background
Users want a "Find Free Time" button that inspects a room's existing bookings and lists all available open slots during working hours that are long enough for their meeting.

### Problem Statement
Write `find_free_slots(bookings, work_start, work_end, min_duration)` (JS/TS: `findFreeSlots(bookings, workStart, workEnd, minDuration)`):
- `bookings`: list of booking dicts `{"id": str, "start": int, "end": int}` (may overlap, touch, or extend outside `[work_start, work_end]`)
- `work_start`, `work_end`: integers defining the working window (`work_start <= work_end`)
- `min_duration`: positive integer (`>= 1`)

Rules:
1. Clip each booking to `[work_start, work_end]` (`s = max(start, work_start)`, `e = min(end, work_end)`). Ignore any booking that falls completely outside working hours (`s >= e`).
2. Sort clipped busy intervals and merge any overlapping or touching busy intervals (`next_start <= curr_end`).
3. Find all remaining free gaps `[gap_start, gap_end]` inside `[work_start, work_end]`.
4. Return all free slots `[gap_start, gap_end]` with length `gap_end - gap_start >= min_duration`, sorted chronologically.

### Example
```text
bookings = [
  {"id": "a", "start": 540, "end": 600},
  {"id": "b", "start": 580, "end": 630},
  {"id": "c", "start": 650, "end": 700},
  {"id": "d", "start": 700, "end": 750}
]
work_start = 480, work_end = 840, min_duration = 30
Merged busy: [540, 630], [650, 750]
Gaps: [480, 540] (len 60), [630, 650] (len 20 < 30), [750, 840] (len 90)
Output: [[480, 540], [750, 840]]
```""",
                    "prompt_markdown_zh": """### 背景
用户希望通过“查找空闲时段”功能，在工作时间窗内自动找出会议室所有满足最小时长要求的可用空档。

### 题目要求
实现 `find_free_slots(bookings, work_start, work_end, min_duration)`（JS/TS 为 `findFreeSlots(bookings, workStart, workEnd, minDuration)`）：
- `bookings`：预约列表，每项为 `{"id": str, "start": int, "end": int}`（可能彼此重叠、相接，或超出工作时间窗）
- `work_start`, `work_end`：工作时间窗起止整数（`work_start <= work_end`）
- `min_duration`：最小所需空闲时长（正整数）

处理规则：
1. 将每条预约裁剪到 `[work_start, work_end]` 内：`s = max(start, work_start)`、`e = min(end, work_end)`，忽略完全落在工作窗外的预约（`s >= e`）。
2. 将裁剪后的忙碌区间排序并合并重叠或首尾相接的区间（`next_start <= curr_end`）。
3. 求出 `[work_start, work_end]` 内剩余的全部空闲区间 `[gap_start, gap_end]`。
4. 仅保留满足 `gap_end - gap_start >= min_duration` 的空闲时段，按时间先后返回。

### 示例
工作时间 `[480, 840]`、最小时长 `30`、合并忙碌区间为 `[540, 630]` 与 `[650, 750]`，其中 `[630, 650]` 仅 20 分钟被过滤，最终输出 `[[480, 540], [750, 840]]`。""",
                    "glossary_en": {
                        "interval clipping": "Clamping a booking to `[work_start, work_end]` so out-of-hours meetings do not produce negative or out-of-bounds slots.",
                        "interval merging": "Combining overlapping or adjacent busy periods into minimal disjoint intervals before computing gaps.",
                    },
                    "glossary_zh": {
                        "区间裁剪 (Clipping)": "将超出工作时间的预约截断至 `[work_start, work_end]` 内，避免产生越界空档。",
                        "区间合并 (Merging)": "将重叠或相接的忙碌时间段合并为互不相交的区间，便于线性求补集空档。",
                    },
                    "reading_traps": [
                        "Clip bookings that start before `work_start` or end after `work_end`, and ignore bookings completely outside the window",
                        "Do not forget the leading gap `[work_start, first_busy_start]` and trailing gap `[last_busy_end, work_end]`",
                        "Handle empty `bookings` (or all bookings outside work hours) by returning `[[work_start, work_end]]` if long enough",
                        "Include gaps whose duration equals `min_duration` exactly (`>=`, not `>`)",
                    ],
                    "entry_function": {
                        "python": "find_free_slots",
                        "javascript": "findFreeSlots",
                        "typescript": "findFreeSlots",
                    },
                    "starter_code": {
                        "python": """def find_free_slots(
    bookings: list[dict],
    work_start: int,
    work_end: int,
    min_duration: int,
) -> list[list[int]]:
    # Write your solution here
    pass
""",
                        "javascript": """function findFreeSlots(bookings, workStart, workEnd, minDuration) {
  // Write your solution here
}
""",
                        "typescript": """function findFreeSlots(
  bookings: Array<{ id: string; start: number; end: number }>,
  workStart: number,
  workEnd: number,
  minDuration: number
): Array<[number, number]> {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_free_slots(
    bookings: list[dict],
    work_start: int,
    work_end: int,
    min_duration: int,
) -> list[list[int]]:
    if work_end - work_start < min_duration:
        return []

    clipped: list[tuple[int, int]] = []
    for b in bookings:
        s = max(int(b["start"]), work_start)
        e = min(int(b["end"]), work_end)
        if s < e:
            clipped.append((s, e))

    clipped.sort()
    merged: list[list[int]] = []
    for s, e in clipped:
        if not merged or s > merged[-1][1]:
            merged.append([s, e])
        else:
            if e > merged[-1][1]:
                merged[-1][1] = e

    free_slots: list[list[int]] = []
    cursor = work_start
    for s, e in merged:
        if s - cursor >= min_duration:
            free_slots.append([cursor, s])
        cursor = e
    if work_end - cursor >= min_duration:
        free_slots.append([cursor, work_end])

    return free_slots
""",
                        "javascript": """function findFreeSlots(bookings, workStart, workEnd, minDuration) {
  if (workEnd - workStart < minDuration) return [];

  const clipped = [];
  for (const b of bookings) {
    const s = Math.max(b.start, workStart);
    const e = Math.min(b.end, workEnd);
    if (s < e) clipped.push([s, e]);
  }

  clipped.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
  const merged = [];
  for (const [s, e] of clipped) {
    if (merged.length === 0 || s > merged[merged.length - 1][1]) {
      merged.push([s, e]);
    } else if (e > merged[merged.length - 1][1]) {
      merged[merged.length - 1][1] = e;
    }
  }

  const freeSlots = [];
  let cursor = workStart;
  for (const [s, e] of merged) {
    if (s - cursor >= minDuration) {
      freeSlots.push([cursor, s]);
    }
    cursor = e;
  }
  if (workEnd - cursor >= minDuration) {
    freeSlots.push([cursor, workEnd]);
  }

  return freeSlots;
}
""",
                        "typescript": """function findFreeSlots(
  bookings: Array<{ id: string; start: number; end: number }>,
  workStart: number,
  workEnd: number,
  minDuration: number
): Array<[number, number]> {
  if (workEnd - workStart < minDuration) return [];

  const clipped: Array<[number, number]> = [];
  for (const b of bookings) {
    const s = Math.max(b.start, workStart);
    const e = Math.min(b.end, workEnd);
    if (s < e) clipped.push([s, e]);
  }

  clipped.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
  const merged: Array<[number, number]> = [];
  for (const [s, e] of clipped) {
    if (merged.length === 0 || s > merged[merged.length - 1][1]) {
      merged.push([s, e]);
    } else if (e > merged[merged.length - 1][1]) {
      merged[merged.length - 1][1] = e;
    }
  }

  const freeSlots: Array<[number, number]> = [];
  let cursor = workStart;
  for (const [s, e] of merged) {
    if (s - cursor >= minDuration) {
      freeSlots.push([cursor, s]);
    }
    cursor = e;
  }
  if (workEnd - cursor >= minDuration) {
    freeSlots.push([cursor, workEnd]);
  }

  return freeSlots;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "merge_overlapping_and_filter_min_duration",
                            "args": [
                                [
                                    {"id": "a", "start": 540, "end": 600},
                                    {"id": "b", "start": 580, "end": 630},
                                    {"id": "c", "start": 650, "end": 700},
                                    {"id": "d", "start": 700, "end": 750},
                                ],
                                480,
                                840,
                                30,
                            ],
                            "expected": [[480, 540], [750, 840]],
                        },
                        {
                            "name": "clip_bookings_outside_work_hours",
                            "args": [
                                [
                                    {"id": "early", "start": 400, "end": 510},
                                    {"id": "outside", "start": 900, "end": 960},
                                    {"id": "late", "start": 780, "end": 900},
                                ],
                                480,
                                840,
                                60,
                            ],
                            "expected": [[510, 780]],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "no_bookings_whole_window_free",
                            "args": [[], 540, 600, 60],
                            "expected": [[540, 600]],
                        },
                        {
                            "name": "fully_booked_day",
                            "args": [
                                [{"id": "all", "start": 400, "end": 900}],
                                480,
                                840,
                                15,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "exact_min_duration_gap",
                            "args": [
                                [
                                    {"id": "a", "start": 10, "end": 20},
                                    {"id": "b", "start": 35, "end": 50},
                                ],
                                10,
                                50,
                                15,
                            ],
                            "expected": [[20, 35]],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "First clamp each booking to `[work_start, work_end]` and discard any interval where `s >= e`.",
                        "Sort the clipped intervals by start time and merge overlapping/touching busy blocks.",
                        "Sweep a `cursor` starting at `work_start`: whenever `busy_start - cursor >= min_duration`, record `[cursor, busy_start]`, then check the trailing `[cursor, work_end]`.",
                    ],
                    "hint_ladder_zh": [
                        "先把每条预约裁剪至 `[work_start, work_end]` 并过滤掉 `s >= e` 的无效区间。",
                        "按起点排序并合并所有重叠或相接的忙碌区间。",
                        "用游标 `cursor` 从 `work_start` 向右扫描，记录所有长度 `>= min_duration` 的空隙，最后别忘了检查尾部 `[cursor, work_end]`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Minimum Rooms & Greedy Room Assignment",
                    "title_zh": "Part 3：最少会议室数量与最小编号贪心分配",
                    "prompt_markdown_en": """### Background
Now your facility has multiple identical conference rooms numbered `1, 2, 3, ...`. You want to schedule every booking using the **minimum number of rooms required**, while deterministically assigning each booking to the **lowest-numbered available room**.

### Problem Statement
Write `allocate_rooms(bookings)` (JS/TS: `allocateRooms(bookings)`) where each booking has `{"id": str, "start": int, "end": int}` (`start < end`, unique `id`).

Rules:
1. Sort all bookings by `(start, end, id)` ascending (standard ASCII lexicographical order for `id`).
2. Rooms are `1`-indexed (`1, 2, 3, ...`).
3. Process bookings in sorted order:
   - A room is **available** at time `start` if its last assigned meeting ended at `<= start` (touching endpoints can reuse the same room).
   - Assign the booking to the **lowest-numbered available room**.
   - If no existing room is available, open the next room (`current_room_count + 1`) and assign the booking there.
4. Return `{booking_id: room_number}` for every booking (return `{}` if `bookings` is empty).

Note: Because rooms are only opened when all existing rooms are simultaneously busy, the largest room number assigned equals the exact minimum number of rooms required.

### Example
```text
bookings = [
  {"id": "m1", "start": 0, "end": 10},
  {"id": "m2", "start": 1, "end": 9},
  {"id": "m4", "start": 10, "end": 12},
  {"id": "m3", "start": 12, "end": 15}
]
Sorted order: m1 -> room 1 (ends 10); m2 -> room 2 (ends 9);
m4 [10, 12] -> both room 1 (10 <= 10) and room 2 (9 <= 10) are free -> pick lowest: room 1!
m3 [12, 15] -> both room 1 (12 <= 12) and room 2 (9 <= 12) are free -> pick lowest: room 1!
Output: {"m1": 1, "m2": 2, "m4": 1, "m3": 1}
```""",
                    "prompt_markdown_zh": """### 背景
办公区拥有多间同规格会议室（从 `1` 开始编号：`1, 2, 3, ...`）。现需使用**最少数量的会议室**安排全部预约，并确定性地将每场会议分配给**当前可用且编号最小**的房间。

### 题目要求
实现 `allocate_rooms(bookings)`（JS/TS 为 `allocateRooms(bookings)`），每条预约格式为 `{"id": str, "start": int, "end": int}`（`start < end`，`id` 唯一）。

处理规则：
1. 将所有预约按 `(start, end, id)` 升序排序（`id` 按标准 ASCII 字典序）。
2. 房间号从 `1` 开始编号。
3. 依次处理排序后的每场预约：
   - 若某房间上一场会议的结束时间 `<= start`，则该房间当前可用（首尾相接可直接复用）。
   - 将该预约分配给**编号最小**的可用房间；若所有已开房间均忙碌，则新开一间编号为 `当前房间数 + 1` 的房间。
4. 返回 `{booking_id: room_number}`（空输入返回 `{}`）。按此策略分配出的最大房间号恰好等于所需最少会议室数量。

### 示例
若房间 1 在 `10` 结束、房间 2 在 `9` 结束，下一场会议在 `10` 开始，则两间房都已空闲，必须优先分配编号更小的**房间 1**（而非更早结束的房间 2）。""",
                    "glossary_en": {
                        "interval partitioning": "Assigning overlapping intervals to the minimum number of resources by sorting by start time and reusing freed rooms.",
                        "lowest-numbered available room": "Tie-breaking among multiple freed rooms by choosing the smallest 1-based room index rather than the earliest finishing room.",
                    },
                    "glossary_zh": {
                        "区间划分 (Interval Partitioning)": "按开始时间排序并贪心复用空闲资源，可达到理论最少房间数。",
                        "最小可用房间号": "当多个房间同时空闲时，选择 1-indexed 编号最小的房间，而非结束时间最早的房间。",
                    },
                    "reading_traps": [
                        "If room 2 ended at 9 and room 1 ended at 10, a meeting at 10 MUST get room 1 (lowest room number), NOT room 2 (earliest end time)!",
                        "Sort bookings by `(start, end, id)` ascending before allocating",
                        "Room numbers are 1-indexed (`1, 2, 3, ...`), not 0-indexed",
                        "Touching endpoints (`prev_end == next_start`) reuse the same room",
                    ],
                    "entry_function": {
                        "python": "allocate_rooms",
                        "javascript": "allocateRooms",
                        "typescript": "allocateRooms",
                    },
                    "starter_code": {
                        "python": """def allocate_rooms(bookings: list[dict]) -> dict[str, int]:
    # Write your solution here
    pass
""",
                        "javascript": """function allocateRooms(bookings) {
  // Write your solution here
}
""",
                        "typescript": """function allocateRooms(
  bookings: Array<{ id: string; start: number; end: number }>
): Record<string, number> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq


def allocate_rooms(bookings: list[dict]) -> dict[str, int]:
    ordered = sorted(bookings, key=lambda b: (b["start"], b["end"], b["id"]))
    active: list[tuple[int, int]] = []  # (end_time, room_num)
    free_rooms: list[int] = []  # min-heap of available room numbers
    next_room = 1
    assignments: dict[str, int] = {}

    for b in ordered:
        start = int(b["start"])
        end = int(b["end"])
        while active and active[0][0] <= start:
            _, freed_room = heapq.heappop(active)
            heapq.heappush(free_rooms, freed_room)

        if free_rooms:
            room = heapq.heappop(free_rooms)
        else:
            room = next_room
            next_room += 1

        heapq.heappush(active, (end, room))
        assignments[b["id"]] = room

    return assignments
""",
                        "javascript": """function allocateRooms(bookings) {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const roomEndTimes = [];
  const assignments = {};

  for (const b of ordered) {
    let chosenRoom = -1;
    for (let i = 0; i < roomEndTimes.length; i++) {
      if (roomEndTimes[i] <= b.start) {
        chosenRoom = i;
        break;
      }
    }
    if (chosenRoom === -1) {
      chosenRoom = roomEndTimes.length;
      roomEndTimes.push(b.end);
    } else {
      roomEndTimes[chosenRoom] = b.end;
    }
    assignments[b.id] = chosenRoom + 1;
  }

  return assignments;
}
""",
                        "typescript": """function allocateRooms(
  bookings: Array<{ id: string; start: number; end: number }>
): Record<string, number> {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const roomEndTimes: number[] = [];
  const assignments: Record<string, number> = {};

  for (const b of ordered) {
    let chosenRoom = -1;
    for (let i = 0; i < roomEndTimes.length; i++) {
      if (roomEndTimes[i] <= b.start) {
        chosenRoom = i;
        break;
      }
    }
    if (chosenRoom === -1) {
      chosenRoom = roomEndTimes.length;
      roomEndTimes.push(b.end);
    } else {
      roomEndTimes[chosenRoom] = b.end;
    }
    assignments[b.id] = chosenRoom + 1;
  }

  return assignments;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "reuse_touching_and_lowest_room_number",
                            "args": [
                                [
                                    {"id": "m1", "start": 0, "end": 10},
                                    {"id": "m2", "start": 1, "end": 9},
                                    {"id": "m3", "start": 12, "end": 15},
                                    {"id": "m4", "start": 10, "end": 12},
                                ]
                            ],
                            "expected": {"m1": 1, "m2": 2, "m4": 1, "m3": 1},
                        },
                        {
                            "name": "tie_break_start_end_id",
                            "args": [
                                [
                                    {"id": "b", "start": 10, "end": 30},
                                    {"id": "a", "start": 10, "end": 20},
                                    {"id": "c", "start": 10, "end": 20},
                                    {"id": "d", "start": 20, "end": 25},
                                ]
                            ],
                            "expected": {"a": 1, "c": 2, "b": 3, "d": 1},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_bookings",
                            "args": [[]],
                            "expected": {},
                        },
                        {
                            "name": "all_sequential_one_room",
                            "args": [
                                [
                                    {"id": "t3", "start": 20, "end": 30},
                                    {"id": "t1", "start": 0, "end": 10},
                                    {"id": "t2", "start": 10, "end": 20},
                                ]
                            ],
                            "expected": {"t1": 1, "t2": 1, "t3": 1},
                        },
                        {
                            "name": "four_way_peak_and_reclaim_lowest",
                            "args": [
                                [
                                    {"id": "p1", "start": 0, "end": 30},
                                    {"id": "p2", "start": 5, "end": 15},
                                    {"id": "p3", "start": 5, "end": 25},
                                    {"id": "p4", "start": 10, "end": 20},
                                    {"id": "p5", "start": 20, "end": 25},
                                    {"id": "p6", "start": 25, "end": 35},
                                ]
                            ],
                            "expected": {
                                "p1": 1,
                                "p2": 2,
                                "p3": 3,
                                "p4": 4,
                                "p5": 2,
                                "p6": 2,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Sort bookings by `(start, end, id)` ascending first.",
                        "A single min-heap ordered by `end_time` is NOT enough on its own because you need the lowest available room number, not the earliest-finishing room.",
                        "Either maintain two min-heaps—`active = (end_time, room)` and `free_rooms = room`—moving all finished rooms (`end <= start`) into `free_rooms`, or scan a `room_end_times` list from index 0 for the first room with `end <= start`.",
                    ],
                    "hint_ladder_zh": [
                        "先按 `(start, end, id)` 升序排序所有预约。",
                        "注意仅用单个按结束时间排序的最小堆是不够的：当多间房都已结束时，需要选编号最小的房间而非最早结束的房间。",
                        "可用双最小堆（`active` 存 `(end, room)`、`free_rooms` 存空闲房间号），先将所有 `end <= start` 的房间弹入 `free_rooms` 再取最小房间号；也可顺序扫描 `room_end_times` 数组找第一个 `<= start` 的下标。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # BACKEND JUNIOR 4: Support Ticket Priority Queue, SLA Breach Tracker & Agent Routing
    # =========================================================================
    {
        "slug": "backend-support-tickets-junior",
        "title": "Support Ticket Priority Queue, SLA Breach Tracker & Agent Routing",
        "domain": "backend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Support Ticket Priority Queue, SLA Breach Tracker & Agent Routing",
            "title_zh": "客服工单优先级路由、SLA 超时统计与坐席负载均衡",
            "domain": "backend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a support ticket priority sorter, an SLA breach tracker across resolved and open tickets, and a skill-matched load-balancing ticket router.",
            "summary_zh": "面向客服工单系统后端，依次实现工单优先级排序与过滤、已解决及处理中工单的 SLA 超时追踪统计，以及基于技能匹配与最低负载原则的坐席路由分配。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Relational Schema Design: 1:N vs M:N & Foreign Keys",
                    "topic_zh": "关系型数据库表设计：一对多、多对多与外键约束",
                    "prompt_en": "Design the core relational tables for a support system where each `ticket` is assigned to at most one `agent`, each `agent` can have multiple `skills`, and each `skill` can be shared by many `agents`. How do you model the 1:N and M:N relationships, what keys/constraints should you define, and how should you handle deleting an agent who still has tickets?",
                    "prompt_zh": "请为客服工单系统设计核心关系表：每个工单（`ticket`）最多分配给一名坐席（`agent`），每位坐席可拥有多项技能（`skill`），每项技能也可属于多名坐席。你会如何对 1:N 与 M:N 关系建表？需要哪些主键、外键与约束？如果尝试删除一名仍关联工单的坐席应如何处理？",
                    "key_points": [
                        "Model 1:N (`agents` -> `tickets`) with a nullable `assigned_agent_id` foreign key column on `tickets` referencing `agents(id)`, plus an index for load lookups",
                        "Model M:N (`agents` <-> `skills`) with a join table `agent_skills(agent_id, skill_id)` using a composite primary key `(agent_id, skill_id)` and foreign keys to both tables",
                        "Avoid storing comma-separated skill strings in a single column because it breaks First Normal Form, indexing, and referential integrity",
                        "Prevent broken history on agent removal via `ON DELETE RESTRICT` or soft-deleting agents (`is_active = false`), rather than cascading deletes to tickets",
                    ],
                    "follow_ups": [
                        "How would you write a SQL query to find all online agents with skill `'billing'` who currently have fewer than `max_load` open tickets?",
                        "When is `ON DELETE CASCADE` safe versus dangerous in production?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Offset Pagination vs Cursor Pagination",
                    "topic_zh": "增长型工单列表的 Offset 分页与游标分页对比",
                    "prompt_en": "Your support queue has 2 million tickets and new tickets arrive every second. Why does `LIMIT 50 OFFSET 100000` degrade in performance and cause duplicate or skipped rows while agents paginate, and how does cursor (keyset) pagination solve both issues?",
                    "prompt_zh": "客服工单库已有 200 万条记录且每秒都在新增工单。为什么 `LIMIT 50 OFFSET 100000` 会越翻越慢，并且在翻页期间新工单写入时容易出现重复行或漏行？游标分页（Keyset / Cursor Pagination）是如何同时解决这两个问题的？",
                    "key_points": [
                        "`OFFSET N` forces the database to scan and discard `N` rows before returning the next page, making deep pagination `O(N)` and slow",
                        "When new tickets are inserted above the current offset, rows shift downward between page requests, causing duplicates (or skipped rows when rows are removed)",
                        "Cursor/keyset pagination filters with an indexed condition such as `WHERE (created_at, id) < (:ts, :id) ORDER BY created_at DESC, id DESC LIMIT 50`, jumping straight to the position in `O(log N)`",
                        "Trade-off: cursor pagination does not easily support jumping directly to arbitrary page numbers (like 'Page 42'), which is rarely needed in live queues",
                    ],
                    "follow_ups": [
                        "Why must a cursor include a unique tie-breaker column like `id` in addition to `created_at`?",
                        "Why should API cursors be opaque Base64 tokens instead of raw SQL fragments from the client?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Ticket Priority Queue Sorting & Filtering",
                    "title_zh": "Part 1：工单优先级队列过滤与排序",
                    "prompt_markdown_en": """### Background
Your customer support dashboard displays active tickets in strict triage order so critical incidents are always handled first.

### Problem Statement
Write `prioritize_tickets(tickets)` (JS/TS: `prioritizeTickets(tickets)`), where each ticket has the shape:
```json
{
  "ticket_id": "t1",
  "priority": "P0",
  "created_at": 200,
  "status": "pending"
}
```

Rules:
1. Exclude all tickets where `status == "closed"`. Keep all other statuses (`"open"`, `"pending"`, `"in_progress"`, etc.).
2. Sort remaining tickets by:
   - `priority` urgency: `"P0"` > `"P1"` > `"P2"` > `"P3"` (most urgent first)
   - `created_at` ascending (older tickets first)
   - `ticket_id` ascending (standard ASCII lexicographical order)
3. Return the ordered list of `ticket_id` strings.

### Constraints & Notes
- `priority` is always one of `"P0"`, `"P1"`, `"P2"`, `"P3"`.
- `created_at` is an integer timestamp.
- If `tickets` is empty or all tickets are `"closed"`, return `[]`.

### Example
```text
tickets = [
  {"ticket_id": "t3", "priority": "P2", "created_at": 100, "status": "open"},
  {"ticket_id": "t1", "priority": "P0", "created_at": 200, "status": "pending"},
  {"ticket_id": "t2", "priority": "P0", "created_at": 100, "status": "closed"},
  {"ticket_id": "t5", "priority": "P1", "created_at": 150, "status": "in_progress"},
  {"ticket_id": "t4", "priority": "P1", "created_at": 150, "status": "open"}
]
Output: ["t1", "t4", "t5", "t3"]
```""",
                    "prompt_markdown_zh": """### 背景
客服工作台需要按严格的优先级顺序展示活跃工单，确保最紧急的事故优先被处理。

### 题目要求
实现 `prioritize_tickets(tickets)`（JS/TS 为 `prioritizeTickets(tickets)`），每条工单格式为：
`{"ticket_id": str, "priority": "P0"|"P1"|"P2"|"P3", "created_at": int, "status": str}`。

处理规则：
1. 过滤掉所有 `status == "closed"` 的工单，保留其余全部活跃状态（如 `"open"`、`"pending"`、`"in_progress"` 等）。
2. 将剩余工单按以下优先级依次排序：
   - `priority` 紧急度：`P0 > P1 > P2 > P3`（最紧急在前）
   - `created_at` 升序（创建时间越早越靠前）
   - `ticket_id` 升序（标准 ASCII 字典序）
3. 返回排序后的 `ticket_id` 字符串列表。若无活跃工单则返回 `[]`。""",
                    "glossary_en": {
                        "triage priority": "Severity ranking (`P0` critical outage down to `P3` minor request) governing queue ordering.",
                        "multi-key sort": "Sorting by a primary key and breaking ties deterministically using secondary and tertiary keys.",
                    },
                    "glossary_zh": {
                        "工单优先级 (Priority)": "按严重程度划分的等级，从最高 `P0` 到最低 `P3`。",
                        "多关键字排序": "依次按主排序键、次排序键与兜底唯一键确定严格排序顺序。",
                    },
                    "reading_traps": [
                        "Only filter out `status == 'closed'`; keep `'open'`, `'pending'`, `'in_progress'`, etc.",
                        "Map priority strings explicitly (`P0 -> 0, P1 -> 1, P2 -> 2, P3 -> 3`) for clarity and safety",
                        "Use standard ASCII comparison for `ticket_id` (`\"t10\" < \"t2\"`)",
                    ],
                    "entry_function": {
                        "python": "prioritize_tickets",
                        "javascript": "prioritizeTickets",
                        "typescript": "prioritizeTickets",
                    },
                    "starter_code": {
                        "python": """def prioritize_tickets(tickets: list[dict]) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function prioritizeTickets(tickets) {
  // Write your solution here
}
""",
                        "typescript": """function prioritizeTickets(
  tickets: Array<{ ticket_id: string; priority: string; created_at: number; status: string }>
): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def prioritize_tickets(tickets: list[dict]) -> list[str]:
    rank = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
    active = [t for t in tickets if t.get("status") != "closed"]
    active.sort(key=lambda t: (rank[t["priority"]], int(t["created_at"]), t["ticket_id"]))
    return [t["ticket_id"] for t in active]
""",
                        "javascript": """function prioritizeTickets(tickets) {
  const rank = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const active = tickets.filter((t) => t.status !== "closed");
  active.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    if (a.created_at !== b.created_at) return a.created_at - b.created_at;
    return a.ticket_id < b.ticket_id ? -1 : a.ticket_id > b.ticket_id ? 1 : 0;
  });
  return active.map((t) => t.ticket_id);
}
""",
                        "typescript": """function prioritizeTickets(
  tickets: Array<{ ticket_id: string; priority: string; created_at: number; status: string }>
): string[] {
  const rank: Record<string, number> = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const active = tickets.filter((t) => t.status !== "closed");
  active.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    if (a.created_at !== b.created_at) return a.created_at - b.created_at;
    return a.ticket_id < b.ticket_id ? -1 : a.ticket_id > b.ticket_id ? 1 : 0;
  });
  return active.map((t) => t.ticket_id);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "filter_closed_and_sort_priority_time_id",
                            "args": [
                                [
                                    {"ticket_id": "t3", "priority": "P2", "created_at": 100, "status": "open"},
                                    {"ticket_id": "t1", "priority": "P0", "created_at": 200, "status": "pending"},
                                    {"ticket_id": "t2", "priority": "P0", "created_at": 100, "status": "closed"},
                                    {"ticket_id": "t5", "priority": "P1", "created_at": 150, "status": "in_progress"},
                                    {"ticket_id": "t4", "priority": "P1", "created_at": 150, "status": "open"},
                                ]
                            ],
                            "expected": ["t1", "t4", "t5", "t3"],
                        },
                        {
                            "name": "all_closed_returns_empty",
                            "args": [
                                [
                                    {"ticket_id": "t1", "priority": "P0", "created_at": 10, "status": "closed"},
                                    {"ticket_id": "t2", "priority": "P1", "created_at": 20, "status": "closed"},
                                ]
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_tickets",
                            "args": [[]],
                            "expected": [],
                        },
                        {
                            "name": "ascii_lex_ticket_id_tie_break",
                            "args": [
                                [
                                    {"ticket_id": "t2", "priority": "P3", "created_at": 50, "status": "open"},
                                    {"ticket_id": "t10", "priority": "P3", "created_at": 50, "status": "open"},
                                    {"ticket_id": "t1", "priority": "P3", "created_at": 50, "status": "pending"},
                                ]
                            ],
                            "expected": ["t1", "t10", "t2"],
                        },
                        {
                            "name": "all_four_priorities_mixed_times",
                            "args": [
                                [
                                    {"ticket_id": "p3a", "priority": "P3", "created_at": 10, "status": "open"},
                                    {"ticket_id": "p2a", "priority": "P2", "created_at": 50, "status": "open"},
                                    {"ticket_id": "p1a", "priority": "P1", "created_at": 40, "status": "pending"},
                                    {"ticket_id": "p0b", "priority": "P0", "created_at": 99, "status": "open"},
                                    {"ticket_id": "p0a", "priority": "P0", "created_at": 5, "status": "in_progress"},
                                ]
                            ],
                            "expected": ["p0a", "p0b", "p1a", "p2a", "p3a"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "First filter out every ticket whose `status == \"closed\"`.",
                        "Create a lookup map `{\"P0\": 0, \"P1\": 1, \"P2\": 2, \"P3\": 3}` for priority ordering.",
                        "Sort by `(rank[priority], created_at, ticket_id)` and extract the `ticket_id` field.",
                    ],
                    "hint_ladder_zh": [
                        "先过滤掉所有 `status == \"closed\"` 的工单。",
                        "建立优先级权重表 `{\"P0\": 0, \"P1\": 1, \"P2\": 2, \"P3\": 3}`。",
                        "按 `(rank[priority], created_at, ticket_id)` 升序排序后提取 `ticket_id`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: SLA Breach Detection & Per-Priority Summary",
                    "title_zh": "Part 2：SLA 超时违约检测与分优先级汇总",
                    "prompt_markdown_en": """### Background
Enterprise support contracts promise maximum resolution times (SLAs) per priority tier. Management needs an automated report identifying every ticket that breached its SLA—whether already resolved late or still unresolved past the limit.

### Problem Statement
Write `track_sla_breaches(tickets, sla_limits, now)` (JS/TS: `trackSlaBreaches(tickets, slaLimits, now)`):
- `tickets`: list of dicts `{"ticket_id": str, "priority": str, "created_at": int, "resolved_at": int | None}`
- `sla_limits`: dict mapping priority string -> max allowed duration integer (e.g. `{"P0": 30, "P1": 120, "P2": 480, "P3": 1440}`)
- `now`: integer current timestamp

Rules:
1. Compute each ticket's elapsed resolution time:
   - If `resolved_at` is not `None`/`null`: `elapsed = resolved_at - created_at`
   - If `resolved_at` is `None`/`null` (still open): `elapsed = now - created_at`
2. A ticket **breaches** its SLA if and only if `elapsed > sla_limits[priority]` (**strictly greater**; `elapsed == sla_limits[priority]` is on time, NOT a breach).
3. Return:
```json
{
  "breached_ids": ["t2", "t3"],
  "breach_counts": {"P0": 1, "P1": 1, "P2": 0, "P3": 0}
}
```
   - `"breached_ids"`: all breached `ticket_id` strings sorted lexicographically ascending (standard ASCII).
   - `"breach_counts"`: integer breach count for **every priority key present in `sla_limits`** (including `0` for priorities with zero breaches).

### Example
```text
sla_limits = {"P0": 30, "P1": 120, "P2": 480, "P3": 1440}, now = 1000
tickets = [
  {"ticket_id": "t1", "priority": "P0", "created_at": 900, "resolved_at": 930},  // 30 <= 30 (OK)
  {"ticket_id": "t2", "priority": "P0", "created_at": 900, "resolved_at": 931},  // 31 > 30 (BREACH)
  {"ticket_id": "t3", "priority": "P1", "created_at": 800, "resolved_at": null}, // 200 > 120 (BREACH)
  {"ticket_id": "t4", "priority": "P2", "created_at": 100, "resolved_at": 400}   // 300 <= 480 (OK)
]
Output: {
  "breached_ids": ["t2", "t3"],
  "breach_counts": {"P0": 1, "P1": 1, "P2": 0, "P3": 0}
}
```""",
                    "prompt_markdown_zh": """### 背景
企业级客户合同对不同优先级工单约定了最长解决时限（SLA）。运维团队需要统计所有已超时解决或当前仍未解决且已超时的违约工单。

### 题目要求
实现 `track_sla_breaches(tickets, sla_limits, now)`（JS/TS 为 `trackSlaBreaches(tickets, slaLimits, now)`）：
- `tickets`：工单列表，每项为 `{"ticket_id": str, "priority": str, "created_at": int, "resolved_at": int | None}`
- `sla_limits`：各优先级允许的最大耗时字典（如 `{"P0": 30, "P1": 120, "P2": 480, "P3": 1440}`）
- `now`：当前时间戳（整数）

处理规则：
1. 计算每条工单的耗时 `elapsed`：
   - 若 `resolved_at` 非空：`elapsed = resolved_at - created_at`；
   - 若 `resolved_at` 为空（尚未解决）：`elapsed = now - created_at`。
2. 当且仅当 `elapsed > sla_limits[priority]`（**严格大于**；恰好等于上限不算超时）时判定为 SLA 违约。
3. 返回：
   - `"breached_ids"`：按标准 ASCII 字典序升序排列的超时 `ticket_id` 列表；
   - `"breach_counts"`：包含 `sla_limits` 中**所有优先级键**的整数计数（无超时的优先级计为 `0`）。

### 注意
已经解决的工单必须用 `resolved_at - created_at` 判断，即使 `now - created_at` 已超过 SLA 上限也不算超时。""",
                    "glossary_en": {
                        "SLA (Service Level Agreement)": "Contractual time limit within which a support ticket of a given severity must be resolved.",
                        "strict breach threshold": "Breaching occurs only when elapsed duration strictly exceeds (`>`) the SLA limit, not when it equals the limit.",
                    },
                    "glossary_zh": {
                        "SLA（服务等级协议）": "针对不同优先级工单承诺的最长解决时限。",
                        "严格超时判定": "仅当耗时严格大于（`>`）SLA 上限时判定为违约，恰好压线完成不算违约。",
                    },
                    "reading_traps": [
                        "Use strict `>` (NOT `>=`) when comparing elapsed time to `sla_limits[priority]`",
                        "For resolved tickets, always use `resolved_at - created_at`, NOT `now - created_at`",
                        "Check `resolved_at is not None` / `resolved_at !== null && resolved_at !== undefined` (do not use truthiness, in case `resolved_at == 0`)",
                        "Initialize `breach_counts` with `0` for every key in `sla_limits` so untouched tiers still appear",
                    ],
                    "entry_function": {
                        "python": "track_sla_breaches",
                        "javascript": "trackSlaBreaches",
                        "typescript": "trackSlaBreaches",
                    },
                    "starter_code": {
                        "python": """def track_sla_breaches(
    tickets: list[dict],
    sla_limits: dict[str, int],
    now: int,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function trackSlaBreaches(tickets, slaLimits, now) {
  // Write your solution here
}
""",
                        "typescript": """function trackSlaBreaches(
  tickets: Array<{
    ticket_id: string;
    priority: string;
    created_at: number;
    resolved_at: number | null;
  }>,
  slaLimits: Record<string, number>,
  now: number
): { breached_ids: string[]; breach_counts: Record<string, number> } {
  // Write your solution here
  return { breached_ids: [], breach_counts: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def track_sla_breaches(
    tickets: list[dict],
    sla_limits: dict[str, int],
    now: int,
) -> dict:
    breach_counts: dict[str, int] = {p: 0 for p in sla_limits}
    breached_ids: list[str] = []

    for t in tickets:
        priority = t["priority"]
        resolved_at = t.get("resolved_at")
        end_time = int(resolved_at) if resolved_at is not None else int(now)
        elapsed = end_time - int(t["created_at"])
        if elapsed > int(sla_limits[priority]):
            breached_ids.append(t["ticket_id"])
            breach_counts[priority] = breach_counts.get(priority, 0) + 1

    breached_ids.sort()
    return {
        "breached_ids": breached_ids,
        "breach_counts": breach_counts,
    }
""",
                        "javascript": """function trackSlaBreaches(tickets, slaLimits, now) {
  const breachCounts = {};
  for (const p of Object.keys(slaLimits)) {
    breachCounts[p] = 0;
  }
  const breachedIds = [];

  for (const t of tickets) {
    const endTime =
      t.resolved_at !== null && t.resolved_at !== undefined ? t.resolved_at : now;
    const elapsed = endTime - t.created_at;
    if (elapsed > slaLimits[t.priority]) {
      breachedIds.push(t.ticket_id);
      breachCounts[t.priority] = (breachCounts[t.priority] || 0) + 1;
    }
  }

  breachedIds.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return {
    breached_ids: breachedIds,
    breach_counts: breachCounts,
  };
}
""",
                        "typescript": """function trackSlaBreaches(
  tickets: Array<{
    ticket_id: string;
    priority: string;
    created_at: number;
    resolved_at: number | null;
  }>,
  slaLimits: Record<string, number>,
  now: number
): { breached_ids: string[]; breach_counts: Record<string, number> } {
  const breachCounts: Record<string, number> = {};
  for (const p of Object.keys(slaLimits)) {
    breachCounts[p] = 0;
  }
  const breachedIds: string[] = [];

  for (const t of tickets) {
    const endTime =
      t.resolved_at !== null && t.resolved_at !== undefined ? t.resolved_at : now;
    const elapsed = endTime - t.created_at;
    if (elapsed > slaLimits[t.priority]) {
      breachedIds.push(t.ticket_id);
      breachCounts[t.priority] = (breachCounts[t.priority] || 0) + 1;
    }
  }

  breachedIds.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return {
    breached_ids: breachedIds,
    breach_counts: breachCounts,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "resolved_unresolved_and_exact_boundary",
                            "args": [
                                [
                                    {"ticket_id": "t1", "priority": "P0", "created_at": 900, "resolved_at": 930},
                                    {"ticket_id": "t2", "priority": "P0", "created_at": 900, "resolved_at": 931},
                                    {"ticket_id": "t3", "priority": "P1", "created_at": 800, "resolved_at": None},
                                    {"ticket_id": "t4", "priority": "P2", "created_at": 100, "resolved_at": 400},
                                ],
                                {"P0": 30, "P1": 120, "P2": 480, "P3": 1440},
                                1000,
                            ],
                            "expected": {
                                "breached_ids": ["t2", "t3"],
                                "breach_counts": {"P0": 1, "P1": 1, "P2": 0, "P3": 0},
                            },
                        },
                        {
                            "name": "no_breaches_returns_zero_counts",
                            "args": [
                                [
                                    {"ticket_id": "a1", "priority": "P0", "created_at": 440, "resolved_at": None},
                                ],
                                {"P0": 60, "P1": 180},
                                500,
                            ],
                            "expected": {
                                "breached_ids": [],
                                "breach_counts": {"P0": 0, "P1": 0},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_tickets",
                            "args": [
                                [],
                                {"P0": 10, "P1": 20, "P2": 30, "P3": 40},
                                100,
                            ],
                            "expected": {
                                "breached_ids": [],
                                "breach_counts": {"P0": 0, "P1": 0, "P2": 0, "P3": 0},
                            },
                        },
                        {
                            "name": "multiple_breaches_sorted_lexicographically",
                            "args": [
                                [
                                    {"ticket_id": "t9", "priority": "P0", "created_at": 100, "resolved_at": None},
                                    {"ticket_id": "t2", "priority": "P0", "created_at": 200, "resolved_at": None},
                                    {"ticket_id": "t1", "priority": "P3", "created_at": 0, "resolved_at": 2000},
                                ],
                                {"P0": 50, "P1": 100, "P2": 200, "P3": 500},
                                500,
                            ],
                            "expected": {
                                "breached_ids": ["t1", "t2", "t9"],
                                "breach_counts": {"P0": 2, "P1": 0, "P2": 0, "P3": 1},
                            },
                        },
                        {
                            "name": "zero_timestamp_resolved_not_treated_as_null",
                            "args": [
                                [
                                    {"ticket_id": "z1", "priority": "P0", "created_at": 0, "resolved_at": 0},
                                ],
                                {"P0": 10, "P1": 20},
                                100,
                            ],
                            "expected": {
                                "breached_ids": [],
                                "breach_counts": {"P0": 0, "P1": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N + B log B)", "space": "O(N)"},
                    "hint_ladder": [
                        "Initialize `breach_counts` with every priority key from `sla_limits` set to `0`.",
                        "For each ticket, compute `end_time = resolved_at if resolved_at is not None else now`, then check `end_time - created_at > sla_limits[priority]`.",
                        "Append breaching `ticket_id`s to a list, increment `breach_counts[priority]`, and sort `breached_ids` before returning.",
                    ],
                    "hint_ladder_zh": [
                        "先用 `sla_limits` 中的全部键将 `breach_counts` 初始化为 `0`。",
                        "对每条工单显式判断 `resolved_at` 是否非空（避免 `0` 被误判为假值），计算耗时并与 `sla_limits[priority]` 做严格 `>` 比较。",
                        "记录违约 `ticket_id` 并累加对应优先级计数，最后对 `breached_ids` 按 ASCII 字典序排序返回。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Skill-Matched Load-Balanced Ticket Routing",
                    "title_zh": "Part 3：技能匹配与最低负载工单路由分配",
                    "prompt_markdown_en": """### Background
Your automated dispatcher routes incoming `"pending"` tickets to available support agents based on required skills, current workload, and capacity caps.

### Problem Statement
Write `route_tickets(tickets, agents)` (JS/TS: `routeTickets(tickets, agents)`):
- `tickets`: list of dicts:
  `{"ticket_id": str, "priority": str, "created_at": int, "status": str, "required_skill": str}`
- `agents`: list of dicts:
  `{"name": str, "online": bool, "skills": list[str], "current_load": int, "max_load": int}`

Rules:
1. Only route tickets with `status == "pending"`. Ignore tickets with any other status (they must **not** appear in the returned dict).
2. Process `"pending"` tickets in priority order (same as Part 1):
   - `priority`: `"P0"` > `"P1"` > `"P2"` > `"P3"`
   - `created_at` ascending
   - `ticket_id` ascending (standard ASCII)
3. For each pending ticket in sorted order, find all eligible agents who meet **all three** criteria:
   - `agent["online"]` is `True`
   - `ticket["required_skill"]` is in `agent["skills"]`
   - agent's live `current_load < agent["max_load"]`
4. If no eligible agent exists, assign `None` (`null` in JS/TS).
5. Otherwise, pick the eligible agent with the **lowest live `current_load`**, breaking ties by `agent["name"]` ascending (standard ASCII). Increment that agent's live `current_load` by `1` immediately so subsequent tickets see the updated load.
6. Return `{ticket_id: assigned_agent_name_or_null}` containing every `"pending"` ticket. Do not mutate the input `agents` list/dicts.

### Example
```text
tickets = [
  {"ticket_id": "t_low", "priority": "P2", "created_at": 10, "status": "pending", "required_skill": "billing"},
  {"ticket_id": "t_high", "priority": "P0", "created_at": 20, "status": "pending", "required_skill": "billing"},
  {"ticket_id": "t_mid", "priority": "P1", "created_at": 15, "status": "pending", "required_skill": "billing"},
  {"ticket_id": "t_closed", "priority": "P0", "created_at": 1, "status": "closed", "required_skill": "billing"}
]
agents = [
  {"name": "bob", "online": true, "skills": ["billing"], "current_load": 0, "max_load": 1},
  {"name": "alice", "online": true, "skills": ["billing", "auth"], "current_load": 0, "max_load": 1},
  {"name": "carol", "online": false, "skills": ["billing"], "current_load": 0, "max_load": 5}
]
Order: t_high -> alice (load 0->1), t_mid -> bob (load 0->1), t_low -> null (all online billing agents at max_load).
Output: {"t_high": "alice", "t_mid": "bob", "t_low": null}
```""",
                    "prompt_markdown_zh": """### 背景
自动派单系统需要将待分配（`"pending"`）工单按紧急程度依次路由给在线、具备对应技能且未达最大负载上限的客服坐席。

### 题目要求
实现 `route_tickets(tickets, agents)`（JS/TS 为 `routeTickets(tickets, agents)`）：
- `tickets`：列表，每项为 `{"ticket_id": str, "priority": str, "created_at": int, "status": str, "required_skill": str}`
- `agents`：列表，每项为 `{"name": str, "online": bool, "skills": list[str], "current_load": int, "max_load": int}`

处理规则：
1. 仅分配 `status == "pending"` 的工单；其他状态的工单忽略且不出现在返回字典中。
2. 将 `"pending"` 工单按 Part 1 相同的优先级顺序排序（`P0 > P1 > P2 > P3`，其次 `created_at` 升序，其次 `ticket_id` ASCII 升序）。
3. 依次为每条待分配工单筛选满足以下全部条件的候选坐席：
   - `online == True`
   - `skills` 包含工单的 `required_skill`
   - 坐席当前的实时负载 `current_load < max_load`
4. 若无符合条件的坐席，该工单分配结果为 `None`（JS/TS 为 `null`）。
5. 否则选择**当前实时负载最低**的坐席（负载相同时按 `name` 标准 ASCII 字典序升序），并**立即**将其负载 `+1`，以便后续工单看到最新负载。
6. 返回 `{ticket_id: agent_name_or_null}`（请勿原地修改调用方传入的 `agents` 对象）。""",
                    "glossary_en": {
                        "least-loaded routing": "Dispatching each work item to the eligible worker with the smallest active workload to balance queue pressure.",
                        "capacity cap (`max_load`)": "Hard upper limit on concurrent tickets an agent can handle before additional tickets remain unassigned (`null`).",
                    },
                    "glossary_zh": {
                        "最低负载路由 (Least-Loaded Routing)": "将任务派发给当前活跃工单数最少的合格坐席，实现动态负载均衡。",
                        "负载上限 (`max_load`)": "坐席可同时处理的最大工单数，达到上限后不再接收新工单。",
                    },
                    "reading_traps": [
                        "Only route `status == \"pending\"` tickets and omit non-pending tickets from the returned map",
                        "Sort pending tickets by `(priority, created_at, ticket_id)` BEFORE routing so high-priority tickets claim scarce agent capacity first",
                        "Increment the chosen agent's load immediately inside the loop so subsequent tickets balance across agents",
                        "Check `online == True`, skill membership, AND `load < max_load`, and never mutate the caller's input objects",
                    ],
                    "entry_function": {
                        "python": "route_tickets",
                        "javascript": "routeTickets",
                        "typescript": "routeTickets",
                    },
                    "starter_code": {
                        "python": """def route_tickets(tickets: list[dict], agents: list[dict]) -> dict[str, str | None]:
    # Write your solution here
    pass
""",
                        "javascript": """function routeTickets(tickets, agents) {
  // Write your solution here
}
""",
                        "typescript": """function routeTickets(
  tickets: Array<{
    ticket_id: string;
    priority: string;
    created_at: number;
    status: string;
    required_skill: string;
  }>,
  agents: Array<{
    name: string;
    online: boolean;
    skills: string[];
    current_load: number;
    max_load: number;
  }>
): Record<string, string | null> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def route_tickets(tickets: list[dict], agents: list[dict]) -> dict[str, str | None]:
    rank = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
    pending = [t for t in tickets if t.get("status") == "pending"]
    pending.sort(key=lambda t: (rank[t["priority"]], int(t["created_at"]), t["ticket_id"]))

    pool = [
        {
            "name": a["name"],
            "skills": set(a.get("skills") or []),
            "load": int(a["current_load"]),
            "max_load": int(a["max_load"]),
        }
        for a in agents
        if a.get("online")
    ]

    assignments: dict[str, str | None] = {}
    for t in pending:
        skill = t["required_skill"]
        best_agent = None
        for agent in pool:
            if skill not in agent["skills"] or agent["load"] >= agent["max_load"]:
                continue
            if best_agent is None or (agent["load"], agent["name"]) < (
                best_agent["load"],
                best_agent["name"],
            ):
                best_agent = agent

        if best_agent is None:
            assignments[t["ticket_id"]] = None
        else:
            best_agent["load"] += 1
            assignments[t["ticket_id"]] = best_agent["name"]

    return assignments
""",
                        "javascript": """function routeTickets(tickets, agents) {
  const rank = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const pending = tickets.filter((t) => t.status === "pending");
  pending.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    if (a.created_at !== b.created_at) return a.created_at - b.created_at;
    return a.ticket_id < b.ticket_id ? -1 : a.ticket_id > b.ticket_id ? 1 : 0;
  });

  const pool = agents
    .filter((a) => Boolean(a.online))
    .map((a) => ({
      name: a.name,
      skills: new Set(a.skills || []),
      load: a.current_load,
      maxLoad: a.max_load,
    }));

  const assignments = {};
  for (const t of pending) {
    const skill = t.required_skill;
    let best = null;
    for (const agent of pool) {
      if (!agent.skills.has(skill) || agent.load >= agent.maxLoad) continue;
      if (
        best === null ||
        agent.load < best.load ||
        (agent.load === best.load && agent.name < best.name)
      ) {
        best = agent;
      }
    }
    if (best === null) {
      assignments[t.ticket_id] = null;
    } else {
      best.load += 1;
      assignments[t.ticket_id] = best.name;
    }
  }

  return assignments;
}
""",
                        "typescript": """function routeTickets(
  tickets: Array<{
    ticket_id: string;
    priority: string;
    created_at: number;
    status: string;
    required_skill: string;
  }>,
  agents: Array<{
    name: string;
    online: boolean;
    skills: string[];
    current_load: number;
    max_load: number;
  }>
): Record<string, string | null> {
  const rank: Record<string, number> = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const pending = tickets.filter((t) => t.status === "pending");
  pending.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    if (a.created_at !== b.created_at) return a.created_at - b.created_at;
    return a.ticket_id < b.ticket_id ? -1 : a.ticket_id > b.ticket_id ? 1 : 0;
  });

  const pool: Array<{ name: string; skills: Set<string>; load: number; maxLoad: number }> =
    agents
      .filter((a) => Boolean(a.online))
      .map((a) => ({
        name: a.name,
        skills: new Set<string>(a.skills || []),
        load: a.current_load,
        maxLoad: a.max_load,
      }));

  const assignments: Record<string, string | null> = {};
  for (const t of pending) {
    const skill = t.required_skill;
    let best: { name: string; skills: Set<string>; load: number; maxLoad: number } | null =
      null;
    for (const agent of pool) {
      if (!agent.skills.has(skill) || agent.load >= agent.maxLoad) continue;
      if (
        best === null ||
        agent.load < best.load ||
        (agent.load === best.load && agent.name < best.name)
      ) {
        best = agent;
      }
    }
    if (best === null) {
      assignments[t.ticket_id] = null;
    } else {
      best.load += 1;
      assignments[t.ticket_id] = best.name;
    }
  }

  return assignments;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "priority_order_skill_load_balance_and_tie_break",
                            "args": [
                                [
                                    {"ticket_id": "t_low", "priority": "P2", "created_at": 10, "status": "pending", "required_skill": "billing"},
                                    {"ticket_id": "t_high", "priority": "P0", "created_at": 20, "status": "pending", "required_skill": "billing"},
                                    {"ticket_id": "t_mid", "priority": "P1", "created_at": 15, "status": "pending", "required_skill": "billing"},
                                    {"ticket_id": "t_closed", "priority": "P0", "created_at": 1, "status": "closed", "required_skill": "billing"},
                                ],
                                [
                                    {"name": "bob", "online": True, "skills": ["billing"], "current_load": 0, "max_load": 1},
                                    {"name": "alice", "online": True, "skills": ["billing", "auth"], "current_load": 0, "max_load": 1},
                                    {"name": "carol", "online": False, "skills": ["billing"], "current_load": 0, "max_load": 5},
                                ],
                            ],
                            "expected": {
                                "t_high": "alice",
                                "t_mid": "bob",
                                "t_low": None,
                            },
                        },
                        {
                            "name": "dynamic_load_increment_balances_agents",
                            "args": [
                                [
                                    {"ticket_id": "t1", "priority": "P1", "created_at": 1, "status": "pending", "required_skill": "api"},
                                    {"ticket_id": "t2", "priority": "P1", "created_at": 2, "status": "pending", "required_skill": "api"},
                                    {"ticket_id": "t3", "priority": "P1", "created_at": 3, "status": "pending", "required_skill": "api"},
                                ],
                                [
                                    {"name": "dan", "online": True, "skills": ["api"], "current_load": 1, "max_load": 4},
                                    {"name": "eva", "online": True, "skills": ["api"], "current_load": 0, "max_load": 4},
                                ],
                            ],
                            "expected": {
                                "t1": "eva",
                                "t2": "dan",
                                "t3": "eva",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "no_matching_skill_returns_null",
                            "args": [
                                [
                                    {"ticket_id": "t1", "priority": "P0", "created_at": 1, "status": "pending", "required_skill": "infra"},
                                ],
                                [
                                    {"name": "alice", "online": True, "skills": ["billing"], "current_load": 0, "max_load": 5},
                                ],
                            ],
                            "expected": {"t1": None},
                        },
                        {
                            "name": "agent_at_max_load_and_non_pending_omitted",
                            "args": [
                                [
                                    {"ticket_id": "t_open", "priority": "P0", "created_at": 1, "status": "open", "required_skill": "auth"},
                                    {"ticket_id": "t_p", "priority": "P1", "created_at": 2, "status": "pending", "required_skill": "auth"},
                                ],
                                [
                                    {"name": "sam", "online": True, "skills": ["auth"], "current_load": 2, "max_load": 2},
                                ],
                            ],
                            "expected": {"t_p": None},
                        },
                        {
                            "name": "no_pending_tickets",
                            "args": [
                                [
                                    {"ticket_id": "t1", "priority": "P1", "created_at": 5, "status": "in_progress", "required_skill": "api"},
                                ],
                                [
                                    {"name": "amy", "online": True, "skills": ["api"], "current_load": 0, "max_load": 3},
                                ],
                            ],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(T log T + T * A)", "space": "O(T + A)"},
                    "hint_ladder": [
                        "Filter for `status == \"pending\"` and sort them by `(priority_rank, created_at, ticket_id)`.",
                        "Build a local copy of online agents with their `skills` converted to a Set and a mutable `load` counter.",
                        "For each pending ticket, scan the online pool for agents with the required skill and `load < max_load`, pick minimum `(load, name)`, increment `load`, or store `None`/`null`.",
                    ],
                    "hint_ladder_zh": [
                        "先筛选 `status == \"pending\"` 的工单并按 `(priority_rank, created_at, ticket_id)` 排序。",
                        "仅保留在线坐席并拷贝本地状态（将 `skills` 转为集合并维护可变的 `load` 计数），避免污染入参。",
                        "依次为每条工单扫描满足技能与 `load < max_load` 的坐席，选择 `(load, name)` 最小者并将负载 `+1`；无合格坐席则记为 `None`/`null`。",
                    ],
                },
            ],
        },
    },
]
