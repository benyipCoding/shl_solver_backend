"""Junior-level Karat bilingual (EN + ZH) seed question pack for the Frontend track.

Exports `FRONTEND_JUNIOR_SEED_SETS: list[dict]` containing 4 progressive 3-part
Karat mock interview sets tailored for Junior Frontend Engineers (0-2 years experience)
in JavaScript & TypeScript:
1. frontend-search-autocomplete-junior (junior)
2. frontend-table-filter-sort-junior (junior)
3. frontend-notification-toast-junior (junior)
4. frontend-tree-menu-junior (junior)
"""
from __future__ import annotations


FRONTEND_JUNIOR_SEED_SETS: list[dict] = [
    # =========================================================================
    # FRONTEND JUNIOR 1: Search Autocomplete Ranking, Highlight & Recent History
    # =========================================================================
    {
        "slug": "frontend-search-autocomplete-junior",
        "title": "Search Autocomplete Ranking, Highlight Segments & Recent History",
        "domain": "frontend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Search Autocomplete Ranking, Highlight Segments & Recent History",
            "title_zh": "搜索框自动补全排序、关键词高亮分段与历史记录管理",
            "domain": "frontend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build the pure-logic core for a search autocomplete component: tiered case-insensitive suggestion ranking, XSS-safe highlight segmentation for React rendering, and bounded MRU recent-search history management.",
            "summary_zh": "实现搜索框自动补全组件的核心纯逻辑引擎，涵盖大小写不敏感的分级候选排序、适用于 React 安全渲染的关键词高亮分段拆分，以及带容量上限的 MRU 最近搜索历史管理。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Debounce vs Throttle for Search Autocomplete Inputs",
                    "topic_zh": "搜索自动补全输入中的防抖（Debounce）与节流（Throttle）",
                    "prompt_en": "When building a search box that queries an autocomplete API on user input, would you choose debounce or throttle? Explain the difference in how each behaves, what race condition can happen when an older request resolves after a newer one, and how you prevent stale results from overwriting fresh results.",
                    "prompt_zh": "在实现用户输入即请求后端接口的搜索自动补全框时，你会选择防抖（Debounce）还是节流（Throttle）？请解释两者的行为差异；如果较早发出的请求比新请求更晚返回（竞态条件），会出现什么问题，又该如何避免过期结果覆盖最新结果？",
                    "key_points": [
                        "Debounce waits until the user pauses typing (e.g., 200-300ms) before firing one request, avoiding wasted API calls on every keystroke",
                        "Throttle fires at most once per fixed interval and is better suited to continuous streams like scroll or window resize",
                        "Out-of-order network responses (race conditions) can cause an earlier query like 're' to overwrite results for 'react'",
                        "Prevent stale UI updates using `AbortController` cleanup in `useEffect` or a monotonic request ID / boolean `ignore` flag",
                    ],
                    "follow_ups": [
                        "What should happen immediately when the user clears the input back to an empty string?",
                        "How can client-side caching or local filtering make the search box feel instant before the network responds?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Semantic HTML & Keyboard Accessibility for Autocomplete Dropdowns",
                    "topic_zh": "下拉自动补全菜单的语义化 HTML 与键盘无障碍支持",
                    "prompt_en": "How do you make a custom autocomplete dropdown fully usable with only a keyboard and a screen reader? Walk through handling `ArrowDown`, `ArrowUp`, `Enter`, and `Escape`, as well as the key ARIA attributes needed on the input and dropdown options.",
                    "prompt_zh": "如何让自定义自动补全下拉菜单在纯键盘操作和屏幕阅读器下也能无障碍使用？请说明 `ArrowDown`、`ArrowUp`、`Enter`、`Escape` 键的交互逻辑，以及输入框和下拉选项上需要配置哪些关键 ARIA 属性。",
                    "key_points": [
                        "Keep DOM focus on the `<input role='combobox'>` with `aria-expanded`, `aria-controls`, and `aria-activedescendant` pointing to the highlighted option ID",
                        "Render the dropdown list with `role='listbox'` and each item as `role='option'` with `aria-selected='true' | 'false'`",
                        "Handle `ArrowDown` / `ArrowUp` (calling `e.preventDefault()` to stop cursor movement inside the input), `Enter` to commit the active option, and `Escape` to close the menu",
                        "Avoid the `onBlur` vs `onClick` race where blurring closes the list before a click registers (e.g., handle selection or prevent blur on `onMouseDown`)",
                    ],
                    "follow_ups": [
                        "How would you announce the number of matching results to screen-reader users without stealing focus?",
                        "Why should interactive items inside a dropdown avoid non-semantic clickable `<div>` elements without roles or keyboard handlers?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Case-Insensitive Ranked Autocomplete Suggestions",
                    "title_zh": "Part 1：大小写不敏感的自动补全候选排序",
                    "prompt_markdown_en": """### Background
A frontend search bar filters a local catalog of suggestion strings as the user types and shows the top `limit` matches ranked by relevance.

### Problem Statement
Implement `rankSuggestions(items, query, limit)`:
- `items`: array of candidate label strings (`string[]`). Do **not** mutate `items`.
- `query`: user search input (`string`). Normalize by trimming leading/trailing whitespace and lowercasing: `q = query.trim().toLowerCase()`.
- `limit`: maximum number of suggestions to return (`number`).
- If `q === ""` or `limit <= 0`, return `[]`.
- Filter `items` to keep only items whose lowercase value (`lower = item.toLowerCase()`) matches `q`, assigning each match a relevance tier:
  1. **Tier 0 (Exact match)**: `lower === q`
  2. **Tier 1 (Prefix match)**: `lower.startsWith(q)` (and not exact)
  3. **Tier 2 (Substring match)**: `lower.includes(q)` (and not exact or prefix)
- Sort matching items by:
  1. Tier ascending (`0` before `1` before `2`)
  2. Alphabetically case-insensitive using standard lexicographical string comparison on `item.toLowerCase()` (`a < b ? -1 : a > b ? 1 : 0`)
  3. If two items tie case-insensitively, break ties by exact string comparison (`a < b ? -1 : a > b ? 1 : 0`)
- Return the top `limit` original strings.

### Example
```js
rankSuggestions(
  ["React Router", "react", "Pre-React", "ReactDOM", "Vue"],
  "  ReAcT  ",
  3
);
// -> ["react", "React Router", "ReactDOM"]
```""",
                    "prompt_markdown_zh": """### 业务背景
前端搜索框会在用户输入时对本地候选词列表进行实时过滤，并按相关度从高到低展示前 `limit` 条建议。

### 题目要求
实现 `rankSuggestions(items, query, limit)`：
- `items`：候选标签字符串数组（`string[]`）。**不得修改**原数组。
- `query`：用户输入字符串。先去除首尾空白并转为小写：`q = query.trim().toLowerCase()`。
- `limit`：最多返回的候选数量（`number`）。
- 若 `q === ""` 或 `limit <= 0`，直接返回 `[]`。
- 保留小写形式（`lower = item.toLowerCase()`）命中 `q` 的候选项，并按如下优先级分层：
  1. **Tier 0（完全匹配）**：`lower === q`
  2. **Tier 1（前缀匹配）**：`lower.startsWith(q)`（且非完全匹配）
  3. **Tier 2（子串匹配）**：`lower.includes(q)`（且非完全/前缀匹配）
- 排序规则：
  1. 优先级层级升序（`0 < 1 < 2`）
  2. 同层级内按 `item.toLowerCase()` 的标准字典序升序排列（`a < b ? -1 : a > b ? 1 : 0`）
  3. 若忽略大小写后仍相等，则按原始字符串的字典序升序打破平局（`a < b ? -1 : a > b ? 1 : 0`）
- 返回前 `limit` 个原始字符串（保留原始大小写）。

### 示例
```js
rankSuggestions(
  ["React Router", "react", "Pre-React", "ReactDOM", "Vue"],
  "  ReAcT  ",
  3
);
// -> ["react", "React Router", "ReactDOM"]
```""",
                    "glossary_en": {
                        "exact match": "A candidate whose lowercased text equals the trimmed, lowercased query.",
                        "prefix match": "A candidate that starts with the query but is longer than it.",
                        "substring match": "A candidate containing the query somewhere after index 0.",
                    },
                    "glossary_zh": {
                        "完全匹配 (Exact Match)": "转小写后与归一化查询串完全一致的候选项。",
                        "前缀匹配 (Prefix Match)": "转小写后以查询串开头但长度更长的候选项。",
                        "子串匹配 (Substring Match)": "转小写后在非开头位置包含查询串的候选项。",
                    },
                    "reading_traps": [
                        "Trim leading and trailing spaces from `query`; whitespace-only queries must return `[]`",
                        "Preserve each item's original casing in the returned array even though matching and primary alphabetical sorting are case-insensitive",
                        "Avoid locale-dependent `localeCompare` differences by comparing strings directly with `<` and `>`",
                    ],
                    "entry_function": {
                        "javascript": "rankSuggestions",
                        "typescript": "rankSuggestions",
                    },
                    "starter_code": {
                        "javascript": """function rankSuggestions(items, query, limit) {
  // Return top `limit` suggestions ranked: exact > prefix > substring, tie-break alphabetically
  return [];
}
""",
                        "typescript": """function rankSuggestions(items: string[], query: string, limit: number): string[] {
  // Return top `limit` suggestions ranked: exact > prefix > substring, tie-break alphabetically
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function rankSuggestions(items, query, limit) {
  const q = String(query || "").trim().toLowerCase();
  if (!q || limit <= 0) return [];

  const matched = [];
  for (const item of items) {
    const lower = item.toLowerCase();
    let tier = -1;
    if (lower === q) {
      tier = 0;
    } else if (lower.startsWith(q)) {
      tier = 1;
    } else if (lower.includes(q)) {
      tier = 2;
    }
    if (tier !== -1) {
      matched.push({ item, lower, tier });
    }
  }

  matched.sort((a, b) => {
    if (a.tier !== b.tier) return a.tier - b.tier;
    if (a.lower !== b.lower) return a.lower < b.lower ? -1 : 1;
    if (a.item !== b.item) return a.item < b.item ? -1 : 1;
    return 0;
  });

  return matched.slice(0, limit).map((entry) => entry.item);
}
""",
                        "typescript": """interface RankedItem {
  item: string;
  lower: string;
  tier: number;
}

function rankSuggestions(items: string[], query: string, limit: number): string[] {
  const q = String(query || "").trim().toLowerCase();
  if (!q || limit <= 0) return [];

  const matched: RankedItem[] = [];
  for (const item of items) {
    const lower = item.toLowerCase();
    let tier = -1;
    if (lower === q) {
      tier = 0;
    } else if (lower.startsWith(q)) {
      tier = 1;
    } else if (lower.includes(q)) {
      tier = 2;
    }
    if (tier !== -1) {
      matched.push({ item, lower, tier });
    }
  }

  matched.sort((a, b) => {
    if (a.tier !== b.tier) return a.tier - b.tier;
    if (a.lower !== b.lower) return a.lower < b.lower ? -1 : 1;
    if (a.item !== b.item) return a.item < b.item ? -1 : 1;
    return 0;
  });

  return matched.slice(0, limit).map((entry) => entry.item);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "exact_prefix_substring_tiers",
                            "mode": "function",
                            "args": [
                                ["React Router", "react", "Pre-React", "ReactDOM", "Vue"],
                                "  ReAcT  ",
                                4,
                            ],
                            "expected": ["react", "React Router", "ReactDOM", "Pre-React"],
                        },
                        {
                            "name": "limit_truncation_and_alpha_tiebreak",
                            "mode": "function",
                            "args": [
                                ["banana", "Band", "ban", "Aban", "bandana", "Banjo"],
                                "ban",
                                3,
                            ],
                            "expected": ["ban", "banana", "Band"],
                        },
                        {
                            "name": "whitespace_only_query_returns_empty",
                            "mode": "function",
                            "args": [
                                ["Alpha", "Beta"],
                                "   ",
                                5,
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "no_matches_returns_empty",
                            "mode": "function",
                            "args": [
                                ["Apple", "Orange", "Grape"],
                                "xyz",
                                5,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "zero_limit_returns_empty",
                            "mode": "function",
                            "args": [
                                ["React", "Redux"],
                                "re",
                                0,
                            ],
                            "expected": [],
                        },
                        {
                            "name": "case_only_tiebreak_and_substring_ordering",
                            "mode": "function",
                            "args": [
                                ["api", "API", "ApiClient", "z-api", "ApiKey", "my-api"],
                                "api",
                                6,
                            ],
                            "expected": ["API", "api", "ApiClient", "ApiKey", "my-api", "z-api"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N * L + M log M)", "space": "O(M)"},
                    "hint_ladder": [
                        "Normalize `query` once with `query.trim().toLowerCase()`, and return early if it is empty or `limit <= 0`.",
                        "Compute each matching item's tier (`0` exact, `1` prefix, `2` substring) and store `{ item, lower, tier }` so you avoid recomputing `.toLowerCase()` inside `.sort()`.",
                        "Sort by `tier`, then `lower`, then `item`, and slice the first `limit` items.",
                    ],
                    "hint_ladder_zh": [
                        "先对 `query` 执行 `trim().toLowerCase()` 归一化；若为空串或 `limit <= 0` 直接返回 `[]`。",
                        "遍历候选项计算匹配层级（0=完全匹配、1=前缀匹配、2=子串匹配），缓存 `{ item, lower, tier }` 避免排序时重复转换大小写。",
                        "按 `tier` -> `lower` -> `item` 依次比较排序，最后截取前 `limit` 条原字符串。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: XSS-Safe Keyword Highlight Segments",
                    "title_zh": "Part 2：防 XSS 的关键词高亮分段拆分",
                    "prompt_markdown_en": """### Background
Injecting `<mark>` tags into strings with `dangerouslySetInnerHTML` exposes React apps to XSS attacks. Instead, production search dropdowns split each suggestion string into structured text segments so JSX can render `<mark>` safely.

### Problem Statement
Implement `highlightMatches(text, query)`:
- `text`: suggestion label string (`string`).
- `query`: user search query (`string`). Trim leading/trailing spaces: `q = query.trim()`.
- Return an array of `{ text: string, matched: boolean }` segments:
  - If `text === ""`, return `[]`.
  - If `q === ""`, return `[{ text, matched: false }]`.
  - Scan `text` **left-to-right** to find all **non-overlapping**, **case-insensitive** occurrences of `q`:
    - After matching at index `idx`, continue searching from `idx + q.length` (so `"bananana"` with `"ana"` matches indices `1..3` and `5..7`).
    - Emit every non-empty gap before/between/after matches as `{ text: slice, matched: false }`.
    - Emit each matched occurrence as its own `{ text: slice, matched: true }` segment (preserve the original casing from `text`; do **not** merge adjacent matched occurrences).
  - Treat `q` as a **literal substring**, NOT a regular expression (characters like `+`, `.`, `(`, `)`, `[`, `]` must match literally without throwing).

### Example
```js
highlightMatches("JavaScript & TypeScript", "script");
// -> [
//   { text: "Java", matched: false },
//   { text: "Script", matched: true },
//   { text: " & Type", matched: false },
//   { text: "Script", matched: true },
// ]
```""",
                    "prompt_markdown_zh": """### 业务背景
在 React 中用 `dangerouslySetInnerHTML` 拼接 `<mark>` 标签实现搜索高亮容易引入 XSS 安全漏洞。工程实践通常把文本拆分为结构化分段数组，再由 JSX 安全渲染高亮标签。

### 题目要求
实现 `highlightMatches(text, query)`：
- `text`：候选标签原文本（`string`）。
- `query`：搜索词（`string`），先去除首尾空白：`q = query.trim()`。
- 返回 `{ text: string, matched: boolean }[]` 分段数组：
  - 若 `text === ""`，返回 `[]`。
  - 若 `q === ""`，返回 `[{ text, matched: false }]`。
  - 从左到右扫描 `text`，找出所有**不重叠**且**大小写不敏感**的 `q` 出现位置：
    - 在位置 `idx` 命中后，下一次查找从 `idx + q.length` 开始（例如 `"bananana"` 匹配 `"ana"` 会命中 `1..3` 和 `5..7`）。
    - 匹配前、匹配间及匹配后的非空普通文本输出为 `{ text: slice, matched: false }`。
    - 每次命中各自输出为一个 `{ text: slice, matched: true }`（保留 `text` 原始大小写，**不要合并**相邻的命中分段）。
  - `q` 必须作为**字面量子串**匹配，而非正则表达式（遇到 `+`、`.`、`(`、`)` 等正则元字符不得报错或误匹配）。

### 示例
```js
highlightMatches("JavaScript & TypeScript", "script");
// -> [
//   { text: "Java", matched: false },
//   { text: "Script", matched: true },
//   { text: " & Type", matched: false },
//   { text: "Script", matched: true },
// ]
```""",
                    "glossary_en": {
                        "non-overlapping match": "After matching a substring ending at index `end`, the next match search begins at `end` rather than `start + 1`.",
                        "XSS-safe rendering": "Representing rich text as plain data segments rendered through JSX text nodes instead of injecting raw HTML strings.",
                    },
                    "glossary_zh": {
                        "不重叠匹配 (Non-overlapping Match)": "命中一次后，下次扫描从当前命中的结束位置继续，不与已命中字符重叠。",
                        "防 XSS 渲染 (XSS-Safe Rendering)": "用纯数据结构驱动 JSX 文本节点渲染高亮，避免使用 `dangerouslySetInnerHTML`。",
                    },
                    "reading_traps": [
                        "Using `new RegExp(query, 'gi')` without escaping crashes on queries like `'c++'` or `'(v2)'`; prefer `indexOf` on lowercased strings",
                        "Preserve the original casing from `text` by slicing `text`, not `lowerText`",
                        "Do not emit empty `{ text: '', matched: false }` segments when a match starts at index 0 or ends at `text.length`",
                    ],
                    "entry_function": {
                        "javascript": "highlightMatches",
                        "typescript": "highlightMatches",
                    },
                    "starter_code": {
                        "javascript": """function highlightMatches(text, query) {
  // Return array of { text, matched } segments for safe React rendering
  return [];
}
""",
                        "typescript": """interface HighlightSegment {
  text: string;
  matched: boolean;
}

function highlightMatches(text: string, query: string): HighlightSegment[] {
  // Return array of { text, matched } segments for safe React rendering
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function highlightMatches(text, query) {
  if (!text) return [];
  const q = String(query || "").trim();
  if (!q) return [{ text, matched: false }];

  const lowerText = text.toLowerCase();
  const lowerQ = q.toLowerCase();
  const segments = [];
  let cursor = 0;

  while (cursor < text.length) {
    const idx = lowerText.indexOf(lowerQ, cursor);
    if (idx === -1) {
      segments.push({ text: text.slice(cursor), matched: false });
      break;
    }
    if (idx > cursor) {
      segments.push({ text: text.slice(cursor, idx), matched: false });
    }
    segments.push({ text: text.slice(idx, idx + q.length), matched: true });
    cursor = idx + q.length;
  }

  return segments;
}
""",
                        "typescript": """interface HighlightSegment {
  text: string;
  matched: boolean;
}

function highlightMatches(text: string, query: string): HighlightSegment[] {
  if (!text) return [];
  const q = String(query || "").trim();
  if (!q) return [{ text, matched: false }];

  const lowerText = text.toLowerCase();
  const lowerQ = q.toLowerCase();
  const segments: HighlightSegment[] = [];
  let cursor = 0;

  while (cursor < text.length) {
    const idx = lowerText.indexOf(lowerQ, cursor);
    if (idx === -1) {
      segments.push({ text: text.slice(cursor), matched: false });
      break;
    }
    if (idx > cursor) {
      segments.push({ text: text.slice(cursor, idx), matched: false });
    }
    segments.push({ text: text.slice(idx, idx + q.length), matched: true });
    cursor = idx + q.length;
  }

  return segments;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "multiple_case_insensitive_matches",
                            "mode": "function",
                            "args": ["JavaScript & TypeScript", "script"],
                            "expected": [
                                {"text": "Java", "matched": False},
                                {"text": "Script", "matched": True},
                                {"text": " & Type", "matched": False},
                                {"text": "Script", "matched": True},
                            ],
                        },
                        {
                            "name": "no_match_returns_single_unmatched_segment",
                            "mode": "function",
                            "args": ["React Hooks", "vue"],
                            "expected": [{"text": "React Hooks", "matched": False}],
                        },
                        {
                            "name": "whitespace_query_returns_full_unmatched_text",
                            "mode": "function",
                            "args": ["Dashboard", "   "],
                            "expected": [{"text": "Dashboard", "matched": False}],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_text_returns_empty_array",
                            "mode": "function",
                            "args": ["", "abc"],
                            "expected": [],
                        },
                        {
                            "name": "non_overlapping_left_to_right_scan",
                            "mode": "function",
                            "args": ["bananana", "ana"],
                            "expected": [
                                {"text": "b", "matched": False},
                                {"text": "ana", "matched": True},
                                {"text": "n", "matched": False},
                                {"text": "ana", "matched": True},
                            ],
                        },
                        {
                            "name": "regex_special_chars_treated_literally",
                            "mode": "function",
                            "args": ["Learn C++ & Node.js (v20)", "c++"],
                            "expected": [
                                {"text": "Learn ", "matched": False},
                                {"text": "C++", "matched": True},
                                {"text": " & Node.js (v20)", "matched": False},
                            ],
                        },
                        {
                            "name": "adjacent_matches_preserved_separately",
                            "mode": "function",
                            "args": ["HaHa!", "ha"],
                            "expected": [
                                {"text": "Ha", "matched": True},
                                {"text": "Ha", "matched": True},
                                {"text": "!", "matched": False},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Handle the edge cases first: empty `text` -> `[]`, empty trimmed `query` -> `[{ text, matched: false }]`.",
                        "Use a `cursor` pointer and `lowerText.indexOf(lowerQ, cursor)` in a loop so regex metacharacters never cause errors.",
                        "Always slice from the original `text` (not `lowerText`) and advance `cursor = idx + q.length` for non-overlapping matches.",
                    ],
                    "hint_ladder_zh": [
                        "先处理边界：`text` 为空返回 `[]`，`query.trim()` 为空返回 `[{ text, matched: false }]`。",
                        "使用游标 `cursor` 配合 `lowerText.indexOf(lowerQ, cursor)` 循环扫描，天然避免正则特殊字符转义问题。",
                        "切片务必从原 `text` 截取以保留大小写，每次命中后将 `cursor` 推进至 `idx + q.length`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Bounded MRU Recent Search History",
                    "title_zh": "Part 3：有容量上限的 MRU 最近搜索历史",
                    "prompt_markdown_en": """### Background
When the search input is focused and empty, the dropdown displays the user's recent searches in Most Recently Used (MRU) order, capped at a fixed maximum length.

### Problem Statement
Implement `simulateRecentSearches(events, limit)`:
- `events`: ordered list of history action objects:
  - `{ type: "add", query: string }`:
    - Normalize by trimming whitespace: `cleaned = (event.query || "").trim()`.
    - If `cleaned === ""` or `limit <= 0`, ignore the event.
    - Deduplicate **case-insensitively**: if an existing item matches `item.toLowerCase() === cleaned.toLowerCase()`, remove the old item from its previous position.
    - Insert `cleaned` (with the **latest casing**) at the **front** (index `0`).
    - If history length now exceeds `limit`, evict the oldest item from the end.
  - `{ type: "remove", query: string }`:
    - Trim `event.query`. If non-empty, remove any entry matching case-insensitively. No-op if not found.
  - `{ type: "clear" }`:
    - Clear all history entries.
- Return the final `string[]` ordered from most recent (index `0`) to oldest.

### Example
```js
simulateRecentSearches(
  [
    { type: "add", query: "React" },
    { type: "add", query: "TypeScript" },
    { type: "add", query: "CSS Grid" },
    { type: "add", query: "  react  " },
    { type: "add", query: "Next.js" },
  ],
  3
);
// -> ["Next.js", "react", "CSS Grid"]
```""",
                    "prompt_markdown_zh": """### 业务背景
当搜索框聚焦且输入为空时，下拉框通常会以“最近使用优先（MRU）”的顺序展示用户的历史搜索词，并限制最大条数。

### 题目要求
实现 `simulateRecentSearches(events, limit)`：
- `events`：按时间顺序排列的操作事件数组：
  - `{ type: "add", query: string }`：
    - 去除首尾空白：`cleaned = (event.query || "").trim()`。
    - 若 `cleaned === ""` 或 `limit <= 0`，忽略该事件。
    - **大小写不敏感去重**：若列表中已存在 `item.toLowerCase() === cleaned.toLowerCase()` 的记录，先将其移除。
    - 将 `cleaned`（使用**最新提交的大小写**）插入列表**头部**（下标 `0`）。
    - 若超出 `limit`，淘汰列表末尾最旧的记录。
  - `{ type: "remove", query: string }`：
    - 对 `event.query` 去首尾空白；若非空则大小写不敏感地删除匹配项，不存在则无操作。
  - `{ type: "clear" }`：
    - 清空全部历史记录。
- 返回最终的字符串数组，按从最新（下标 `0`）到最旧排序。

### 示例
```js
simulateRecentSearches(
  [
    { type: "add", query: "React" },
    { type: "add", query: "TypeScript" },
    { type: "add", query: "CSS Grid" },
    { type: "add", query: "  react  " },
    { type: "add", query: "Next.js" },
  ],
  3
);
// -> ["Next.js", "react", "CSS Grid"]
```""",
                    "glossary_en": {
                        "MRU (Most Recently Used)": "Ordering policy that puts the most recently added or repeated item at index 0 and drops the oldest item at the tail when capacity is exceeded.",
                    },
                    "glossary_zh": {
                        "最近使用优先 (MRU)": "最新添加或重复搜索的词条排在最前（下标 0），超出容量时优先淘汰末尾最旧记录。",
                    },
                    "reading_traps": [
                        "Re-adding an existing query with different casing must replace the stored casing with the latest trimmed query and move it to index 0",
                        "Trim whitespace before checking emptiness or comparing queries; blank strings must not evict valid history",
                        "Handle `limit <= 0` gracefully by always returning `[]`",
                    ],
                    "entry_function": {
                        "javascript": "simulateRecentSearches",
                        "typescript": "simulateRecentSearches",
                    },
                    "starter_code": {
                        "javascript": """function simulateRecentSearches(events, limit) {
  // Simulate bounded MRU recent search history and return array (newest first)
  return [];
}
""",
                        "typescript": """type SearchHistoryEvent =
  | { type: "add"; query: string }
  | { type: "remove"; query: string }
  | { type: "clear" };

function simulateRecentSearches(events: SearchHistoryEvent[], limit: number): string[] {
  // Simulate bounded MRU recent search history and return array (newest first)
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateRecentSearches(events, limit) {
  let history = [];

  for (const event of events) {
    if (event.type === "clear") {
      history = [];
      continue;
    }

    const cleaned = String(event.query || "").trim();
    if (!cleaned) continue;
    const lower = cleaned.toLowerCase();

    if (event.type === "remove") {
      history = history.filter((item) => item.toLowerCase() !== lower);
    } else if (event.type === "add") {
      if (limit <= 0) continue;
      history = history.filter((item) => item.toLowerCase() !== lower);
      history.unshift(cleaned);
      if (history.length > limit) {
        history.length = limit;
      }
    }
  }

  return history;
}
""",
                        "typescript": """type SearchHistoryEvent =
  | { type: "add"; query: string }
  | { type: "remove"; query: string }
  | { type: "clear" };

function simulateRecentSearches(events: SearchHistoryEvent[], limit: number): string[] {
  let history: string[] = [];

  for (const event of events) {
    if (event.type === "clear") {
      history = [];
      continue;
    }

    const cleaned = String(event.query || "").trim();
    if (!cleaned) continue;
    const lower = cleaned.toLowerCase();

    if (event.type === "remove") {
      history = history.filter((item) => item.toLowerCase() !== lower);
    } else if (event.type === "add") {
      if (limit <= 0) continue;
      history = history.filter((item) => item.toLowerCase() !== lower);
      history.unshift(cleaned);
      if (history.length > limit) {
        history.length = limit;
      }
    }
  }

  return history;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "add_dedup_updates_casing_and_evicts_oldest",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "React"},
                                    {"type": "add", "query": "TypeScript"},
                                    {"type": "add", "query": "CSS Grid"},
                                    {"type": "add", "query": "  react  "},
                                    {"type": "add", "query": "Next.js"},
                                ],
                                3,
                            ],
                            "expected": ["Next.js", "react", "CSS Grid"],
                        },
                        {
                            "name": "remove_case_insensitive_and_clear",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "hooks"},
                                    {"type": "add", "query": "forms"},
                                    {"type": "remove", "query": "HOOKS"},
                                    {"type": "add", "query": "tables"},
                                    {"type": "clear"},
                                    {"type": "add", "query": "modals"},
                                ],
                                4,
                            ],
                            "expected": ["modals"],
                        },
                        {
                            "name": "remove_preserves_order_and_frees_slot",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "Alpha"},
                                    {"type": "add", "query": "Beta"},
                                    {"type": "add", "query": "Gamma"},
                                    {"type": "remove", "query": "beta"},
                                    {"type": "add", "query": "Delta"},
                                ],
                                3,
                            ],
                            "expected": ["Delta", "Gamma", "Alpha"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "ignore_blank_queries_and_missing_remove",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "   "},
                                    {"type": "add", "query": "Vite"},
                                    {"type": "remove", "query": "Webpack"},
                                    {"type": "add", "query": ""},
                                    {"type": "add", "query": "Vitest"},
                                    {"type": "add", "query": "VITE"},
                                ],
                                2,
                            ],
                            "expected": ["VITE", "Vitest"],
                        },
                        {
                            "name": "limit_one_replaces_and_updates_casing",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "a"},
                                    {"type": "add", "query": "b"},
                                    {"type": "add", "query": "B"},
                                ],
                                1,
                            ],
                            "expected": ["B"],
                        },
                        {
                            "name": "limit_zero_always_returns_empty",
                            "mode": "function",
                            "args": [
                                [
                                    {"type": "add", "query": "React"},
                                    {"type": "add", "query": "Vue"},
                                ],
                                0,
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(E * L)", "space": "O(L)"},
                    "hint_ladder": [
                        "Trim `event.query` first and skip empty strings for `add` and `remove`.",
                        "For `add`, filter out any case-insensitive match from `history`, prepend the cleaned string with `unshift`, and truncate if `history.length > limit`.",
                        "Remember that `limit <= 0` should produce an empty array without storing items.",
                    ],
                    "hint_ladder_zh": [
                        "先对 `event.query` 执行 `trim()`，空字符串直接跳过。",
                        "处理 `add` 时，先大小写不敏感地过滤掉旧记录，再用 `unshift` 插入最新大小写的词条，并在超出 `limit` 时截断末尾。",
                        "注意 `limit <= 0` 时不应写入任何历史记录，最终返回 `[]`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND JUNIOR 2: Data Table Filter, Multi-Column Sort & Pagination Tokens
    # =========================================================================
    {
        "slug": "frontend-table-filter-sort-junior",
        "title": "Data Table Filter, Multi-Column Sort & Pagination Tokens",
        "domain": "frontend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Data Table Filter, Multi-Column Sort & Pagination Tokens",
            "title_zh": "数据表格多维筛选、多列稳定排序与分页页码生成",
            "domain": "frontend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Implement the core pure-function utilities powering an admin data table: immutable multi-criteria filtering, null-last multi-column stable sorting, and compact pagination token generation.",
            "summary_zh": "实现中后台数据表格的核心纯函数工具集，涵盖不可变多维筛选、空值置底的多列稳定排序，以及不产生冗余省略号的紧凑分页页码生成。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Why Array-Index React Keys Break Stateful Table Rows",
                    "topic_zh": "为什么数组下标 `key` 会破坏带状态的数据表格行",
                    "prompt_en": "Suppose a data table renders each row with `key={index}` and every row includes an uncontrolled checkbox or inline notes `<input>`. What concrete UI bugs appear when the user sorts or filters the table, and why does using a stable unique `row.id` key fix them?",
                    "prompt_zh": "假设数据表格使用数组下标 `key={index}` 渲染每一行，且每行带有非受控复选框或行内备注 `<input>`。当用户执行排序或筛选时会出现什么具体 Bug？为什么改用稳定的 `row.id` 作为 `key` 就能解决？",
                    "key_points": [
                        "React matches sibling elements across renders by `key`; when `key={index}` is used, position `0` after sorting still matches old position `0`",
                        "React reuses the existing DOM nodes and local component state at each index, leaving checkboxes, input drafts, or expanded row state attached to the wrong data record",
                        "Using a stable unique business ID (`key={row.id}`) lets React track identity across reorders and accurately unmount filtered-out rows",
                        "Generating random keys like `Math.random()` during render is also harmful because it forces full remounting and loses focus/state on every render",
                    ],
                    "follow_ups": [
                        "Are there any situations where using `key={index}` is safe?",
                        "How would you assign a stable key to a newly added unsaved table row before the backend returns a database ID?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "CSS Flexbox vs CSS Grid Layout Use Cases",
                    "topic_zh": "CSS Flexbox 与 CSS Grid 的典型布局场景对比",
                    "prompt_en": "When laying out an analytics dashboard containing a top toolbar, collapsible sidebar, responsive KPI cards, and a data table, how do you choose between CSS Flexbox and CSS Grid? Highlight 1D vs 2D alignment and content-driven vs track-driven sizing.",
                    "prompt_zh": "在布局包含顶部工具栏、可折叠侧边栏、响应式 KPI 卡片组和数据表格的后台页面时，你会如何选择 CSS Flexbox 与 CSS Grid？请重点说明一维与二维对齐、内容驱动与显式轨道尺寸的差异。",
                    "key_points": [
                        "Flexbox is designed for 1D flow along a single main axis (toolbars, button groups, badges, table header cells with sort icons) where intrinsic content size drives spacing",
                        "CSS Grid excels at 2D layouts (outer app shell with sidebar + header + main, responsive card grids with `repeat(auto-fit, minmax(240px, 1fr))`) where rows and columns align together",
                        "Wrapped Flexbox items size independently per row, whereas Grid keeps vertical column tracks strictly aligned across every row",
                        "Real dashboards combine both: Grid for outer structure and card grids, Flexbox inside individual toolbars and card headers",
                    ],
                    "follow_ups": [
                        "Why does a wide scrollable table inside a Flexbox or Grid child sometimes overflow the page unless `min-width: 0` is set?",
                        "How does `gap` compare to margins when spacing wrapped cards or toolbar controls?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Immutable Multi-Criteria Table Filter",
                    "title_zh": "Part 1：不可变多维表格筛选",
                    "prompt_markdown_en": """### Background
Admin dashboards let users combine a search box, dropdown filters (e.g., status/role), and numeric min/max range filters on client-side table rows.

### Problem Statement
Implement `filterTableRows(rows, criteria)` returning a **new array** of matching rows in their original order (do **not** mutate `rows` or any row object):
- `rows`: array of plain objects whose property values may be `string`, `number`, `boolean`, or `null`.
- `criteria`: object with optional filter conditions (a row must satisfy **all** active conditions):
  - `keyword?: string | null`: trim whitespace and lowercase. If non-empty:
    - If `searchFields` is a non-empty `string[]`, the row matches iff **at least one** field in `searchFields` has a `string` value whose lowercase form contains the keyword.
    - If `searchFields` is omitted or `null`, search across **all** own properties of the row whose value is a `string`.
    - If `searchFields` is explicitly `[]`, no field can match so the row fails.
  - `exact?: Record<string, string | number | boolean> | null`: for every `[field, expected]` entry, require `row[field] === expected` (strict equality; falsy values like `false`, `0`, and `""` are valid filters and must NOT be skipped!).
  - `ranges?: Record<string, { min?: number | null, max?: number | null }> | null`: for each `[field, bound]` where `bound.min != null` or `bound.max != null`:
    - `row[field]` MUST be a `number` (if `null`, missing, or non-number, the row fails).
    - If `bound.min != null`, require `row[field] >= bound.min` (inclusive).
    - If `bound.max != null`, require `row[field] <= bound.max` (inclusive).

### Example
```js
filterTableRows(
  [
    { id: 1, name: "Alice Chen", role: "engineer", salary: 120, active: true },
    { id: 2, name: "Bob Li", role: "designer", salary: 110, active: true },
    { id: 3, name: "Alicia Park", role: "engineer", salary: 95, active: true },
  ],
  {
    keyword: "ali",
    searchFields: ["name"],
    exact: { role: "engineer", active: true },
    ranges: { salary: { min: 100, max: 150 } },
  }
);
// -> [{ id: 1, name: "Alice Chen", role: "engineer", salary: 120, active: true }]
```""",
                    "prompt_markdown_zh": """### 业务背景
中后台数据表格常需要同时组合关键词搜索框、下拉精确筛选（如角色/状态）以及数值区间筛选（最小/最大值）。

### 题目要求
实现 `filterTableRows(rows, criteria)`，按原始顺序返回满足**全部**有效条件的**新数组**（不得修改 `rows` 或行对象）：
- `rows`：普通对象数组，字段值可能为 `string`、`number`、`boolean` 或 `null`。
- `criteria`：可选条件对象：
  - `keyword?: string | null`：去首尾空白并转小写。若非空：
    - 当 `searchFields` 为非空数组时，要求其中**至少一个**字段值为 `string` 且其小写包含关键词。
    - 当 `searchFields` 省略或为 `null` 时，在行对象的**所有字符串字段**中查找。
    - 当 `searchFields` 显式为空数组 `[]` 时，无字段可匹配，行不通过。
  - `exact?: Record<string, string | number | boolean> | null`：对每个 `[field, expected]` 要求 `row[field] === expected`（严格相等；注意 `false`、`0`、`""` 都是合法筛选值，不可按假值跳过）。
  - `ranges?: Record<string, { min?: number | null, max?: number | null }> | null`：对每个设置了 `min != null` 或 `max != null` 的字段：
    - `row[field]` 必须是 `number`（若为 `null`、缺失或非数字则不通过）。
    - 若 `min != null`，要求 `row[field] >= min`（闭区间）。
    - 若 `max != null`，要求 `row[field] <= max`（闭区间）。

### 示例
```js
filterTableRows(
  [
    { id: 1, name: "Alice Chen", role: "engineer", salary: 120, active: true },
    { id: 2, name: "Bob Li", role: "designer", salary: 110, active: true },
    { id: 3, name: "Alicia Park", role: "engineer", salary: 95, active: true },
  ],
  {
    keyword: "ali",
    searchFields: ["name"],
    exact: { role: "engineer", active: true },
    ranges: { salary: { min: 100, max: 150 } },
  }
);
// -> [{ id: 1, name: "Alice Chen", role: "engineer", salary: 120, active: true }]
```""",
                    "glossary_en": {
                        "immutable filtering": "Producing a new filtered array without mutating the original rows array in place.",
                        "inclusive bound": "A range limit where values equal to `min` or `max` are accepted (`>= min` and `<= max`).",
                    },
                    "glossary_zh": {
                        "不可变筛选 (Immutable Filtering)": "返回新数组而非原地修改原数组，确保 React 状态引用变更可被正确检测。",
                        "闭区间边界 (Inclusive Bound)": "字段值恰好等于 `min` 或 `max` 时视为满足区间条件。",
                    },
                    "reading_traps": [
                        "Do not skip falsy filter values like `exact: { active: false }` or `ranges: { score: { min: 0 } }` by writing `if (bound.min)` — check `bound.min !== null && bound.min !== undefined`",
                        "In JavaScript, `null <= 100` evaluates to `true` because `null` coerces to `0`! Explicitly check `typeof val === 'number'` before numeric range comparisons",
                        "Return a new array even when `criteria` is empty so callers never share a mutable reference with state",
                    ],
                    "entry_function": {
                        "javascript": "filterTableRows",
                        "typescript": "filterTableRows",
                    },
                    "starter_code": {
                        "javascript": """function filterTableRows(rows, criteria) {
  // Return a new array of rows matching keyword, exact, and numeric range criteria
  return [];
}
""",
                        "typescript": """interface RangeBound {
  min?: number | null;
  max?: number | null;
}

interface FilterCriteria {
  keyword?: string | null;
  searchFields?: string[] | null;
  exact?: Record<string, string | number | boolean> | null;
  ranges?: Record<string, RangeBound> | null;
}

function filterTableRows(
  rows: Record<string, any>[],
  criteria: FilterCriteria
): Record<string, any>[] {
  // Return a new array of rows matching keyword, exact, and numeric range criteria
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function filterTableRows(rows, criteria) {
  const c = criteria || {};
  const kw = typeof c.keyword === "string" ? c.keyword.trim().toLowerCase() : "";
  const exactEntries = c.exact ? Object.entries(c.exact) : [];
  const rangeEntries = c.ranges ? Object.entries(c.ranges) : [];

  return rows.filter((row) => {
    if (kw) {
      let fields;
      if (Array.isArray(c.searchFields)) {
        fields = c.searchFields;
      } else {
        fields = Object.keys(row);
      }
      const matchedKw = fields.some(
        (field) => typeof row[field] === "string" && row[field].toLowerCase().includes(kw)
      );
      if (!matchedKw) return false;
    }

    for (const [field, expected] of exactEntries) {
      if (row[field] !== expected) return false;
    }

    for (const [field, bound] of rangeEntries) {
      if (!bound) continue;
      const hasMin = bound.min !== null && bound.min !== undefined;
      const hasMax = bound.max !== null && bound.max !== undefined;
      if (!hasMin && !hasMax) continue;

      const val = row[field];
      if (typeof val !== "number" || Number.isNaN(val)) return false;
      if (hasMin && val < bound.min) return false;
      if (hasMax && val > bound.max) return false;
    }

    return true;
  });
}
""",
                        "typescript": """interface RangeBound {
  min?: number | null;
  max?: number | null;
}

interface FilterCriteria {
  keyword?: string | null;
  searchFields?: string[] | null;
  exact?: Record<string, string | number | boolean> | null;
  ranges?: Record<string, RangeBound> | null;
}

function filterTableRows(
  rows: Record<string, any>[],
  criteria: FilterCriteria
): Record<string, any>[] {
  const c = criteria || {};
  const kw = typeof c.keyword === "string" ? c.keyword.trim().toLowerCase() : "";
  const exactEntries = c.exact ? Object.entries(c.exact) : [];
  const rangeEntries = c.ranges ? Object.entries(c.ranges) : [];

  return rows.filter((row) => {
    if (kw) {
      const fields = Array.isArray(c.searchFields) ? c.searchFields : Object.keys(row);
      const matchedKw = fields.some(
        (field) => typeof row[field] === "string" && row[field].toLowerCase().includes(kw)
      );
      if (!matchedKw) return false;
    }

    for (const [field, expected] of exactEntries) {
      if (row[field] !== expected) return false;
    }

    for (const [field, bound] of rangeEntries) {
      if (!bound) continue;
      const hasMin = bound.min !== null && bound.min !== undefined;
      const hasMax = bound.max !== null && bound.max !== undefined;
      if (!hasMin && !hasMax) continue;

      const val = row[field];
      if (typeof val !== "number" || Number.isNaN(val)) return false;
      if (hasMin && val < (bound.min as number)) return false;
      if (hasMax && val > (bound.max as number)) return false;
    }

    return true;
  });
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "combined_keyword_exact_and_range_excludes_null_salary",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "name": "Alice Chen", "role": "engineer", "team": "Core", "salary": 120, "active": True},
                                    {"id": 2, "name": "Bob Li", "role": "designer", "team": "Core", "salary": 110, "active": True},
                                    {"id": 3, "name": "Alicia Park", "role": "engineer", "team": "Growth", "salary": 95, "active": True},
                                    {"id": 4, "name": "Alina Wu", "role": "engineer", "team": "Core", "salary": None, "active": True},
                                ],
                                {
                                    "keyword": "  ali ",
                                    "searchFields": ["name", "team"],
                                    "exact": {"role": "engineer", "active": True},
                                    "ranges": {"salary": {"min": 100, "max": 150}},
                                },
                            ],
                            "expected": [
                                {"id": 1, "name": "Alice Chen", "role": "engineer", "team": "Core", "salary": 120, "active": True}
                            ],
                        },
                        {
                            "name": "keyword_across_multiple_search_fields",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "name": "Alice", "team": "Core Platform"},
                                    {"id": 2, "name": "Corey", "team": "Payments"},
                                    {"id": 3, "name": "Dave", "team": "Growth"},
                                ],
                                {"keyword": "CORE", "searchFields": ["name", "team"]},
                            ],
                            "expected": [
                                {"id": 1, "name": "Alice", "team": "Core Platform"},
                                {"id": 2, "name": "Corey", "team": "Payments"},
                            ],
                        },
                        {
                            "name": "empty_criteria_returns_all_rows",
                            "mode": "function",
                            "args": [
                                [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}],
                                {},
                            ],
                            "expected": [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "inclusive_bounds_zero_min_and_null_guard",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "score": 0},
                                    {"id": 2, "score": 50},
                                    {"id": 3, "score": 100},
                                    {"id": 4, "score": None},
                                    {"id": 5, "score": -1},
                                ],
                                {"ranges": {"score": {"min": 0, "max": 100}}},
                            ],
                            "expected": [
                                {"id": 1, "score": 0},
                                {"id": 2, "score": 50},
                                {"id": 3, "score": 100},
                            ],
                        },
                        {
                            "name": "falsy_exact_values_and_max_only_range",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "active": False, "retries": 0},
                                    {"id": 2, "active": True, "retries": 0},
                                    {"id": 3, "active": False, "retries": 5},
                                    {"id": 4, "active": False, "retries": None},
                                ],
                                {"exact": {"active": False}, "ranges": {"retries": {"max": 3}}},
                            ],
                            "expected": [{"id": 1, "active": False, "retries": 0}],
                        },
                        {
                            "name": "fallback_all_string_fields_and_explicit_empty_search_fields",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "title": "Fix bug", "notes": "urgent"},
                                    {"id": 2, "title": "Urgent hotfix", "notes": None},
                                    {"id": 3, "title": "Docs", "notes": "later"},
                                ],
                                {"keyword": "urgent"},
                            ],
                            "expected": [
                                {"id": 1, "title": "Fix bug", "notes": "urgent"},
                                {"id": 2, "title": "Urgent hotfix", "notes": None},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(R * (F + E + B))", "space": "O(R)"},
                    "hint_ladder": [
                        "Pre-extract normalized `keyword`, `Object.entries(exact)`, and `Object.entries(ranges)` outside `rows.filter(...)`.",
                        "For numeric bounds, explicitly verify `typeof val === 'number'` so `null` does not coerce to `0` under `<` or `<=`.",
                        "Use `bound.min != null` (checking both `null` and `undefined`) rather than truthiness so `min: 0` works correctly.",
                    ],
                    "hint_ladder_zh": [
                        "在 `rows.filter(...)` 外部预先规范化 `keyword`、提取 `exact` 与 `ranges` 键值对，减少重复工作。",
                        "数值区间判断前必须检查 `typeof val === 'number'`，防止 JS 中 `null <= 100` 被隐式转成 `0 <= 100`。",
                        "用 `bound.min != null`（而非 `if (bound.min)`）判断边界是否生效，避免 `0` 或 `false` 被误判为未设置。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Immutable Multi-Column Null-Last Stable Sort",
                    "title_zh": "Part 2：不可变多列稳定排序（空值置底）",
                    "prompt_markdown_en": """### Background
Users often sort tables by a primary column (e.g., `department` ascending) and a secondary tie-breaker (e.g., `score` descending). Missing/`null` values should always stay at the bottom of the table so real data stays visible at the top.

### Problem Statement
Implement `sortTableRows(rows, sortRules)`:
- `rows`: array of plain objects. Do **not** mutate `rows` — return a new sorted array.
- `sortRules`: ordered array of `{ field: string, dir: "asc" | "desc" }`. Earlier rules take higher priority; subsequent rules break ties.
- **Null / Missing Rule**:
  - If `row[field]` is `null` or `undefined`, it MUST ALWAYS be placed **LAST** (after all non-null values), regardless of whether `dir` is `"asc"` or `"desc"`.
  - If **both** rows have `null`/`undefined` for `field`, treat them as tied (`0`) and continue to the next rule!
- **Non-Null Value Comparison**:
  - Both `number`: numeric comparison (`a - b`).
  - Both `boolean`: `false < true` (`Number(a) - Number(b)`).
  - Otherwise compare as strings case-insensitively first (`String(a).toLowerCase()` vs `String(b).toLowerCase()` with `<` / `>`), breaking case-only ties by exact string (`String(a)` vs `String(b)`).
  - Flip the sign when `dir === "desc"`.
- **Stability**: If all `sortRules` compare equal (or `sortRules` is empty), preserve the original relative order from `rows`.

### Example
```js
sortTableRows(
  [
    { id: 1, dept: "Eng", score: null },
    { id: 2, dept: "Eng", score: 85 },
    { id: 3, dept: "Design", score: 90 },
    { id: 4, dept: "Eng", score: 95 },
  ],
  [
    { field: "dept", dir: "asc" },
    { field: "score", dir: "desc" },
  ]
);
// -> id order: [3, 4, 2, 1]  (null score stays last even in desc!)
```""",
                    "prompt_markdown_zh": """### 业务背景
用户经常需要对表格进行多列组合排序（例如先按部门升序、再按绩效分降序），且无论升序还是降序，缺失或 `null` 数据都应固定置底，避免空白行占据表格顶部。

### 题目要求
实现 `sortTableRows(rows, sortRules)`：
- `rows`：普通对象数组。**不得原地修改** `rows`，须返回新排序数组。
- `sortRules`：排序规则数组 `{ field: string, dir: "asc" | "desc" }[]`，靠前规则优先级更高，后续规则用于打破平局。
- **空值置底规则**：
  - 若 `row[field]` 为 `null` 或 `undefined`，无论 `dir` 是 `"asc"` 还是 `"desc"`，都必须排在所有非空值**之后**。
  - 若两行在该字段均为 `null`/`undefined`，视为平局并继续评估下一条规则。
- **非空值比较规则**：
  - 均为 `number`：按数值大小比较（`a - b`）。
  - 均为 `boolean`：`false < true`（`Number(a) - Number(b)`）。
  - 其他情况按字符串比较：先忽略大小写比较 `String(a).toLowerCase()` 与 `String(b).toLowerCase()`（使用 `<` / `>`），若仍相等再按原始字符串比较。
  - 若 `dir === "desc"`，将比较结果取反。
- **稳定性**：若所有规则均平局（或 `sortRules` 为空），保持原数组中的相对先后顺序。

### 示例
```js
sortTableRows(
  [
    { id: 1, dept: "Eng", score: null },
    { id: 2, dept: "Eng", score: 85 },
    { id: 3, dept: "Design", score: 90 },
    { id: 4, dept: "Eng", score: 95 },
  ],
  [
    { field: "dept", dir: "asc" },
    { field: "score", dir: "desc" },
  ]
);
// -> id 顺序：[3, 4, 2, 1]（降序下 null 依然排在最后！）
```""",
                    "glossary_en": {
                        "stable sort": "A sort that preserves the original relative order of elements whose sort keys compare equal.",
                        "null-last ordering": "Always sorting missing/`null` values after all populated values in both ascending and descending modes.",
                    },
                    "glossary_zh": {
                        "稳定排序 (Stable Sort)": "当多条记录的排序键完全相等时，保持它们在原始数组中的相对顺序不变。",
                        "空值置底 (Null-Last Ordering)": "无论升序还是降序，`null`/`undefined` 值永远排在有效值之后。",
                    },
                    "reading_traps": [
                        "Never negate the null-last comparison when `dir === 'desc'` — handle `null`/`undefined` BEFORE applying the direction multiplier",
                        "`Array.prototype.sort` mutates in place; copy `rows` first so the original input array is untouched",
                        "Do not compare numbers as strings (`-10` vs `-2`, or `100` vs `20`)",
                    ],
                    "entry_function": {
                        "javascript": "sortTableRows",
                        "typescript": "sortTableRows",
                    },
                    "starter_code": {
                        "javascript": """function sortTableRows(rows, sortRules) {
  // Return a new stably sorted array placing null/undefined values last
  return [];
}
""",
                        "typescript": """interface SortRule {
  field: string;
  dir: "asc" | "desc";
}

function sortTableRows(
  rows: Record<string, any>[],
  sortRules: SortRule[]
): Record<string, any>[] {
  // Return a new stably sorted array placing null/undefined values last
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function sortTableRows(rows, sortRules) {
  const rules = sortRules || [];
  const indexed = rows.map((row, index) => ({ row, index }));

  const compareNonNull = (a, b) => {
    if (typeof a === "number" && typeof b === "number") {
      return a - b;
    }
    if (typeof a === "boolean" && typeof b === "boolean") {
      return Number(a) - Number(b);
    }
    const sa = String(a);
    const sb = String(b);
    const la = sa.toLowerCase();
    const lb = sb.toLowerCase();
    if (la !== lb) return la < lb ? -1 : 1;
    if (sa !== sb) return sa < sb ? -1 : 1;
    return 0;
  };

  indexed.sort((left, right) => {
    for (const rule of rules) {
      const a = left.row[rule.field];
      const b = right.row[rule.field];
      const aNull = a === null || a === undefined;
      const bNull = b === null || b === undefined;

      if (aNull && bNull) continue;
      if (aNull) return 1;
      if (bNull) return -1;

      const cmp = compareNonNull(a, b);
      if (cmp !== 0) {
        return rule.dir === "desc" ? -cmp : cmp;
      }
    }
    return left.index - right.index;
  });

  return indexed.map((entry) => entry.row);
}
""",
                        "typescript": """interface SortRule {
  field: string;
  dir: "asc" | "desc";
}

function sortTableRows(
  rows: Record<string, any>[],
  sortRules: SortRule[]
): Record<string, any>[] {
  const rules = sortRules || [];
  const indexed = rows.map((row, index) => ({ row, index }));

  const compareNonNull = (a: any, b: any): number => {
    if (typeof a === "number" && typeof b === "number") {
      return a - b;
    }
    if (typeof a === "boolean" && typeof b === "boolean") {
      return Number(a) - Number(b);
    }
    const sa = String(a);
    const sb = String(b);
    const la = sa.toLowerCase();
    const lb = sb.toLowerCase();
    if (la !== lb) return la < lb ? -1 : 1;
    if (sa !== sb) return sa < sb ? -1 : 1;
    return 0;
  };

  indexed.sort((left, right) => {
    for (const rule of rules) {
      const a = left.row[rule.field];
      const b = right.row[rule.field];
      const aNull = a === null || a === undefined;
      const bNull = b === null || b === undefined;

      if (aNull && bNull) continue;
      if (aNull) return 1;
      if (bNull) return -1;

      const cmp = compareNonNull(a, b);
      if (cmp !== 0) {
        return rule.dir === "desc" ? -cmp : cmp;
      }
    }
    return left.index - right.index;
  });

  return indexed.map((entry) => entry.row);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "multi_column_asc_desc_with_null_last",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "dept": "Eng", "score": None},
                                    {"id": 2, "dept": "Eng", "score": 85},
                                    {"id": 3, "dept": "Design", "score": 90},
                                    {"id": 4, "dept": "Eng", "score": 95},
                                ],
                                [
                                    {"field": "dept", "dir": "asc"},
                                    {"field": "score", "dir": "desc"},
                                ],
                            ],
                            "expected": [
                                {"id": 3, "dept": "Design", "score": 90},
                                {"id": 4, "dept": "Eng", "score": 95},
                                {"id": 2, "dept": "Eng", "score": 85},
                                {"id": 1, "dept": "Eng", "score": None},
                            ],
                        },
                        {
                            "name": "null_last_in_ascending_order_too",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "score": None},
                                    {"id": 2, "score": 20},
                                    {"id": 3, "score": 5},
                                    {"id": 4},
                                ],
                                [{"field": "score", "dir": "asc"}],
                            ],
                            "expected": [
                                {"id": 3, "score": 5},
                                {"id": 2, "score": 20},
                                {"id": 1, "score": None},
                                {"id": 4},
                            ],
                        },
                        {
                            "name": "empty_sort_rules_preserves_original_order",
                            "mode": "function",
                            "args": [
                                [{"id": 3}, {"id": 1}, {"id": 2}],
                                [],
                            ],
                            "expected": [{"id": 3}, {"id": 1}, {"id": 2}],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "null_ties_fall_through_to_secondary_rule",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "score": None, "name": "Zoe"},
                                    {"id": 2, "score": 10, "name": "Bob"},
                                    {"id": 3, "score": None, "name": "Amy"},
                                ],
                                [
                                    {"field": "score", "dir": "desc"},
                                    {"field": "name", "dir": "asc"},
                                ],
                            ],
                            "expected": [
                                {"id": 2, "score": 10, "name": "Bob"},
                                {"id": 3, "score": None, "name": "Amy"},
                                {"id": 1, "score": None, "name": "Zoe"},
                            ],
                        },
                        {
                            "name": "case_insensitive_string_sort_and_stability",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "tag": "beta"},
                                    {"id": 2, "tag": "Alpha"},
                                    {"id": 3, "tag": "beta"},
                                ],
                                [{"field": "tag", "dir": "asc"}],
                            ],
                            "expected": [
                                {"id": 2, "tag": "Alpha"},
                                {"id": 1, "tag": "beta"},
                                {"id": 3, "tag": "beta"},
                            ],
                        },
                        {
                            "name": "boolean_desc_and_negative_number_asc",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": 1, "pinned": False, "delta": -2},
                                    {"id": 2, "pinned": True, "delta": 5},
                                    {"id": 3, "pinned": False, "delta": -10},
                                    {"id": 4, "pinned": True, "delta": -3},
                                ],
                                [
                                    {"field": "pinned", "dir": "desc"},
                                    {"field": "delta", "dir": "asc"},
                                ],
                            ],
                            "expected": [
                                {"id": 4, "pinned": True, "delta": -3},
                                {"id": 2, "pinned": True, "delta": 5},
                                {"id": 3, "pinned": False, "delta": -10},
                                {"id": 1, "pinned": False, "delta": -2},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(K * R log R)", "space": "O(R)"},
                    "hint_ladder": [
                        "Wrap each row with its original index `{ row, index }` (creating a new array) so you guarantee both immutability and stability.",
                        "Inside the comparator loop, check `a == null` and `b == null` first: if both are null continue to the next rule; if only one is null return `1` or `-1` directly without applying `dir`.",
                        "When both values are non-null, compare numerically for numbers, `false < true` for booleans, and lowercased strings otherwise, then negate only if `rule.dir === 'desc'`.",
                    ],
                    "hint_ladder_zh": [
                        "先把 `rows` 映射为 `{ row, index }` 新数组，同时保证不修改原数组与严格稳定排序。",
                        "在比较器循环内最先处理 `null`/`undefined`：两者都空继续下一规则；单方为空直接返回 `1` 或 `-1`，切勿乘以升降序符号。",
                        "非空值按数字、布尔（`false < true`）、大小写不敏感字符串依次比较，仅在 `dir === 'desc'` 时取反。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Compact Pagination Controls Token Generator",
                    "title_zh": "Part 3：紧凑型分页页码与省略号序列生成",
                    "prompt_markdown_en": """### Background
When a table has dozens of pages, rendering every page button overflows the toolbar. Pagination controls show the first page, the last page, the current page plus `siblingCount` neighbors on each side, and compact `"..."` ellipses only when multiple pages are skipped.

### Problem Statement
Implement `buildPaginationTokens(currentPage, totalPages, siblingCount)` returning `(number | "...")[]`:
- If `totalPages <= 0`, return `[]`.
- Clamp `currentPage` into `[1, totalPages]` (`curr = Math.min(Math.max(currentPage, 1), totalPages)`).
- Clamp `siblingCount` to at least `0` (`s = Math.max(0, siblingCount)`).
- Required visible page numbers:
  - Always include page `1` and page `totalPages`.
  - Include every page in `[Math.max(1, curr - s), Math.min(totalPages, curr + s)]`.
- Deduplicate and sort these required pages ascending, then walk adjacent pairs `(prev, next)`:
  - If `next - prev === 1`: no gap, emit `next`.
  - If `next - prev === 2`: **no redundant ellipsis!** Emit the single skipped page `prev + 1`, then `next`.
  - If `next - prev > 2`: emit `"..."`, then `next`.

### Examples
```js
buildPaginationTokens(5, 10, 1); // -> [1, "...", 4, 5, 6, "...", 10]
buildPaginationTokens(4, 7, 1);  // -> [1, 2, 3, 4, 5, 6, 7]  (no redundant "...")
buildPaginationTokens(2, 10, 1); // -> [1, 2, 3, "...", 10]
```""",
                    "prompt_markdown_zh": """### 业务背景
当数据表格总页数较多时，分页栏不能渲染所有页码按钮，通常只保留首页、末页、当前页及其左右各 `siblingCount` 个相邻页，并用 `"..."` 折叠连续省略的多页。

### 题目要求
实现 `buildPaginationTokens(currentPage, totalPages, siblingCount)`，返回 `(number | "...")[]`：
- 若 `totalPages <= 0`，返回 `[]`。
- 将 `currentPage` 钳制到 `[1, totalPages]` 区间内；将 `siblingCount` 钳制为不小于 `0`。
- 必选页码集合包含：
  - 首页 `1` 与末页 `totalPages`；
  - `[Math.max(1, curr - s), Math.min(totalPages, curr + s)]` 内的所有整数页。
- 将必选页码去重并升序排列，遍历每对相邻必选页 `(prev, next)`：
  - 若 `next - prev === 1`：直接输出 `next`。
  - 若 `next - prev === 2`：**禁止冗余省略号！**直接补上中间唯一的页码 `prev + 1`，再输出 `next`。
  - 若 `next - prev > 2`：输出 `"..."`，再输出 `next`。

### 示例
```js
buildPaginationTokens(5, 10, 1); // -> [1, "...", 4, 5, 6, "...", 10]
buildPaginationTokens(4, 7, 1);  // -> [1, 2, 3, 4, 5, 6, 7]（不出现只隐藏 1 页的省略号）
buildPaginationTokens(2, 10, 1); // -> [1, 2, 3, "...", 10]
```""",
                    "glossary_en": {
                        "siblingCount": "Number of page buttons shown immediately to the left and right of `currentPage`.",
                        "redundant ellipsis": "An ellipsis `'...'` that hides only a single page number (e.g., `1, '...', 3`), wasting the same space as showing page `2`.",
                    },
                    "glossary_zh": {
                        "相邻页数 (siblingCount)": "当前页左右两侧各自紧邻显示的页码个数。",
                        "冗余省略号 (Redundant Ellipsis)": "仅隐藏了 1 个页码的省略号（如 `1, '...', 3`），占位相同却增加了跳转成本，应直接显示页码 `2`。",
                    },
                    "reading_traps": [
                        "Never emit `'...'` when the gap between two visible pages is exactly 1 hidden page (`next - prev === 2`) — fill in `prev + 1` instead",
                        "Clamp `currentPage` to `[1, totalPages]` so out-of-range inputs like `currentPage = 99` or `0` still produce valid pagination tokens",
                        "Handle `totalPages <= 0` (`[]`) and `totalPages === 1` (`[1]`) without duplicating page `1`",
                    ],
                    "entry_function": {
                        "javascript": "buildPaginationTokens",
                        "typescript": "buildPaginationTokens",
                    },
                    "starter_code": {
                        "javascript": """function buildPaginationTokens(currentPage, totalPages, siblingCount) {
  // Return compact array of page numbers and "..." tokens
  return [];
}
""",
                        "typescript": """type PaginationToken = number | "...";

function buildPaginationTokens(
  currentPage: number,
  totalPages: number,
  siblingCount: number
): PaginationToken[] {
  // Return compact array of page numbers and "..." tokens
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function buildPaginationTokens(currentPage, totalPages, siblingCount) {
  if (totalPages <= 0) return [];

  const curr = Math.min(Math.max(currentPage, 1), totalPages);
  const siblings = Math.max(0, siblingCount);

  const pageSet = new Set([1, totalPages]);
  const start = Math.max(1, curr - siblings);
  const end = Math.min(totalPages, curr + siblings);
  for (let p = start; p <= end; p++) {
    pageSet.add(p);
  }

  const sortedPages = Array.from(pageSet).sort((a, b) => a - b);
  const tokens = [];

  for (let i = 0; i < sortedPages.length; i++) {
    const page = sortedPages[i];
    if (i > 0) {
      const prev = sortedPages[i - 1];
      if (page - prev === 2) {
        tokens.push(prev + 1);
      } else if (page - prev > 2) {
        tokens.push("...");
      }
    }
    tokens.push(page);
  }

  return tokens;
}
""",
                        "typescript": """type PaginationToken = number | "...";

function buildPaginationTokens(
  currentPage: number,
  totalPages: number,
  siblingCount: number
): PaginationToken[] {
  if (totalPages <= 0) return [];

  const curr = Math.min(Math.max(currentPage, 1), totalPages);
  const siblings = Math.max(0, siblingCount);

  const pageSet = new Set<number>([1, totalPages]);
  const start = Math.max(1, curr - siblings);
  const end = Math.min(totalPages, curr + siblings);
  for (let p = start; p <= end; p++) {
    pageSet.add(p);
  }

  const sortedPages = Array.from(pageSet).sort((a, b) => a - b);
  const tokens: PaginationToken[] = [];

  for (let i = 0; i < sortedPages.length; i++) {
    const page = sortedPages[i];
    if (i > 0) {
      const prev = sortedPages[i - 1];
      if (page - prev === 2) {
        tokens.push(prev + 1);
      } else if (page - prev > 2) {
        tokens.push("...");
      }
    }
    tokens.push(page);
  }

  return tokens;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "middle_page_with_both_ellipses",
                            "mode": "function",
                            "args": [5, 10, 1],
                            "expected": [1, "...", 4, 5, 6, "...", 10],
                        },
                        {
                            "name": "single_page_gaps_filled_without_ellipsis",
                            "mode": "function",
                            "args": [4, 7, 1],
                            "expected": [1, 2, 3, 4, 5, 6, 7],
                        },
                        {
                            "name": "near_start_only_right_ellipsis",
                            "mode": "function",
                            "args": [2, 10, 1],
                            "expected": [1, 2, 3, "...", 10],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "near_end_fills_single_right_gap",
                            "mode": "function",
                            "args": [7, 10, 1],
                            "expected": [1, "...", 6, 7, 8, 9, 10],
                        },
                        {
                            "name": "zero_siblings_shows_boundaries_and_current",
                            "mode": "function",
                            "args": [5, 10, 0],
                            "expected": [1, "...", 5, "...", 10],
                        },
                        {
                            "name": "clamps_out_of_range_current_page",
                            "mode": "function",
                            "args": [99, 8, 1],
                            "expected": [1, "...", 7, 8],
                        },
                        {
                            "name": "zero_and_single_total_pages",
                            "mode": "function",
                            "args": [1, 0, 1],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(S log S)", "space": "O(S)"},
                    "hint_ladder": [
                        "Collect the required page numbers (`1`, `totalPages`, and `[curr - s .. curr + s]` clamped to `[1, totalPages]`) into a `Set` to eliminate duplicates automatically.",
                        "Sort the unique page numbers numerically (`(a, b) => a - b`).",
                        "Walk through consecutive sorted pages: if `page - prev === 2`, push `prev + 1`; if `page - prev > 2`, push `'...'`.",
                    ],
                    "hint_ladder_zh": [
                        "先将必选页码（`1`、`totalPages` 与钳制后的 `[curr - s .. curr + s]`）放入 `Set` 自动去重。",
                        "按数值升序排序（注意必须传 `(a, b) => a - b`，否则默认按字典序会把 `10` 排在 `2` 前面）。",
                        "遍历相邻页码：差值为 `2` 时补入 `prev + 1`，差值大于 `2` 时插入 `'...'`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND JUNIOR 3: Toast Notification Queue, Collapsing & Hover Pause
    # =========================================================================
    {
        "slug": "frontend-notification-toast-junior",
        "title": "Toast Notification Queue, Duplicate Collapsing & Hover Pause",
        "domain": "frontend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Toast Notification Queue, Duplicate Collapsing & Hover Pause",
            "title_zh": "全局 Toast 消息队列、重复折叠与悬停暂停计时",
            "domain": "frontend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Implement the state and timer engine for a global Toast notification manager: bounded queue eviction respecting pinned toasts, duplicate alert collapsing with badge counters, and hover-paused TTL expiration.",
            "summary_zh": "实现全局 Toast 消息提示管理器的状态与计时引擎，涵盖尊重置顶提示的容量淘汰队列、同类型同文案重复折叠计数，以及鼠标悬停暂停倒计时的自动消失机制。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "DOM Event Bubbling vs Capturing & stopPropagation Pitfalls",
                    "topic_zh": "DOM 事件冒泡、捕获阶段与 stopPropagation 的常见陷阱",
                    "prompt_en": "Walk through the three phases of DOM event propagation (capturing, target, bubbling) and explain how event delegation works. Why can calling `e.stopPropagation()` inside a toast button or dropdown item unexpectedly break global click-outside listeners or analytics tracking?",
                    "prompt_zh": "请解释 DOM 事件传播的三个阶段（捕获、目标、冒泡）以及事件委托的工作原理。为什么在 Toast 按钮或下拉项中调用 `e.stopPropagation()` 可能会意外破坏全局的点击外部关闭（click-outside）监听或埋点上报？",
                    "key_points": [
                        "Events travel top-down during capturing (`window -> target`), execute on the target, then travel bottom-up during bubbling (`target -> window`)",
                        "Event delegation attaches a single listener to an ancestor and checks `e.target.closest(...)`, reducing memory overhead on dynamic lists",
                        "Calling `e.stopPropagation()` prevents ancestor bubbling listeners from firing—breaking `document` click-outside handlers for unrelated popovers or global analytics",
                        "Prefer checking `containerRef.current.contains(e.target)` inside click-outside handlers rather than silencing events with `stopPropagation()`",
                    ],
                    "follow_ups": [
                        "What is the difference between `e.target` and `e.currentTarget` inside an event handler?",
                        "How does `e.preventDefault()` differ from `e.stopPropagation()`?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "CSS Stacking Contexts, z-index & React Portals",
                    "topic_zh": "CSS 层叠上下文、z-index 与 React Portals 的原理及应用",
                    "prompt_en": "You set `z-index: 9999` on a toast container inside a page section, yet it still appears underneath the sticky top navbar. How does a CSS stacking context cause this, and why do libraries render toasts and modals through `ReactDOM.createPortal`?",
                    "prompt_zh": "你为页面某个区块内的 Toast 容器设置了 `z-index: 9999`，但它依然被顶部的吸顶导航栏遮挡。CSS 层叠上下文（Stacking Context）是如何导致这一问题的？为什么组件库普遍使用 `ReactDOM.createPortal` 来渲染 Toast 和弹窗？",
                    "key_points": [
                        "`z-index` only compares elements within the same stacking context—a child's `z-index: 9999` cannot escape a parent stacking context with a lower z-order",
                        "Properties like `transform`, `opacity < 1`, `filter`, `isolation: isolate`, or `position` + `z-index` create a new stacking context (and `overflow: hidden` clips children)",
                        "`ReactDOM.createPortal(children, document.body)` mounts the overlay DOM at the top level outside ancestor stacking/clipping containers",
                        "Portals preserve the React component tree hierarchy so React Context and synthetic event bubbling continue to work normally",
                    ],
                    "follow_ups": [
                        "If a button inside a Portal is clicked, does an `onClick` handler on its React parent component outside the Portal DOM node still fire?",
                        "How does the native HTML `<dialog>` top layer compare to traditional `z-index` + Portal modals?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Bounded Toast Queue with Pinned Eviction Rules",
                    "title_zh": "Part 1：支持置顶保护的有界 Toast 队列",
                    "prompt_markdown_en": """### Background
A toast container displays at most `maxVisible` notifications at once. Regular notifications can be auto-evicted when the viewport fills up, while critical `pinned` notifications (e.g., "Session expiring") must not be silently evicted.

### Problem Statement
Implement `simulateToastQueue(events, maxVisible)` returning `string[]` (final visible toast IDs in oldest-to-newest order):
- `events`: ordered array of operations:
  - `{ action: "push", id: string, pinned?: boolean }`:
    - If `maxVisible <= 0`, ignore.
    - If a toast with the same `id` is already visible, ignore (no-op; do **not** evict anything).
    - If `queue.length === maxVisible`:
      - Find the **oldest non-pinned** toast (`pinned === false`) and remove it.
      - If **all** currently visible toasts are pinned, **reject** the incoming push (leave the queue unchanged).
    - Append `{ id, pinned: Boolean(event.pinned) }` to the end of the queue.
  - `{ action: "dismiss", id: string }`:
    - Remove the toast with matching `id` (works for both pinned and non-pinned toasts). No-op if not present.
  - `{ action: "clear", includePinned?: boolean }`:
    - If `event.includePinned === true`, clear all toasts.
    - Otherwise, remove only non-pinned toasts while keeping pinned toasts in their relative order.

### Example
```js
simulateToastQueue(
  [
    { action: "push", id: "t1", pinned: true },
    { action: "push", id: "t2" },
    { action: "push", id: "t3" },
  ],
  2
);
// -> ["t1", "t3"]  (t2 is evicted because t1 is pinned)
```""",
                    "prompt_markdown_zh": """### 业务背景
页面角落的 Toast 区域最多同时展示 `maxVisible` 条通知。空间不足时会优先淘汰最旧的普通通知，而置顶（`pinned`）的关键通知（如“会话即将过期”）不可被自动挤出。

### 题目要求
实现 `simulateToastQueue(events, maxVisible)`，返回最终可见 Toast 的 ID 数组（按从最旧到最新排序）：
- `events`：按时间顺序排列的操作事件数组：
  - `{ action: "push", id: string, pinned?: boolean }`：
    - 若 `maxVisible <= 0`，忽略。
    - 若队列中已存在相同 `id` 的可见 Toast，忽略该次推入（不得触发淘汰）。
    - 若当前数量已达 `maxVisible`：
      - 寻找并淘汰**最旧的非置顶** Toast（`pinned === false`）。
      - 若当前全部可见 Toast 均已置顶，则**拒绝**本次推入，队列保持不变。
    - 将 `{ id, pinned: Boolean(event.pinned) }` 追加到队列末尾。
  - `{ action: "dismiss", id: string }`：
    - 按 `id` 移除对应 Toast（无论是否置顶），不存在则无操作。
  - `{ action: "clear", includePinned?: boolean }`：
    - 若 `includePinned === true`，清空所有 Toast；
    - 否则仅移除非置顶 Toast，按原相对顺序保留置顶 Toast。

### 示例
```js
simulateToastQueue(
  [
    { action: "push", id: "t1", pinned: true },
    { action: "push", id: "t2" },
    { action: "push", id: "t3" },
  ],
  2
);
// -> ["t1", "t3"]（t1 已置顶，因此淘汰最旧的普通提示 t2）
```""",
                    "glossary_en": {
                        "pinned toast": "A high-priority toast notification protected from automatic capacity eviction (only removed by explicit dismiss or `clear` with `includePinned: true`).",
                    },
                    "glossary_zh": {
                        "置顶提示 (Pinned Toast)": "受保护的高优先级提示，容量满时不会被自动淘汰，只能手动关闭或在 `includePinned: true` 清空时移除。",
                    },
                    "reading_traps": [
                        "Check for duplicate `id` BEFORE evicting when the queue is full — a duplicate push must be a complete no-op",
                        "When every visible slot is occupied by a pinned toast, reject the new push rather than exceeding `maxVisible` or evicting a pinned toast",
                        "`clear` defaults to preserving pinned toasts unless `includePinned === true`",
                    ],
                    "entry_function": {
                        "javascript": "simulateToastQueue",
                        "typescript": "simulateToastQueue",
                    },
                    "starter_code": {
                        "javascript": """function simulateToastQueue(events, maxVisible) {
  // Simulate push/dismiss/clear toast operations and return visible toast IDs
  return [];
}
""",
                        "typescript": """type ToastQueueEvent =
  | { action: "push"; id: string; pinned?: boolean }
  | { action: "dismiss"; id: string }
  | { action: "clear"; includePinned?: boolean };

function simulateToastQueue(events: ToastQueueEvent[], maxVisible: number): string[] {
  // Simulate push/dismiss/clear toast operations and return visible toast IDs
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateToastQueue(events, maxVisible) {
  let queue = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;
      if (queue.some((t) => t.id === event.id)) continue;

      if (queue.length >= maxVisible) {
        const evictIdx = queue.findIndex((t) => !t.pinned);
        if (evictIdx === -1) continue;
        queue.splice(evictIdx, 1);
      }
      queue.push({ id: event.id, pinned: Boolean(event.pinned) });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = event.includePinned ? [] : queue.filter((t) => t.pinned);
    }
  }

  return queue.map((t) => t.id);
}
""",
                        "typescript": """type ToastQueueEvent =
  | { action: "push"; id: string; pinned?: boolean }
  | { action: "dismiss"; id: string }
  | { action: "clear"; includePinned?: boolean };

interface ToastSlot {
  id: string;
  pinned: boolean;
}

function simulateToastQueue(events: ToastQueueEvent[], maxVisible: number): string[] {
  let queue: ToastSlot[] = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;
      if (queue.some((t) => t.id === event.id)) continue;

      if (queue.length >= maxVisible) {
        const evictIdx = queue.findIndex((t) => !t.pinned);
        if (evictIdx === -1) continue;
        queue.splice(evictIdx, 1);
      }
      queue.push({ id: event.id, pinned: Boolean(event.pinned) });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = event.includePinned ? [] : queue.filter((t) => t.pinned);
    }
  }

  return queue.map((t) => t.id);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "evict_oldest_non_pinned_when_full",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "pinned": True},
                                    {"action": "push", "id": "t2"},
                                    {"action": "push", "id": "t3"},
                                ],
                                2,
                            ],
                            "expected": ["t1", "t3"],
                        },
                        {
                            "name": "reject_push_when_all_pinned_until_dismiss",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "p1", "pinned": True},
                                    {"action": "push", "id": "p2", "pinned": True},
                                    {"action": "push", "id": "n1"},
                                    {"action": "dismiss", "id": "p1"},
                                    {"action": "push", "id": "n2"},
                                ],
                                2,
                            ],
                            "expected": ["p2", "n2"],
                        },
                        {
                            "name": "clear_keeps_pinned_by_default",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "p1", "pinned": True},
                                    {"action": "push", "id": "n1"},
                                    {"action": "push", "id": "n2"},
                                    {"action": "clear"},
                                    {"action": "push", "id": "n3"},
                                ],
                                3,
                            ],
                            "expected": ["p1", "n3"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "duplicate_id_push_is_noop_without_eviction",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "a"},
                                    {"action": "push", "id": "b"},
                                    {"action": "push", "id": "a"},
                                    {"action": "push", "id": "c"},
                                ],
                                2,
                            ],
                            "expected": ["b", "c"],
                        },
                        {
                            "name": "clear_with_include_pinned_true_empties_all",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "p1", "pinned": True},
                                    {"action": "push", "id": "n1"},
                                    {"action": "clear", "includePinned": True},
                                    {"action": "push", "id": "n2"},
                                ],
                                2,
                            ],
                            "expected": ["n2"],
                        },
                        {
                            "name": "max_visible_zero_returns_empty",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "a"},
                                    {"action": "push", "id": "b", "pinned": True},
                                ],
                                0,
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(E * M)", "space": "O(M)"},
                    "hint_ladder": [
                        "Store visible items as `{ id, pinned }` objects in an array ordered from oldest (index `0`) to newest.",
                        "On `push`, check `maxVisible <= 0` and duplicate `id` first, then use `findIndex(t => !t.pinned)` when `queue.length >= maxVisible`.",
                        "If `findIndex` returns `-1`, all visible toasts are pinned, so skip inserting the new toast.",
                    ],
                    "hint_ladder_zh": [
                        "用数组按从最旧到最新维护 `{ id, pinned }` 对象。",
                        "处理 `push` 时先判断 `maxVisible <= 0` 和重复 `id`，队列满时用 `findIndex(t => !t.pinned)` 找到最旧的普通 Toast 淘汰。",
                        "若 `findIndex` 返回 `-1`，说明当前全部置顶，直接放弃本次推入。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Duplicate Toast Collapsing & Counter Badges",
                    "title_zh": "Part 2：重复 Toast 折叠与计数角标",
                    "prompt_markdown_en": """### Background
When repeated network failures trigger the same `"Connection lost"` error multiple times, flooding the screen with identical toasts hurts UX. Instead, collapse active duplicates into a single toast with a `count` badge.

### Problem Statement
Implement `collapseDuplicateToasts(events, maxVisible)` returning an array of active toast objects `{ id, type, message, count, pinned }` ordered oldest-to-newest:
- `events`: ordered array of operations:
  - `{ action: "push", id: string, type: string, message: string, pinned?: boolean }`:
    - If `maxVisible <= 0`, ignore.
    - Check if an **active** toast already has the exact same `(type, message)` pair:
      - **If found (Collapse)**:
        - Increment `existing.count += 1`.
        - Upgrade `existing.pinned = existing.pinned || Boolean(event.pinned)`.
        - Keep the existing toast's **original `id`** (so React preserves its key/animation).
        - Move the collapsed toast to the **newest** position (end of the queue).
        - Because queue length does not increase, this works even when the queue is already full (including when full of pinned toasts)!
      - **If NOT found (New toast)**:
        - If another active toast already has the same `id`, ignore.
        - If `queue.length === maxVisible`, evict the oldest non-pinned toast; if all active toasts are pinned, reject the push.
        - Append `{ id: event.id, type: event.type, message: event.message, count: 1, pinned: Boolean(event.pinned) }`.
  - `{ action: "dismiss", id: string }`: remove toast with matching `id` (removes the entire collapsed group).
  - `{ action: "clear", includePinned?: boolean }`: clear all toasts if `includePinned === true`, else keep only pinned toasts.

### Example
```js
collapseDuplicateToasts(
  [
    { action: "push", id: "t1", type: "error", message: "Network error" },
    { action: "push", id: "t2", type: "info", message: "Syncing" },
    { action: "push", id: "t3", type: "error", message: "Network error" },
    { action: "push", id: "t4", type: "success", message: "Saved" },
  ],
  2
);
// t3 collapses into t1 (count: 2) and moves t1 to newest -> [t2, t1]
// t4 then evicts oldest (t2) -> [t1(count: 2), t4(count: 1)]
```""",
                    "prompt_markdown_zh": """### 业务背景
网络抖动时如果短时间弹出多条相同的“连接断开”错误提示，会瞬间刷屏。更优雅的做法是将当前可见队列中相同 `(type, message)` 的提示折叠为一条并递增计数角标 `count`。

### 题目要求
实现 `collapseDuplicateToasts(events, maxVisible)`，按从最旧到最新返回当前可见的 Toast 对象数组 `{ id, type, message, count, pinned }[]`：
- `events`：按时间顺序排列的操作事件数组：
  - `{ action: "push", id: string, type: string, message: string, pinned?: boolean }`：
    - 若 `maxVisible <= 0`，忽略。
    - 先检查当前可见队列中是否存在 `(type, message)` 完全相同的 Toast：
      - **若存在（触发折叠）**：
        - `existing.count += 1`；
        - `existing.pinned = existing.pinned || Boolean(event.pinned)`（置顶状态只升不降）；
        - 保留原有 `existing.id`（维持 React 组件 `key` 稳定）；
        - 将该 Toast 移动到队列**最新位置**（数组末尾）；
        - 因为总条数未增加，即使队列已满（甚至全员置顶）也可正常折叠！
      - **若不存在（新增 Toast）**：
        - 若已有相同 `id`，忽略。
        - 若 `queue.length === maxVisible`，淘汰最旧的非置顶 Toast；若全员置顶则拒绝推入。
        - 在末尾追加 `{ id, type, message, count: 1, pinned: Boolean(event.pinned) }`。
  - `{ action: "dismiss", id: string }`：按 `id` 移除对应 Toast（整组移除）。
  - `{ action: "clear", includePinned?: boolean }`：`includePinned === true` 时全部清空，否则仅保留置顶 Toast。

### 示例
```js
collapseDuplicateToasts(
  [
    { action: "push", id: "t1", type: "error", message: "Network error" },
    { action: "push", id: "t2", type: "info", message: "Syncing" },
    { action: "push", id: "t3", type: "error", message: "Network error" },
    { action: "push", id: "t4", type: "success", message: "Saved" },
  ],
  2
);
// t3 折叠进 t1（count: 2）并将 t1 移至最新 -> [t2, t1]
// 随后 t4 淘汰最旧的 t2 -> [t1(count: 2), t4(count: 1)]
```""",
                    "glossary_en": {
                        "duplicate collapsing": "Merging an incoming toast with an already-visible toast that shares the exact same `(type, message)` key, bumping its counter and refreshing its recency.",
                    },
                    "glossary_zh": {
                        "重复折叠 (Duplicate Collapsing)": "将与当前可见提示拥有相同 `(type, message)` 的新通知合并到原提示上，递增 `count` 并刷新至最新位置。",
                    },
                    "reading_traps": [
                        "Check for a `(type, message)` collapse match BEFORE checking whether the queue is full — collapsing never adds a new slot",
                        "Keep the ORIGINAL `id` when collapsing, not the incoming duplicate event's `id`",
                        "Two toasts with the same `message` but different `type` (e.g., `'info'` vs `'warning'`) must NOT collapse together",
                    ],
                    "entry_function": {
                        "javascript": "collapseDuplicateToasts",
                        "typescript": "collapseDuplicateToasts",
                    },
                    "starter_code": {
                        "javascript": """function collapseDuplicateToasts(events, maxVisible) {
  // Return active toasts as [{ id, type, message, count, pinned }] ordered oldest-to-newest
  return [];
}
""",
                        "typescript": """type RichToastEvent =
  | { action: "push"; id: string; type: string; message: string; pinned?: boolean }
  | { action: "dismiss"; id: string }
  | { action: "clear"; includePinned?: boolean };

interface ActiveToast {
  id: string;
  type: string;
  message: string;
  count: number;
  pinned: boolean;
}

function collapseDuplicateToasts(
  events: RichToastEvent[],
  maxVisible: number
): ActiveToast[] {
  // Return active toasts as [{ id, type, message, count, pinned }] ordered oldest-to-newest
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function collapseDuplicateToasts(events, maxVisible) {
  let queue = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;

      const dupIdx = queue.findIndex(
        (t) => t.type === event.type && t.message === event.message
      );
      if (dupIdx !== -1) {
        const [existing] = queue.splice(dupIdx, 1);
        existing.count += 1;
        existing.pinned = existing.pinned || Boolean(event.pinned);
        queue.push(existing);
        continue;
      }

      if (queue.some((t) => t.id === event.id)) continue;

      if (queue.length >= maxVisible) {
        const evictIdx = queue.findIndex((t) => !t.pinned);
        if (evictIdx === -1) continue;
        queue.splice(evictIdx, 1);
      }

      queue.push({
        id: event.id,
        type: event.type,
        message: event.message,
        count: 1,
        pinned: Boolean(event.pinned),
      });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = event.includePinned ? [] : queue.filter((t) => t.pinned);
    }
  }

  return queue;
}
""",
                        "typescript": """type RichToastEvent =
  | { action: "push"; id: string; type: string; message: string; pinned?: boolean }
  | { action: "dismiss"; id: string }
  | { action: "clear"; includePinned?: boolean };

interface ActiveToast {
  id: string;
  type: string;
  message: string;
  count: number;
  pinned: boolean;
}

function collapseDuplicateToasts(
  events: RichToastEvent[],
  maxVisible: number
): ActiveToast[] {
  let queue: ActiveToast[] = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;

      const dupIdx = queue.findIndex(
        (t) => t.type === event.type && t.message === event.message
      );
      if (dupIdx !== -1) {
        const [existing] = queue.splice(dupIdx, 1);
        existing.count += 1;
        existing.pinned = existing.pinned || Boolean(event.pinned);
        queue.push(existing);
        continue;
      }

      if (queue.some((t) => t.id === event.id)) continue;

      if (queue.length >= maxVisible) {
        const evictIdx = queue.findIndex((t) => !t.pinned);
        if (evictIdx === -1) continue;
        queue.splice(evictIdx, 1);
      }

      queue.push({
        id: event.id,
        type: event.type,
        message: event.message,
        count: 1,
        pinned: Boolean(event.pinned),
      });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = event.includePinned ? [] : queue.filter((t) => t.pinned);
    }
  }

  return queue;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "collapse_moves_toast_to_newest_protecting_from_eviction",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "type": "error", "message": "Network error"},
                                    {"action": "push", "id": "t2", "type": "info", "message": "Syncing"},
                                    {"action": "push", "id": "t3", "type": "error", "message": "Network error"},
                                    {"action": "push", "id": "t4", "type": "success", "message": "Saved"},
                                ],
                                2,
                            ],
                            "expected": [
                                {"id": "t1", "type": "error", "message": "Network error", "count": 2, "pinned": False},
                                {"id": "t4", "type": "success", "message": "Saved", "count": 1, "pinned": False},
                            ],
                        },
                        {
                            "name": "different_type_same_message_does_not_collapse",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "a", "type": "info", "message": "Quota"},
                                    {"action": "push", "id": "b", "type": "warning", "message": "Quota"},
                                ],
                                3,
                            ],
                            "expected": [
                                {"id": "a", "type": "info", "message": "Quota", "count": 1, "pinned": False},
                                {"id": "b", "type": "warning", "message": "Quota", "count": 1, "pinned": False},
                            ],
                        },
                        {
                            "name": "collapse_upgrades_pinned_flag",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "a", "type": "error", "message": "Auth expired"},
                                    {"action": "push", "id": "b", "type": "error", "message": "Auth expired", "pinned": True},
                                    {"action": "clear"},
                                ],
                                2,
                            ],
                            "expected": [
                                {"id": "a", "type": "error", "message": "Auth expired", "count": 2, "pinned": True},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "collapse_succeeds_even_when_all_slots_pinned",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "p1", "type": "error", "message": "Disk full", "pinned": True},
                                    {"action": "push", "id": "p2", "type": "error", "message": "Disk full"},
                                    {"action": "push", "id": "p3", "type": "info", "message": "Other"},
                                ],
                                1,
                            ],
                            "expected": [
                                {"id": "p1", "type": "error", "message": "Disk full", "count": 2, "pinned": True},
                            ],
                        },
                        {
                            "name": "dismiss_removes_collapsed_group_and_fresh_push_restarts_count",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "type": "info", "message": "Saved"},
                                    {"action": "push", "id": "t2", "type": "info", "message": "Saved"},
                                    {"action": "dismiss", "id": "t1"},
                                    {"action": "push", "id": "t3", "type": "info", "message": "Saved"},
                                ],
                                3,
                            ],
                            "expected": [
                                {"id": "t3", "type": "info", "message": "Saved", "count": 1, "pinned": False},
                            ],
                        },
                        {
                            "name": "clear_include_pinned_removes_collapsed_pinned_toast",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "p1", "type": "warning", "message": "Retry", "pinned": True},
                                    {"action": "push", "id": "p2", "type": "warning", "message": "Retry"},
                                    {"action": "clear", "includePinned": True},
                                ],
                                2,
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(E * M)", "space": "O(M)"},
                    "hint_ladder": [
                        "First search `queue` with `findIndex(t => t.type === event.type && t.message === event.message)`.",
                        "If found, splice that toast out, increment `count`, upgrade `pinned = pinned || Boolean(event.pinned)`, and push it back onto the end of `queue`.",
                        "Only run capacity eviction and new-toast insertion when no duplicate `(type, message)` is active.",
                    ],
                    "hint_ladder_zh": [
                        "先在队列中按 `t.type === event.type && t.message === event.message` 查找可折叠项。",
                        "找到后将其从原位置 `splice` 取出，令 `count += 1`、升级 `pinned` 标志，再 `push` 到队列末尾。",
                        "仅在未命中重复项时，才执行重复 `id` 检查、满容量淘汰和新增逻辑。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Auto-Dismiss Timers with Hover Pause",
                    "title_zh": "Part 3：支持悬停暂停的自动消失计时器",
                    "prompt_markdown_en": """### Background
Toast notifications auto-dismiss after `ttlMs` milliseconds so users don't have to close them manually — **except** when the user hovers over a toast to read it, which pauses its countdown until their mouse leaves.

### Problem Statement
Implement `getActiveToastsAt(events, queryTime)`:
- `events`: chronologically non-decreasing array of timestamped events (`at: number` in milliseconds):
  - `{ action: "push", id: string, at: number, ttlMs: number }`:
    - Creates a toast with `remainingMs = ttlMs` and `hovered = false`.
    - Ignore if `ttlMs <= 0` or if an **active** toast with the same `id` already exists at timestamp `at`.
  - `{ action: "hover_start", id: string, at: number }`:
    - If toast `id` is active, set `hovered = true` (idempotent if already hovered).
  - `{ action: "hover_end", id: string, at: number }`:
    - If toast `id` is active, set `hovered = false` (idempotent if not hovered).
  - `{ action: "dismiss", id: string, at: number }`:
    - Remove toast `id` if active.
- **Clock Advancement & Expiration Rules**:
  - Ignore any events with `event.at > queryTime`.
  - Before applying each event at timestamp `at`, advance the clock from `currentTime` to `at` (`dt = at - currentTime`):
    - For every active toast with `hovered === false`, subtract `dt` from `remainingMs`.
    - Remove any toast whose `remainingMs <= 0` (so a toast pushed at `t = 0` with `ttlMs = 3000` is **already expired** at `t = 3000` and cannot be saved by a `hover_start` at `t = 3000`).
  - After processing all events with `event.at <= queryTime`, advance the clock to `queryTime` and remove expired toasts (`remainingMs <= 0`).
- Return surviving active toasts in creation order as `Array<{ id: string, remainingMs: number, hovered: boolean }>`.

### Example
```js
getActiveToastsAt(
  [
    { action: "push", id: "t1", at: 0, ttlMs: 3000 },
    { action: "hover_start", id: "t1", at: 1000 }, // remaining: 2000, paused
    { action: "hover_end", id: "t1", at: 4000 },   // remaining: still 2000, resumed
  ],
  5500
);
// -> [{ id: "t1", remainingMs: 500, hovered: false }]
```""",
                    "prompt_markdown_zh": """### 业务背景
Toast 通常会在 `ttlMs` 毫秒后自动消失；但当用户把鼠标悬停（Hover）在某条 Toast 上细读内容时，该条提示的倒计时会立即暂停，直到鼠标移出后继续倒计时。

### 题目要求
实现 `getActiveToastsAt(events, queryTime)`：
- `events`：按时间戳 `at`（毫秒）非递减排列的事件数组：
  - `{ action: "push", id: string, at: number, ttlMs: number }`：
    - 创建新 Toast，初始 `remainingMs = ttlMs`、`hovered = false`。
    - 若 `ttlMs <= 0` 或在时刻 `at` 已存在同 `id` 的存活 Toast，则忽略。
  - `{ action: "hover_start", id: string, at: number }`：若该 Toast 存活，置 `hovered = true`（重复调用幂等）。
  - `{ action: "hover_end", id: string, at: number }`：若该 Toast 存活，置 `hovered = false`（重复调用幂等）。
  - `{ action: "dismiss", id: string, at: number }`：若该 Toast 存活则立即移除。
- **时钟推进与过期规则**：
  - 忽略所有 `event.at > queryTime` 的未来事件。
  - 在处理时刻 `at` 的事件**之前**，先将时钟从 `currentTime` 推进至 `at`（`dt = at - currentTime`）：
    - 对所有 `hovered === false` 的存活 Toast，令 `remainingMs -= dt`；
    - 立即清理所有 `remainingMs <= 0` 的已过期 Toast（因此 `t = 0` 推入、`ttlMs = 3000` 的 Toast 在 `t = 3000` 已过期，`t = 3000` 的 `hover_start` 无法挽救它）。
  - 处理完所有 `event.at <= queryTime` 的事件后，将时钟推进至 `queryTime` 并清理过期 Toast。
- 按创建先后顺序返回存活的 Toast 数组：`Array<{ id: string, remainingMs: number, hovered: boolean }>`。

### 示例
```js
getActiveToastsAt(
  [
    { action: "push", id: "t1", at: 0, ttlMs: 3000 },
    { action: "hover_start", id: "t1", at: 1000 }, // 剩余 2000ms 并暂停
    { action: "hover_end", id: "t1", at: 4000 },   // 仍剩 2000ms 并恢复计时
  ],
  5500
);
// -> [{ id: "t1", remainingMs: 500, hovered: false }]
```""",
                    "glossary_en": {
                        "TTL (Time-To-Live)": "Remaining active lifetime in milliseconds before a toast automatically dismisses.",
                        "hover pause": "Freezing an individual toast's countdown timer while hovered without affecting other unhovered toasts.",
                    },
                    "glossary_zh": {
                        "生存时间 (TTL)": "Toast 自动消失前剩余的毫秒倒计时。",
                        "悬停暂停 (Hover Pause)": "鼠标悬停时冻结该条 Toast 的倒计时，同时不影响其他未悬停 Toast 的正常倒计时。",
                    },
                    "reading_traps": [
                        "Always advance time and expire `remainingMs <= 0` toasts BEFORE applying the event at timestamp `at`",
                        "Ignore events with `event.at > queryTime` — do not process future dismiss or hover events",
                        "Once a toast expires, its `id` is free again and can be pushed again at a later timestamp",
                    ],
                    "entry_function": {
                        "javascript": "getActiveToastsAt",
                        "typescript": "getActiveToastsAt",
                    },
                    "starter_code": {
                        "javascript": """function getActiveToastsAt(events, queryTime) {
  // Simulate auto-dismiss TTL with hover pause and return surviving toasts at queryTime
  return [];
}
""",
                        "typescript": """type TimedToastEvent =
  | { action: "push"; id: string; at: number; ttlMs: number }
  | { action: "hover_start"; id: string; at: number }
  | { action: "hover_end"; id: string; at: number }
  | { action: "dismiss"; id: string; at: number };

interface SurvivingToast {
  id: string;
  remainingMs: number;
  hovered: boolean;
}

function getActiveToastsAt(
  events: TimedToastEvent[],
  queryTime: number
): SurvivingToast[] {
  // Simulate auto-dismiss TTL with hover pause and return surviving toasts at queryTime
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function getActiveToastsAt(events, queryTime) {
  let active = [];
  let currentTime = null;

  const advanceTo = (nextTime) => {
    if (currentTime === null) {
      currentTime = nextTime;
      return;
    }
    const dt = nextTime - currentTime;
    if (dt > 0) {
      for (const toast of active) {
        if (!toast.hovered) {
          toast.remainingMs -= dt;
        }
      }
      active = active.filter((toast) => toast.remainingMs > 0);
    }
    currentTime = nextTime;
  };

  for (const event of events) {
    if (event.at > queryTime) break;
    advanceTo(event.at);

    if (event.action === "push") {
      if (event.ttlMs <= 0) continue;
      if (active.some((t) => t.id === event.id)) continue;
      active.push({
        id: event.id,
        remainingMs: event.ttlMs,
        hovered: false,
      });
    } else if (event.action === "hover_start") {
      const target = active.find((t) => t.id === event.id);
      if (target) target.hovered = true;
    } else if (event.action === "hover_end") {
      const target = active.find((t) => t.id === event.id);
      if (target) target.hovered = false;
    } else if (event.action === "dismiss") {
      active = active.filter((t) => t.id !== event.id);
    }
  }

  advanceTo(queryTime);
  return active;
}
""",
                        "typescript": """type TimedToastEvent =
  | { action: "push"; id: string; at: number; ttlMs: number }
  | { action: "hover_start"; id: string; at: number }
  | { action: "hover_end"; id: string; at: number }
  | { action: "dismiss"; id: string; at: number };

interface SurvivingToast {
  id: string;
  remainingMs: number;
  hovered: boolean;
}

function getActiveToastsAt(
  events: TimedToastEvent[],
  queryTime: number
): SurvivingToast[] {
  let active: SurvivingToast[] = [];
  let currentTime: number | null = null;

  const advanceTo = (nextTime: number): void => {
    if (currentTime === null) {
      currentTime = nextTime;
      return;
    }
    const dt = nextTime - currentTime;
    if (dt > 0) {
      for (const toast of active) {
        if (!toast.hovered) {
          toast.remainingMs -= dt;
        }
      }
      active = active.filter((toast) => toast.remainingMs > 0);
    }
    currentTime = nextTime;
  };

  for (const event of events) {
    if (event.at > queryTime) break;
    advanceTo(event.at);

    if (event.action === "push") {
      if (event.ttlMs <= 0) continue;
      if (active.some((t) => t.id === event.id)) continue;
      active.push({
        id: event.id,
        remainingMs: event.ttlMs,
        hovered: false,
      });
    } else if (event.action === "hover_start") {
      const target = active.find((t) => t.id === event.id);
      if (target) target.hovered = true;
    } else if (event.action === "hover_end") {
      const target = active.find((t) => t.id === event.id);
      if (target) target.hovered = false;
    } else if (event.action === "dismiss") {
      active = active.filter((t) => t.id !== event.id);
    }
  }

  advanceTo(queryTime);
  return active;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "hover_freezes_and_resumes_countdown",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "at": 0, "ttlMs": 3000},
                                    {"action": "hover_start", "id": "t1", "at": 1000},
                                    {"action": "hover_end", "id": "t1", "at": 4000},
                                ],
                                5500,
                            ],
                            "expected": [{"id": "t1", "remainingMs": 500, "hovered": False}],
                        },
                        {
                            "name": "still_hovered_at_query_time_stays_active",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "at": 100, "ttlMs": 1000},
                                    {"action": "hover_start", "id": "t1", "at": 600},
                                ],
                                5000,
                            ],
                            "expected": [{"id": "t1", "remainingMs": 500, "hovered": True}],
                        },
                        {
                            "name": "exact_expiry_happens_before_hover_start",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "at": 0, "ttlMs": 3000},
                                    {"action": "hover_start", "id": "t1", "at": 3000},
                                ],
                                3000,
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "multiple_hover_cycles_and_ignore_future_events",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "t1", "at": 0, "ttlMs": 1000},
                                    {"action": "push", "id": "t2", "at": 0, "ttlMs": 2000},
                                    {"action": "hover_start", "id": "t1", "at": 400},
                                    {"action": "hover_end", "id": "t1", "at": 1000},
                                    {"action": "hover_start", "id": "t1", "at": 1200},
                                    {"action": "dismiss", "id": "t1", "at": 2500},
                                ],
                                2000,
                            ],
                            "expected": [{"id": "t1", "remainingMs": 400, "hovered": True}],
                        },
                        {
                            "name": "manual_dismiss_and_idempotent_hover_events",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "a", "at": 0, "ttlMs": 2000},
                                    {"action": "push", "id": "b", "at": 500, "ttlMs": 2000},
                                    {"action": "hover_start", "id": "a", "at": 600},
                                    {"action": "hover_start", "id": "a", "at": 800},
                                    {"action": "hover_end", "id": "b", "at": 900},
                                    {"action": "dismiss", "id": "a", "at": 1000},
                                ],
                                1500,
                            ],
                            "expected": [{"id": "b", "remainingMs": 1000, "hovered": False}],
                        },
                        {
                            "name": "zero_ttl_ignored_and_repush_after_expiry_allowed",
                            "mode": "function",
                            "args": [
                                [
                                    {"action": "push", "id": "z", "at": 0, "ttlMs": 0},
                                    {"action": "push", "id": "t1", "at": 0, "ttlMs": 500},
                                    {"action": "push", "id": "t1", "at": 600, "ttlMs": 1000},
                                ],
                                1100,
                            ],
                            "expected": [{"id": "t1", "remainingMs": 500, "hovered": False}],
                        },
                    ],
                    "expected_complexity": {"time": "O(E * A)", "space": "O(A)"},
                    "hint_ladder": [
                        "Write a helper `advanceTo(nextTime)` that subtracts `nextTime - currentTime` from every unhovered toast and removes toasts with `remainingMs <= 0`.",
                        "Call `advanceTo(event.at)` BEFORE applying each event (stopping once `event.at > queryTime`), then call `advanceTo(queryTime)` at the end.",
                        "Because `active` preserves insertion order, returning the surviving array directly satisfies creation-order output.",
                    ],
                    "hint_ladder_zh": [
                        "编写辅助函数 `advanceTo(nextTime)`，仅对未悬停的 Toast 扣减 `nextTime - currentTime`，并过滤掉 `remainingMs <= 0` 的条目。",
                        "遇到 `event.at > queryTime` 直接结束循环；对之前的每条事件先调用 `advanceTo(event.at)` 再应用事件，循环结束后再调用 `advanceTo(queryTime)`。",
                        "数组本身按推入顺序维护，因此最终存活数组天然满足创建先后顺序。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND JUNIOR 4: Sidebar Navigation Tree, Breadcrumbs & Pruning
    # =========================================================================
    {
        "slug": "frontend-tree-menu-junior",
        "title": "Sidebar Navigation Tree, Breadcrumbs & Permission Pruning",
        "domain": "frontend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Sidebar Navigation Tree, Breadcrumbs & Permission Pruning",
            "title_zh": "多级侧边栏菜单树、面包屑路径与权限/搜索剪枝",
            "domain": "frontend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Implement pure tree-traversal utilities for a multi-level sidebar menu: root-to-target breadcrumb lookup, RBAC permission pruning with empty-folder cleanup, and search filtering with ancestor auto-expansion.",
            "summary_zh": "实现多级侧边栏导航菜单树的纯函数工具集，涵盖根节点至目标菜单的面包屑路径查找、基于 RBAC 权限的菜单剪枝与空文件夹清理，以及关键词搜索过滤与祖先节点自动展开。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Controlled vs Uncontrolled Components in React",
                    "topic_zh": "React 中的受控组件与非受控组件对比",
                    "prompt_en": "Explain the difference between controlled and uncontrolled components in React—both for form inputs (`<input>`) and reusable UI widgets like a collapsible sidebar tree (`expandedIds` vs `defaultExpandedIds`). When do you choose each, and why does React warn if an input's `value` changes from `undefined` to a string?",
                    "prompt_zh": "请解释 React 中受控组件（Controlled）与非受控组件（Uncontrolled）的区别，既包括表单 `<input>`，也包括可折叠侧边栏树（`expandedIds` vs `defaultExpandedIds`）等 UI 组件。分别在什么场景下选择？为什么输入框的 `value` 从 `undefined` 变成字符串时 React 会发出警告？",
                    "key_points": [
                        "Controlled components keep state in React (`value`/`onChange` or `expandedIds`/`onToggle`), making validation, search auto-expand, and sibling sync straightforward",
                        "Uncontrolled components keep state in the DOM (`defaultValue` + `ref`) or internal state (`defaultExpandedIds`), minimizing boilerplate and re-renders for simple widgets",
                        "Passing `value={undefined}` initially makes React treat an input as uncontrolled; switching later to a string switches modes mid-lifecycle and triggers a warning — initialize to `''` or coalesce with `value ?? ''`",
                        "Reusable design-system components often support both patterns cleanly by accepting optional controlled props alongside uncontrolled defaults",
                    ],
                    "follow_ups": [
                        "Why does auto-expanding matching ancestors during sidebar search almost always require controlled `expandedIds` state?",
                        "How can you reset an uncontrolled form cleanly in React?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Immutable State Updates in Nested React State",
                    "topic_zh": "嵌套 React 状态中的不可变更新与浅比较机制",
                    "prompt_en": "Suppose your sidebar navigation tree is stored in React state (`useState` or `useReducer`). Why does mutating `node.children.push(...)` or `node.label = 'Settings'` directly fail to trigger a re-render (or break `React.memo`), and how do you immutably update a deeply nested node cleanly?",
                    "prompt_zh": "假设侧边栏菜单树保存在 React 的 `useState` 或 `useReducer` 中。为什么直接执行 `node.children.push(...)` 或 `node.label = 'Settings'` 会导致视图不刷新（或破坏 `React.memo` 优化）？你会如何优雅地不可变更新深层嵌套节点？",
                    "key_points": [
                        "React checks state changes via `Object.is` reference equality and compares `React.memo` props shallowly",
                        "Mutating a nested object or array in place preserves the exact top-level object reference, so React assumes nothing changed and skips re-rendering",
                        "Structural sharing clones only the nodes along the root-to-target path (`map` + object spread `{ ...node, children: ... }`) while reusing untouched sibling subtrees",
                        "For complex nested trees, `Immer` (`useImmerReducer`) or normalizing the tree into flat `byId` + `childIds` maps avoids error-prone manual spread nesting",
                    ],
                    "follow_ups": [
                        "What are the trade-offs between deep cloning the whole tree with `structuredClone` versus path-only structural sharing?",
                        "How does normalizing tree state into a flat map by `id` simplify drag-and-drop reordering or renaming?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Root-to-Target Breadcrumb Path Lookup",
                    "title_zh": "Part 1：根节点至目标菜单的面包屑路径查找",
                    "prompt_markdown_en": """### Background
When a user navigates to a deeply nested page (e.g., `Settings > Security > API Keys`), the top header renders a breadcrumb trail showing the exact path from the root navigation section down to the active menu item.

### Problem Statement
Implement `findBreadcrumbPath(tree, targetId)`:
- `tree`: array of root `MenuNode` objects, where each node has `{ id: string, label: string, children?: MenuNode[] }`.
- `targetId`: target menu item ID (`string`).
- Return an array of `{ id: string, label: string }` objects representing the path from the root node down to the node with `id === targetId` (inclusive).
- If `targetId` does not exist in `tree` (or `tree` is empty), return `[]`.
- Do **not** mutate `tree`.

### Example
```js
const tree = [
  {
    id: "settings",
    label: "Settings",
    children: [
      {
        id: "security",
        label: "Security",
        children: [{ id: "api-keys", label: "API Keys" }],
      },
    ],
  },
];
findBreadcrumbPath(tree, "api-keys");
// -> [
//   { id: "settings", label: "Settings" },
//   { id: "security", label: "Security" },
//   { id: "api-keys", label: "API Keys" },
// ]
```""",
                    "prompt_markdown_zh": """### 业务背景
当用户进入深层页面（如“设置 > 安全中心 > API 密钥”）时，页面顶部需要渲染面包屑导航，展示从根菜单一路向下到当前激活菜单的完整路径。

### 题目要求
实现 `findBreadcrumbPath(tree, targetId)`：
- `tree`：根菜单节点数组，每个节点结构为 `{ id: string, label: string, children?: MenuNode[] }`。
- `targetId`：目标菜单节点 ID（`string`）。
- 返回从根节点到目标节点（含目标节点自身）的 `{ id: string, label: string }[]` 路径数组。
- 若树中不存在 `targetId`（或 `tree` 为空），返回 `[]`。
- **不得修改**原 `tree`。

### 示例
```js
const tree = [
  {
    id: "settings",
    label: "Settings",
    children: [
      {
        id: "security",
        label: "Security",
        children: [{ id: "api-keys", label: "API Keys" }],
      },
    ],
  },
];
findBreadcrumbPath(tree, "api-keys");
// -> [
//   { id: "settings", label: "Settings" },
//   { id: "security", label: "Security" },
//   { id: "api-keys", label: "API Keys" },
// ]
```""",
                    "glossary_en": {
                        "breadcrumb trail": "Ordered list of ancestor menu items from top-level section down to the current page.",
                        "DFS backtracking": "Depth-first search that pushes the current node onto a path before recursing into children and pops it when a branch does not contain the target.",
                    },
                    "glossary_zh": {
                        "面包屑路径 (Breadcrumb Trail)": "从顶级菜单节点逐级指向当前页面的有序祖先路径列表。",
                        "DFS 回溯 (DFS Backtracking)": "深度优先递归前将当前节点压入路径栈，若子树未找到目标则在回溯时弹出，避免串入无关分支。",
                    },
                    "reading_traps": [
                        "Remember to pop/backtrack when a branch misses so nodes from earlier sibling branches do not leak into the returned path",
                        "Each returned breadcrumb item must contain ONLY `{ id, label }` (not `children`)",
                        "Nodes may omit `children` or have `children: []` — guard with `node.children || []`",
                    ],
                    "entry_function": {
                        "javascript": "findBreadcrumbPath",
                        "typescript": "findBreadcrumbPath",
                    },
                    "starter_code": {
                        "javascript": """function findBreadcrumbPath(tree, targetId) {
  // Return [{ id, label }, ...] from root to targetId, or [] if not found
  return [];
}
""",
                        "typescript": """interface MenuNode {
  id: string;
  label: string;
  children?: MenuNode[];
}

interface BreadcrumbItem {
  id: string;
  label: string;
}

function findBreadcrumbPath(tree: MenuNode[], targetId: string): BreadcrumbItem[] {
  // Return [{ id, label }, ...] from root to targetId, or [] if not found
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function findBreadcrumbPath(tree, targetId) {
  const path = [];

  const dfs = (nodes) => {
    for (const node of nodes || []) {
      path.push({ id: node.id, label: node.label });
      if (node.id === targetId) return true;
      if (node.children && node.children.length > 0 && dfs(node.children)) {
        return true;
      }
      path.pop();
    }
    return false;
  };

  return dfs(tree) ? path : [];
}
""",
                        "typescript": """interface MenuNode {
  id: string;
  label: string;
  children?: MenuNode[];
}

interface BreadcrumbItem {
  id: string;
  label: string;
}

function findBreadcrumbPath(tree: MenuNode[], targetId: string): BreadcrumbItem[] {
  const path: BreadcrumbItem[] = [];

  const dfs = (nodes: MenuNode[] | undefined): boolean => {
    for (const node of nodes || []) {
      path.push({ id: node.id, label: node.label });
      if (node.id === targetId) return true;
      if (node.children && node.children.length > 0 && dfs(node.children)) {
        return true;
      }
      path.pop();
    }
    return false;
  };

  return dfs(tree) ? path : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "deeply_nested_leaf_breadcrumb",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "settings",
                                        "label": "Settings",
                                        "children": [
                                            {"id": "profile", "label": "Profile"},
                                            {
                                                "id": "security",
                                                "label": "Security",
                                                "children": [
                                                    {"id": "api-keys", "label": "API Keys"},
                                                    {"id": "sessions", "label": "Sessions"},
                                                ],
                                            },
                                        ],
                                    }
                                ],
                                "api-keys",
                            ],
                            "expected": [
                                {"id": "settings", "label": "Settings"},
                                {"id": "security", "label": "Security"},
                                {"id": "api-keys", "label": "API Keys"},
                            ],
                        },
                        {
                            "name": "root_node_target_returns_single_item",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": "home", "label": "Home"},
                                    {"id": "reports", "label": "Reports", "children": [{"id": "sales", "label": "Sales"}]},
                                ],
                                "reports",
                            ],
                            "expected": [{"id": "reports", "label": "Reports"}],
                        },
                        {
                            "name": "missing_target_returns_empty_array",
                            "mode": "function",
                            "args": [
                                [{"id": "home", "label": "Home"}],
                                "unknown-id",
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "intermediate_folder_target_stops_at_folder",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "admin",
                                        "label": "Admin",
                                        "children": [
                                            {
                                                "id": "users",
                                                "label": "Users",
                                                "children": [{"id": "roles", "label": "Roles"}],
                                            }
                                        ],
                                    }
                                ],
                                "users",
                            ],
                            "expected": [
                                {"id": "admin", "label": "Admin"},
                                {"id": "users", "label": "Users"},
                            ],
                        },
                        {
                            "name": "backtracking_across_multiple_root_branches",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "branch-1",
                                        "label": "Branch 1",
                                        "children": [{"id": "b1-a", "label": "B1 A"}],
                                    },
                                    {
                                        "id": "branch-2",
                                        "label": "Branch 2",
                                        "children": [
                                            {"id": "b2-a", "label": "B2 A"},
                                            {"id": "b2-b", "label": "B2 B"},
                                        ],
                                    },
                                ],
                                "b2-b",
                            ],
                            "expected": [
                                {"id": "branch-2", "label": "Branch 2"},
                                {"id": "b2-b", "label": "B2 B"},
                            ],
                        },
                        {
                            "name": "empty_tree_returns_empty",
                            "mode": "function",
                            "args": [[], "any"],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(H)"},
                    "hint_ladder": [
                        "Run a recursive DFS helper keeping a shared `path` stack.",
                        "Push `{ id: node.id, label: node.label }` on entry; return `true` immediately if `node.id === targetId` or if recursing into `node.children` returns `true`.",
                        "If neither matches, `path.pop()` before moving to the next sibling.",
                    ],
                    "hint_ladder_zh": [
                        "编写递归 DFS 辅助函数并维护一个当前路径数组 `path`。",
                        "访问节点时压入 `{ id, label }`；若命中 `targetId` 或在子树递归中找到目标则立即返回 `true`。",
                        "若当前分支未命中，务必执行 `path.pop()` 回溯后再遍历下一个兄弟节点。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: RBAC Permission Pruning & Empty Folder Cleanup",
                    "title_zh": "Part 2：RBAC 权限剪枝与空文件夹清理",
                    "prompt_markdown_en": """### Background
Different user roles (Admin, Editor, Viewer) see different sidebar menus. Unauthorized items must be hidden, and collapsible folder groups (`isFolder: true`) that end up with zero visible children must also be pruned so users never see dead empty folders.

### Problem Statement
Implement `pruneMenuByPermissions(tree, userPermissions)` returning a **new** pruned tree without mutating `tree`:
- Input `PermissionMenuNode` shape:
  - `id: string`
  - `label: string`
  - `requiredPermission?: string | null` (if omitted, `null`, or `""`, the node is public and accessible to everyone)
  - `isFolder?: boolean` (defaults to `false`)
  - `children?: PermissionMenuNode[]`
- `userPermissions`: `string[]` granted to the current user.
- **Pruning Rules**:
  1. If a node has a non-empty `requiredPermission` NOT present in `userPermissions`, remove that node **and its entire subtree** (even if descendants are public).
  2. Recursively prune `node.children`.
  3. If `node.isFolder === true` and its pruned `children` array is empty (`length === 0`), **remove this folder as well** (this cascades upward so an outer folder holding only empty subfolders is also removed).
  4. Non-folder nodes (`!node.isFolder`) that pass their own permission check stay visible even if all their children are pruned.
- Return each surviving node normalized to `{ id: string, label: string, children: PrunedNode[] }` (with `children: []` when a node has no surviving children).

### Example
```js
pruneMenuByPermissions(
  [
    {
      id: "billing-folder",
      label: "Billing",
      isFolder: true,
      children: [
        { id: "invoices", label: "Invoices", requiredPermission: "billing:read" },
      ],
    },
    { id: "home", label: "Home" },
  ],
  []
);
// -> [{ id: "home", label: "Home", children: [] }]
// ("billing-folder" is pruned because its only child was unauthorized!)
```""",
                    "prompt_markdown_zh": """### 业务背景
不同角色的用户看到不同的侧边栏菜单。无权限的菜单项必须隐藏；若某个分组文件夹（`isFolder: true`）在权限过滤后没有任何可见子项，该空文件夹也必须一并裁剪掉。

### 题目要求
实现 `pruneMenuByPermissions(tree, userPermissions)`，在不修改原 `tree` 的前提下返回剪枝后的新菜单树：
- 输入节点结构：
  - `id: string`、`label: string`
  - `requiredPermission?: string | null`（省略、`null` 或 `""` 表示公开节点，所有人可见）
  - `isFolder?: boolean`（默认 `false`）
  - `children?: PermissionMenuNode[]`
- `userPermissions`：当前用户拥有的权限字符串数组。
- **剪枝规则**：
  1. 若节点配置了非空 `requiredPermission` 且不在 `userPermissions` 中，则移除该节点及**其整棵子树**（即使子节点是公开的）。
  2. 递归裁剪 `node.children`。
  3. 若 `node.isFolder === true` 且裁剪后的 `children` 为空数组，则**同时移除该空文件夹**（需自底向上级联生效：若父文件夹内仅剩被裁掉的空子文件夹，父文件夹也应被裁掉）。
  4. 非文件夹节点（`!node.isFolder`）只要自身有权限，即使子项全部被裁掉仍需保留。
- 每个保留下来的节点统一返回 `{ id: string, label: string, children: PrunedNode[] }`（无子节点时 `children` 为 `[]`）。

### 示例
```js
pruneMenuByPermissions(
  [
    {
      id: "billing-folder",
      label: "Billing",
      isFolder: true,
      children: [
        { id: "invoices", label: "Invoices", requiredPermission: "billing:read" },
      ],
    },
    { id: "home", label: "Home" },
  ],
  []
);
// -> [{ id: "home", label: "Home", children: [] }]
//（billing-folder 因唯一子项无权限而变空，被级联剪枝）
```""",
                    "glossary_en": {
                        "RBAC (Role-Based Access Control)": "Controlling UI/API visibility based on a user's set of granted permission strings.",
                        "cascading empty-folder pruning": "Post-order tree filtering where removing an empty subfolder can make its parent folder empty as well, pruning all the way up.",
                    },
                    "glossary_zh": {
                        "基于角色的访问控制 (RBAC)": "根据当前用户的权限集合控制菜单与功能可见性。",
                        "级联空文件夹剪枝": "后序遍历裁剪：先处理子节点，再判断当前文件夹是否为空，从而自动向上清理嵌套空文件夹。",
                    },
                    "reading_traps": [
                        "Check parent authorization BEFORE recursing — an unauthorized parent must hide its entire subtree even if children have no `requiredPermission`",
                        "Use post-order recursion (prune children first, THEN check `node.isFolder && prunedChildren.length === 0`) so nested empty folders cascade cleanly in a single pass",
                        "Non-folder nodes (`isFolder: false` or omitted) represent clickable pages and must stay visible even if `prunedChildren` is empty",
                    ],
                    "entry_function": {
                        "javascript": "pruneMenuByPermissions",
                        "typescript": "pruneMenuByPermissions",
                    },
                    "starter_code": {
                        "javascript": """function pruneMenuByPermissions(tree, userPermissions) {
  // Prune unauthorized subtrees and empty folders, returning [{ id, label, children }]
  return [];
}
""",
                        "typescript": """interface PermissionMenuNode {
  id: string;
  label: string;
  requiredPermission?: string | null;
  isFolder?: boolean;
  children?: PermissionMenuNode[];
}

interface PrunedMenuNode {
  id: string;
  label: string;
  children: PrunedMenuNode[];
}

function pruneMenuByPermissions(
  tree: PermissionMenuNode[],
  userPermissions: string[]
): PrunedMenuNode[] {
  // Prune unauthorized subtrees and empty folders, returning [{ id, label, children }]
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function pruneMenuByPermissions(tree, userPermissions) {
  const permSet = new Set(userPermissions || []);

  const prune = (nodes) => {
    const result = [];
    for (const node of nodes || []) {
      if (node.requiredPermission && !permSet.has(node.requiredPermission)) {
        continue;
      }
      const children = prune(node.children);
      if (node.isFolder && children.length === 0) {
        continue;
      }
      result.push({
        id: node.id,
        label: node.label,
        children,
      });
    }
    return result;
  };

  return prune(tree);
}
""",
                        "typescript": """interface PermissionMenuNode {
  id: string;
  label: string;
  requiredPermission?: string | null;
  isFolder?: boolean;
  children?: PermissionMenuNode[];
}

interface PrunedMenuNode {
  id: string;
  label: string;
  children: PrunedMenuNode[];
}

function pruneMenuByPermissions(
  tree: PermissionMenuNode[],
  userPermissions: string[]
): PrunedMenuNode[] {
  const permSet = new Set<string>(userPermissions || []);

  const prune = (nodes: PermissionMenuNode[] | undefined): PrunedMenuNode[] => {
    const result: PrunedMenuNode[] = [];
    for (const node of nodes || []) {
      if (node.requiredPermission && !permSet.has(node.requiredPermission)) {
        continue;
      }
      const children = prune(node.children);
      if (node.isFolder && children.length === 0) {
        continue;
      }
      result.push({
        id: node.id,
        label: node.label,
        children,
      });
    }
    return result;
  };

  return prune(tree);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "prune_unauthorized_leaves_and_empty_folder",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "billing-folder",
                                        "label": "Billing",
                                        "isFolder": True,
                                        "children": [
                                            {"id": "invoices", "label": "Invoices", "requiredPermission": "billing:read"},
                                            {"id": "payouts", "label": "Payouts", "requiredPermission": "billing:write"},
                                        ],
                                    },
                                    {
                                        "id": "team-folder",
                                        "label": "Team",
                                        "isFolder": True,
                                        "children": [
                                            {"id": "members", "label": "Members", "requiredPermission": "team:read"},
                                            {"id": "invite", "label": "Invite", "requiredPermission": "team:write"},
                                        ],
                                    },
                                ],
                                ["team:read"],
                            ],
                            "expected": [
                                {
                                    "id": "team-folder",
                                    "label": "Team",
                                    "children": [
                                        {"id": "members", "label": "Members", "children": []},
                                    ],
                                }
                            ],
                        },
                        {
                            "name": "unauthorized_parent_hides_public_children",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "admin",
                                        "label": "Admin",
                                        "requiredPermission": "admin:access",
                                        "isFolder": True,
                                        "children": [
                                            {"id": "status", "label": "System Status"},
                                        ],
                                    },
                                    {"id": "home", "label": "Home"},
                                ],
                                [],
                            ],
                            "expected": [
                                {"id": "home", "label": "Home", "children": []},
                            ],
                        },
                        {
                            "name": "cascading_nested_empty_folders_pruned",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "root-folder",
                                        "label": "Enterprise",
                                        "isFolder": True,
                                        "children": [
                                            {
                                                "id": "sub-folder",
                                                "label": "Compliance",
                                                "isFolder": True,
                                                "children": [
                                                    {"id": "audit", "label": "Audit Log", "requiredPermission": "audit:read"},
                                                ],
                                            }
                                        ],
                                    }
                                ],
                                [],
                            ],
                            "expected": [],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "non_folder_page_survives_when_all_children_pruned",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "settings",
                                        "label": "Settings Overview",
                                        "isFolder": False,
                                        "children": [
                                            {"id": "sso", "label": "SSO", "requiredPermission": "sso:manage"},
                                        ],
                                    }
                                ],
                                [],
                            ],
                            "expected": [
                                {"id": "settings", "label": "Settings Overview", "children": []},
                            ],
                        },
                        {
                            "name": "null_and_empty_required_permission_treated_as_public",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "docs",
                                        "label": "Docs",
                                        "isFolder": True,
                                        "requiredPermission": None,
                                        "children": [
                                            {"id": "faq", "label": "FAQ", "requiredPermission": ""},
                                            {"id": "internal", "label": "Internal", "requiredPermission": "staff"},
                                        ],
                                    }
                                ],
                                [],
                            ],
                            "expected": [
                                {
                                    "id": "docs",
                                    "label": "Docs",
                                    "children": [
                                        {"id": "faq", "label": "FAQ", "children": []},
                                    ],
                                }
                            ],
                        },
                        {
                            "name": "sibling_order_preserved_across_levels",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": "a", "label": "A", "requiredPermission": "p1"},
                                    {
                                        "id": "b",
                                        "label": "B",
                                        "isFolder": True,
                                        "children": [
                                            {"id": "b1", "label": "B1", "requiredPermission": "p2"},
                                            {"id": "b2", "label": "B2", "requiredPermission": "p1"},
                                        ],
                                    },
                                    {"id": "c", "label": "C"},
                                ],
                                ["p1", "p2"],
                            ],
                            "expected": [
                                {"id": "a", "label": "A", "children": []},
                                {
                                    "id": "b",
                                    "label": "B",
                                    "children": [
                                        {"id": "b1", "label": "B1", "children": []},
                                        {"id": "b2", "label": "B2", "children": []},
                                    ],
                                },
                                {"id": "c", "label": "C", "children": []},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + P)", "space": "O(N + P)"},
                    "hint_ladder": [
                        "Convert `userPermissions` into a `Set` upfront so permission checks run in `O(1)` time.",
                        "In your recursive `prune(nodes)` function, skip any node with a non-empty `requiredPermission` missing from the `Set` before recursing into its children.",
                        "Recursively compute `children = prune(node.children)`; if `node.isFolder && children.length === 0`, skip the folder, otherwise emit `{ id, label, children }`.",
                    ],
                    "hint_ladder_zh": [
                        "先把 `userPermissions` 转为 `Set`，确保单次权限判断为 `O(1)`。",
                        "递归函数 `prune(nodes)` 中先判断自身权限：若 `requiredPermission` 非空且不在 `Set` 中，直接跳过整棵子树。",
                        "随后递归求 `children = prune(node.children)`；若 `node.isFolder && children.length === 0` 则剪掉该文件夹，否则输出 `{ id, label, children }`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Sidebar Search Filter & Auto-Expand Ancestors",
                    "title_zh": "Part 3：侧边栏搜索过滤与祖先自动展开",
                    "prompt_markdown_en": """### Background
Large sidebars include a quick-filter box. As the user types, only matching menu items and their ancestor chain remain visible, and every ancestor leading to a matched descendant must automatically expand so the user sees the matches immediately.

### Problem Statement
Implement `filterMenuTree(tree, query)` returning `{ tree: FilteredNode[], expandedIds: string[] }`:
- `tree`: array of `MenuNode` (`{ id: string, label: string, children?: MenuNode[] }`). Do **not** mutate `tree`.
- Each `FilteredNode` has shape `{ id: string, label: string, children: FilteredNode[] }`.
- Normalize `q = (query || "").trim().toLowerCase()`.
- **If `q === ""` (empty or whitespace-only)**:
  - Return the entire tree normalized to `{ id, label, children }` nodes, and `expandedIds: []`.
- **If `q !== ""`**:
  - A node **directly matches** if `node.label.toLowerCase().includes(q)`.
  - Filter `node.children` recursively to get `keptChildren`.
  - Keep `node` if and only if `selfMatches || keptChildren.length > 0`, with its `children` set to `keptChildren`.
  - Add `node.id` to `expandedIds` if and only if `keptChildren.length > 0` (meaning `node` is an ancestor of at least one matching descendant!).
    - Note: if a node matches directly but has **no** matching descendants (`keptChildren.length === 0`), keep it with `children: []` and do **NOT** include its `id` in `expandedIds`.
  - Return `expandedIds` deduplicated and sorted lexicographically ascending (`a < b ? -1 : a > b ? 1 : 0`).

### Example
```js
const tree = [
  {
    id: "settings",
    label: "Settings",
    children: [
      { id: "profile", label: "Profile" },
      {
        id: "security",
        label: "Security",
        children: [{ id: "api-keys", label: "API Keys" }],
      },
    ],
  },
  { id: "billing", label: "Billing", children: [{ id: "invoices", label: "Invoices" }] },
];
filterMenuTree(tree, "api");
// -> {
//   tree: [{ id: "settings", label: "Settings", children: [{ id: "security", label: "Security", children: [{ id: "api-keys", label: "API Keys", children: [] }] }] }],
//   expandedIds: ["security", "settings"],
// }
```""",
                    "prompt_markdown_zh": """### 业务背景
大型后台侧边栏通常配有快速搜索框。用户输入关键词时，菜单树仅保留命中的节点及其祖先链路，同时自动展开所有通往命中子孙节点的祖先菜单，让结果立即可见。

### 题目要求
实现 `filterMenuTree(tree, query)`，返回 `{ tree: FilteredNode[], expandedIds: string[] }`：
- `tree`：菜单节点数组（`{ id: string, label: string, children?: MenuNode[] }`），**不得修改**原树。
- 输出节点统一格式为 `{ id: string, label: string, children: FilteredNode[] }`。
- 对搜索词归一化：`q = (query || "").trim().toLowerCase()`。
- **若 `q === ""`（空或全空白）**：
  - 返回归一化后的完整菜单树，且 `expandedIds: []`。
- **若 `q !== ""`**：
  - 若 `node.label.toLowerCase().includes(q)`，称该节点**直接命中**。
  - 递归过滤 `node.children` 得到 `keptChildren`。
  - 当且仅当 `selfMatches || keptChildren.length > 0` 时保留该节点，并将其 `children` 设为 `keptChildren`。
  - 当且仅当 `keptChildren.length > 0` 时（即该节点是至少一个命中子孙的祖先），将 `node.id` 加入 `expandedIds`。
    - 注意：如果某节点自身命中但其子节点均未命中（`keptChildren.length === 0`），则保留该节点（`children: []`），但**不要**把其 `id` 加入 `expandedIds`。
  - 返回的 `expandedIds` 须去重并按字典序升序排列（`a < b ? -1 : a > b ? 1 : 0`）。

### 示例
```js
filterMenuTree(tree, "api");
// -> {
//   tree: [settings -> [security -> [api-keys]]],
//   expandedIds: ["security", "settings"],
// }
```""",
                    "glossary_en": {
                        "ancestor chain": "All parent/grandparent nodes above a matching node up to the root of the tree.",
                        "auto-expand": "Programmatically expanding ancestor folders in a controlled sidebar tree so deep search matches are immediately visible.",
                    },
                    "glossary_zh": {
                        "祖先链路 (Ancestor Chain)": "从命中节点一路回溯至根节点路径上的所有上级节点。",
                        "自动展开 (Auto-Expand)": "在受控菜单树中自动展开包含搜索命中子孙的父级目录，避免结果被折叠隐藏。",
                    },
                    "reading_traps": [
                        "Only add `node.id` to `expandedIds` when `keptChildren.length > 0` — do not expand matched leaf nodes or matched parents with zero matching descendants",
                        "When `query.trim() === ''`, return the full normalized tree with `expandedIds: []` (do NOT expand all folders!)",
                        "Sort `expandedIds` lexicographically ascending (`a < b ? -1 : a > b ? 1 : 0`)",
                    ],
                    "entry_function": {
                        "javascript": "filterMenuTree",
                        "typescript": "filterMenuTree",
                    },
                    "starter_code": {
                        "javascript": """function filterMenuTree(tree, query) {
  // Return { tree, expandedIds } keeping matching nodes and their ancestor chain
  return { tree: [], expandedIds: [] };
}
""",
                        "typescript": """interface MenuNode {
  id: string;
  label: string;
  children?: MenuNode[];
}

interface FilteredMenuNode {
  id: string;
  label: string;
  children: FilteredMenuNode[];
}

interface FilterMenuResult {
  tree: FilteredMenuNode[];
  expandedIds: string[];
}

function filterMenuTree(tree: MenuNode[], query: string): FilterMenuResult {
  // Return { tree, expandedIds } keeping matching nodes and their ancestor chain
  return { tree: [], expandedIds: [] };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function filterMenuTree(tree, query) {
  const q = String(query || "").trim().toLowerCase();

  const normalize = (nodes) =>
    (nodes || []).map((node) => ({
      id: node.id,
      label: node.label,
      children: normalize(node.children),
    }));

  if (!q) {
    return { tree: normalize(tree), expandedIds: [] };
  }

  const expandedSet = new Set();

  const dfs = (nodes) => {
    const kept = [];
    for (const node of nodes || []) {
      const keptChildren = dfs(node.children);
      const selfMatches = node.label.toLowerCase().includes(q);
      if (selfMatches || keptChildren.length > 0) {
        if (keptChildren.length > 0) {
          expandedSet.add(node.id);
        }
        kept.push({
          id: node.id,
          label: node.label,
          children: keptChildren,
        });
      }
    }
    return kept;
  };

  const filteredTree = dfs(tree);
  const expandedIds = Array.from(expandedSet).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return { tree: filteredTree, expandedIds };
}
""",
                        "typescript": """interface MenuNode {
  id: string;
  label: string;
  children?: MenuNode[];
}

interface FilteredMenuNode {
  id: string;
  label: string;
  children: FilteredMenuNode[];
}

interface FilterMenuResult {
  tree: FilteredMenuNode[];
  expandedIds: string[];
}

function filterMenuTree(tree: MenuNode[], query: string): FilterMenuResult {
  const q = String(query || "").trim().toLowerCase();

  const normalize = (nodes: MenuNode[] | undefined): FilteredMenuNode[] =>
    (nodes || []).map((node) => ({
      id: node.id,
      label: node.label,
      children: normalize(node.children),
    }));

  if (!q) {
    return { tree: normalize(tree), expandedIds: [] };
  }

  const expandedSet = new Set<string>();

  const dfs = (nodes: MenuNode[] | undefined): FilteredMenuNode[] => {
    const kept: FilteredMenuNode[] = [];
    for (const node of nodes || []) {
      const keptChildren = dfs(node.children);
      const selfMatches = node.label.toLowerCase().includes(q);
      if (selfMatches || keptChildren.length > 0) {
        if (keptChildren.length > 0) {
          expandedSet.add(node.id);
        }
        kept.push({
          id: node.id,
          label: node.label,
          children: keptChildren,
        });
      }
    }
    return kept;
  };

  const filteredTree = dfs(tree);
  const expandedIds = Array.from(expandedSet).sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return { tree: filteredTree, expandedIds };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "deep_leaf_match_keeps_ancestors_and_sorts_expanded_ids",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "settings",
                                        "label": "Settings",
                                        "children": [
                                            {"id": "profile", "label": "Profile"},
                                            {
                                                "id": "security",
                                                "label": "Security",
                                                "children": [
                                                    {"id": "api-keys", "label": "API Keys"},
                                                    {"id": "sessions", "label": "Active Sessions"},
                                                ],
                                            },
                                        ],
                                    },
                                    {
                                        "id": "billing",
                                        "label": "Billing",
                                        "children": [{"id": "invoices", "label": "Invoices"}],
                                    },
                                ],
                                "  API ",
                            ],
                            "expected": {
                                "tree": [
                                    {
                                        "id": "settings",
                                        "label": "Settings",
                                        "children": [
                                            {
                                                "id": "security",
                                                "label": "Security",
                                                "children": [
                                                    {"id": "api-keys", "label": "API Keys", "children": []},
                                                ],
                                            }
                                        ],
                                    }
                                ],
                                "expandedIds": ["security", "settings"],
                            },
                        },
                        {
                            "name": "matched_parent_without_matching_children_not_expanded",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "settings",
                                        "label": "Settings",
                                        "children": [
                                            {
                                                "id": "security",
                                                "label": "Security",
                                                "children": [{"id": "api-keys", "label": "API Keys"}],
                                            }
                                        ],
                                    }
                                ],
                                "security",
                            ],
                            "expected": {
                                "tree": [
                                    {
                                        "id": "settings",
                                        "label": "Settings",
                                        "children": [
                                            {"id": "security", "label": "Security", "children": []},
                                        ],
                                    }
                                ],
                                "expandedIds": ["settings"],
                            },
                        },
                        {
                            "name": "blank_query_returns_full_tree_without_expanding",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "root",
                                        "label": "Root",
                                        "children": [{"id": "child", "label": "Child"}],
                                    }
                                ],
                                "   ",
                            ],
                            "expected": {
                                "tree": [
                                    {
                                        "id": "root",
                                        "label": "Root",
                                        "children": [{"id": "child", "label": "Child", "children": []}],
                                    }
                                ],
                                "expandedIds": [],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "multiple_branches_and_parent_plus_child_both_match",
                            "mode": "function",
                            "args": [
                                [
                                    {
                                        "id": "team",
                                        "label": "Team",
                                        "children": [
                                            {"id": "team-overview", "label": "Team Overview"},
                                            {"id": "members", "label": "Members"},
                                        ],
                                    },
                                    {
                                        "id": "billing",
                                        "label": "Billing",
                                        "children": [
                                            {"id": "team-invoices", "label": "Team Invoices"},
                                        ],
                                    },
                                ],
                                "team",
                            ],
                            "expected": {
                                "tree": [
                                    {
                                        "id": "team",
                                        "label": "Team",
                                        "children": [
                                            {"id": "team-overview", "label": "Team Overview", "children": []},
                                        ],
                                    },
                                    {
                                        "id": "billing",
                                        "label": "Billing",
                                        "children": [
                                            {"id": "team-invoices", "label": "Team Invoices", "children": []},
                                        ],
                                    },
                                ],
                                "expandedIds": ["billing", "team"],
                            },
                        },
                        {
                            "name": "no_matches_returns_empty_tree_and_expanded",
                            "mode": "function",
                            "args": [
                                [{"id": "home", "label": "Home"}],
                                "zebra",
                            ],
                            "expected": {"tree": [], "expandedIds": []},
                        },
                        {
                            "name": "root_level_match_has_empty_expanded_ids",
                            "mode": "function",
                            "args": [
                                [
                                    {"id": "dashboard", "label": "Dashboard", "children": [{"id": "kpi", "label": "KPI"}]},
                                    {"id": "help", "label": "Help"},
                                ],
                                "dash",
                            ],
                            "expected": {
                                "tree": [{"id": "dashboard", "label": "Dashboard", "children": []}],
                                "expandedIds": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N + A log A)", "space": "O(N)"},
                    "hint_ladder": [
                        "Handle empty/whitespace `query` first with a recursive normalizer returning `{ tree, expandedIds: [] }`.",
                        "For non-empty queries, recursively filter `node.children` first (`keptChildren`), then keep `node` if `selfMatches || keptChildren.length > 0`.",
                        "Record `node.id` in an `expandedSet` whenever `keptChildren.length > 0`, and sort the set into an array at the end.",
                    ],
                    "hint_ladder_zh": [
                        "先特判空白 `query`：递归规范化整棵树并返回 `expandedIds: []`。",
                        "非空搜索时采用后序遍历：先递归得到 `keptChildren`，满足 `selfMatches || keptChildren.length > 0` 即保留该节点。",
                        "只要 `keptChildren.length > 0` 就把 `node.id` 加入 `expandedSet`，最后转为按字典序升序排列的数组。",
                    ],
                },
            ],
        },
    },
]
