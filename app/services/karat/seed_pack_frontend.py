"""Extra Karat bilingual (EN + ZH) seed question pack for the Frontend track.

Exports `FRONTEND_EXTRA_SEED_SETS: list[dict]` containing 7 progressive 3-part
Karat mock interview sets (4 mid + 3 senior) for JavaScript & TypeScript:
1. frontend-router-matcher-mid (mid)
2. frontend-form-validator-mid (mid)
3. frontend-virtual-list-mid (mid)
4. frontend-undo-history-mid (mid)
5. frontend-reactive-signals-senior (senior)
6. frontend-query-cache-senior (senior)
7. frontend-layout-flexbox-senior (senior)
"""
from __future__ import annotations


FRONTEND_EXTRA_SEED_SETS: list[dict] = [
    # =========================================================================
    # FRONTEND EXTRA 1 (Mid): SPA Client Router, Dynamic Params & Guard Pipeline
    # =========================================================================
    {
        "slug": "frontend-router-matcher-mid",
        "title": "SPA Client Router, Dynamic Params & Guard Pipeline",
        "domain": "frontend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "SPA Client Router, Dynamic Params & Guard Pipeline",
            "title_zh": "SPA 前端路由匹配、动态参数解析与守卫编排",
            "domain": "frontend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Implement a client-side SPA router engine covering specificity-based pattern matching, nested route tree resolution with query parsing, and loop-safe navigation guards.",
            "summary_zh": "实现单页应用（SPA）前端路由核心引擎，涵盖静态/动态/通配符优先级匹配、嵌套路由树与查询串解析，以及防死循环的导航守卫重定向管道。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "History API vs Hash Routing & Server Fallback",
                    "topic_zh": "History API 与 Hash 路由机制及服务端回退",
                    "prompt_en": "Compare `window.history.pushState` routing against Hash (`#/users/42`) routing in a production SPA. Why does refreshing `/users/42` often return HTTP 404 after deploying a History API app, and how do you handle browser back/forward buttons cleanly?",
                    "prompt_zh": "对比生产级 SPA 中基于 `window.history.pushState` 的路由与 Hash（`#/users/42`）路由的差异。为什么部署 History 模式应用后直接刷新 `/users/42` 常报 404？浏览器前进/后退时又该如何正确同步视图？",
                    "key_points": [
                        "Hash changes stay client-side and fire `hashchange`; History API produces clean URLs suitable for SSR/SEO but requires server fallback (`try_files` -> `index.html`)",
                        "`pushState` does NOT trigger `popstate`; the router must intercept link clicks and emit updates manually while listening to `popstate` for browser back/forward",
                        "Relative asset paths break on deep nested routes unless absolute paths or `<base href='/'>` are configured",
                        "Preserve or restore scroll position per history entry state (`history.state`) on back navigation",
                    ],
                    "follow_ups": [
                        "How does returning `index.html` with HTTP 200 for unknown routes affect soft-404 SEO indexing?",
                        "What happens if an in-flight route loader resolves after the user has already clicked Back?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Route Code Splitting, Prefetching & Auth Guard Loops",
                    "topic_zh": "路由级代码分割、预加载与鉴权守卫重定向死循环",
                    "prompt_en": "How do route-based code splitting and link prefetching work together to speed up SPA navigations without wasting user bandwidth? Separately, how can misconfigured authentication guards trigger an infinite redirect loop, and how would you prevent it?",
                    "prompt_zh": "路由级代码分割（Code Splitting）与链接预加载（Prefetching）如何配合提升 SPA 切页速度，同时避免浪费移动端流量？另外，鉴权守卫为何容易触发无限重定向死循环，你会如何防御？",
                    "key_points": [
                        "Dynamic `import()` splits route chunks; prefetch on hover/focus or viewport intersection while respecting `navigator.connection.saveData`",
                        "Handle stale chunk 404 errors after a fresh deploy (chunk load error boundary / version reload)",
                        "Auth redirect loops occur when `/login` itself triggers an auth guard or redirects authenticated users to a role-denied page that sends them back to `/login`",
                        "Guard pipelines track visited targets in the current navigation cycle and enforce a max-redirect cap plus explicit public-route allowlists",
                    ],
                    "follow_ups": [
                        "How do you cancel or ignore an older async auth check when a newer navigation begins?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Specificity-Based Route Pattern Matcher",
                    "title_zh": "Part 1：基于优先级的路由模式匹配器",
                    "prompt_markdown_en": """### Background
A client-side SPA router maps incoming URL paths against registered route definitions containing static segments, dynamic parameters (`:param`), and catch-all wildcards (`*`).

### Problem Statement
Implement `matchRoute(routes, path)`:
- `routes`: array of `{ name: string, pattern: string }`.
- `path`: URL pathname string (e.g., `"/users/42/settings"`). Normalize paths by stripping leading/trailing slashes and ignoring empty segments (so `"/"` has 0 segments `[]`, and `"/users/42/"` equals `"/users/42"`).
- Pattern segment types:
  - **Static segment** (e.g., `"users"`): matches exact literal segment. Score = `3`.
  - **Dynamic segment** (`:paramName`): matches **exactly one** segment and captures `params[paramName] = segment`. Score = `2`.
  - **Catch-all wildcard** (`"*"`, only appears as the **final** segment of a pattern): matches **0 or more** remaining segments and captures `params["*"] = remainingSegments.join("/")` (`""` if 0 segments remain). Score = `1`.
- **Specificity Priority** (when multiple routes match `path`):
  - Build a rank vector for each matching pattern: `[score_0, score_1, ..., score_{m-1}, hasWildcard ? 0 : 4]`.
  - Compare rank vectors **lexicographically left-to-right**; the **higher** vector wins (so static > dynamic > wildcard at the earliest differing segment, exact match > trailing wildcard on equal prefix, and longer wildcard prefix > shorter wildcard prefix).
  - If two matching routes have identical rank vectors, choose the one that appears **earlier** in `routes`.
- Return `{ name, params }` for the winning route, or `null` if no route matches.

### Example
```js
const routes = [
  { name: "catchAll", pattern: "/*" },
  { name: "userDetail", pattern: "/users/:id" },
  { name: "userNew", pattern: "/users/new" },
];
matchRoute(routes, "/users/new/");
// -> { name: "userNew", params: {} }
matchRoute(routes, "/users/42");
// -> { name: "userDetail", params: { id: "42" } }
```""",
                    "prompt_markdown_zh": """### 业务背景
前端 SPA 路由器需要将当前浏览器路径与已注册的路由表进行匹配，支持静态路径段、动态参数段（`:param`）以及末尾通配符（`*`）。

### 题目要求
实现 `matchRoute(routes, path)`：
- `routes`：路由定义数组，每项为 `{ name: string, pattern: string }`。
- `path`：URL 路径字符串。需先做归一化：忽略首尾及多余斜杠并按 `"/"` 切分为非空路径段数组（根路径 `"/"` 对应 `[]`，`"/users/42/"` 与 `"/users/42"` 等价）。
- 路径段匹配规则：
  - **静态段**（如 `"users"`）：精确匹配字面量，权重分 `3`。
  - **动态参数段**（`:paramName`）：匹配**恰好一个**路径段，并将结果存入 `params[paramName]`，权重分 `2`。
  - **末尾通配符**（`"*"`，仅会出现在模式末尾）：匹配剩余 **0 个或多个**路径段，将 `remainingSegments.join("/")` 存入 `params["*"]`（若剩余 0 段则为 `""`），权重分 `1`。
- **优先级裁决规则**（多条路由同时命中时）：
  - 为每条命中的模式生成优先级向量：`[score_0, score_1, ..., score_{m-1}, hasWildcard ? 0 : 4]`。
  - 从左到右按字典序比较向量，**数值更大者胜出**（静态 > 动态 > 通配符；相同前缀下精确匹配胜过末尾通配符；更长前缀的通配符胜过更短前缀）。
  - 若两条路由优先级向量完全相同，则保留 `routes` 中**先定义**的那一条。
- 返回胜出路由的 `{ name, params }`；若无任何路由匹配，返回 `null`。

### 示例
```js
const routes = [
  { name: "catchAll", pattern: "/*" },
  { name: "userDetail", pattern: "/users/:id" },
  { name: "userNew", pattern: "/users/new" },
];
matchRoute(routes, "/users/new/"); // { name: "userNew", params: {} }
matchRoute(routes, "/users/42");   // { name: "userDetail", params: { id: "42" } }
```""",
                    "glossary_en": {
                        "specificity": "Deterministic ranking rule deciding which matching route pattern wins when more than one route matches a URL.",
                        "catch-all wildcard": "A trailing `*` segment capturing zero or more remaining URL path segments.",
                    },
                    "glossary_zh": {
                        "路由优先级 (Specificity)": "当多条路由同时匹配同一 URL 时，决定哪条路由最终胜出的排序规则。",
                        "末尾通配符 (Catch-all Wildcard)": "位于路由末尾的 `*`，可捕获剩余 0 个或多个路径段。",
                    },
                    "reading_traps": [
                        "Normalize trailing slashes so '/users/new/' matches '/users/new' and '/' splits to []",
                        "A trailing wildcard '*' matches 0 segments too (e.g., '/files/*' matches '/files' with params['*'] === '')",
                        "Exact match '/files' must beat '/files/*' on path '/files' (rank [3, 4] > [3, 1, 0])",
                    ],
                    "entry_function": {
                        "javascript": "matchRoute",
                        "typescript": "matchRoute",
                    },
                    "starter_code": {
                        "javascript": """function matchRoute(routes, path) {
  // Return { name, params } for the highest-specificity match, or null
  return null;
}
""",
                        "typescript": """interface RouteDef {
  name: string;
  pattern: string;
}

interface RouteMatch {
  name: string;
  params: Record<string, string>;
}

function matchRoute(routes: RouteDef[], path: string): RouteMatch | null {
  return null;
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function matchRoute(routes, path) {
  const splitSegments = (p) => String(p || "").split("/").filter(Boolean);
  const pathSegs = splitSegments(path);

  const compareRanks = (a, b) => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  let best = null;
  let bestRank = null;

  for (const route of routes) {
    const patSegs = splitSegments(route.pattern);
    const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
    const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;

    if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
    if (hasWildcard && pathSegs.length < fixedLen) continue;

    const params = {};
    const rank = [];
    let matched = true;

    for (let i = 0; i < fixedLen; i++) {
      const seg = patSegs[i];
      if (seg.startsWith(":")) {
        params[seg.slice(1)] = pathSegs[i];
        rank.push(2);
      } else if (seg === pathSegs[i]) {
        rank.push(3);
      } else {
        matched = false;
        break;
      }
    }

    if (!matched) continue;

    if (hasWildcard) {
      params["*"] = pathSegs.slice(fixedLen).join("/");
      rank.push(1, 0);
    } else {
      rank.push(4);
    }

    if (!bestRank || compareRanks(rank, bestRank) > 0) {
      bestRank = rank;
      best = { name: route.name, params };
    }
  }

  return best;
}
""",
                        "typescript": """interface RouteDef {
  name: string;
  pattern: string;
}

interface RouteMatch {
  name: string;
  params: Record<string, string>;
}

function matchRoute(routes: RouteDef[], path: string): RouteMatch | null {
  const splitSegments = (p: string): string[] => String(p || "").split("/").filter(Boolean);
  const pathSegs = splitSegments(path);

  const compareRanks = (a: number[], b: number[]): number => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  let best: RouteMatch | null = null;
  let bestRank: number[] | null = null;

  for (const route of routes) {
    const patSegs = splitSegments(route.pattern);
    const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
    const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;

    if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
    if (hasWildcard && pathSegs.length < fixedLen) continue;

    const params: Record<string, string> = {};
    const rank: number[] = [];
    let matched = true;

    for (let i = 0; i < fixedLen; i++) {
      const seg = patSegs[i];
      if (seg.startsWith(":")) {
        params[seg.slice(1)] = pathSegs[i];
        rank.push(2);
      } else if (seg === pathSegs[i]) {
        rank.push(3);
      } else {
        matched = false;
        break;
      }
    }

    if (!matched) continue;

    if (hasWildcard) {
      params["*"] = pathSegs.slice(fixedLen).join("/");
      rank.push(1, 0);
    } else {
      rank.push(4);
    }

    if (!bestRank || compareRanks(rank, bestRank) > 0) {
      bestRank = rank;
      best = { name: route.name, params };
    }
  }

  return best;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "static_beats_dynamic_beats_wildcard",
                            "args": [
                                [
                                    {"name": "catchAll", "pattern": "/*"},
                                    {"name": "userDetail", "pattern": "/users/:id"},
                                    {"name": "userNew", "pattern": "/users/new"},
                                ],
                                "/users/new/",
                            ],
                            "expected": {"name": "userNew", "params": {}},
                        },
                        {
                            "name": "dynamic_param_extraction",
                            "args": [
                                [
                                    {"name": "catchAll", "pattern": "/*"},
                                    {"name": "orgRepo", "pattern": "/orgs/:org/repos/:repo"},
                                ],
                                "/orgs/acme/repos/web-app",
                            ],
                            "expected": {"name": "orgRepo", "params": {"org": "acme", "repo": "web-app"}},
                        },
                        {
                            "name": "no_route_match_returns_null",
                            "args": [
                                [{"name": "home", "pattern": "/"}, {"name": "about", "pattern": "/about"}],
                                "/pricing",
                            ],
                            "expected": None,
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "exact_match_beats_empty_wildcard_and_longer_wildcard_wins",
                            "args": [
                                [
                                    {"name": "all", "pattern": "/*"},
                                    {"name": "filesWild", "pattern": "/files/*"},
                                    {"name": "filesRoot", "pattern": "/files"},
                                ],
                                "/files",
                            ],
                            "expected": {"name": "filesRoot", "params": {}},
                        },
                        {
                            "name": "multi_segment_wildcard_prefix_priority",
                            "args": [
                                [
                                    {"name": "all", "pattern": "/*"},
                                    {"name": "docsWild", "pattern": "/docs/*"},
                                    {"name": "docsV2", "pattern": "/docs/v2/*"},
                                ],
                                "/docs/v2/api/auth",
                            ],
                            "expected": {"name": "docsV2", "params": {"*": "api/auth"}},
                        },
                        {
                            "name": "left_to_right_tie_break_and_root_exact",
                            "args": [
                                [
                                    {"name": "sectionEdit", "pattern": "/:section/edit"},
                                    {"name": "userAction", "pattern": "/users/:action"},
                                    {"name": "userActionDup", "pattern": "/users/:other"},
                                ],
                                "/users/edit",
                            ],
                            "expected": {"name": "userAction", "params": {"action": "edit"}},
                        },
                    ],
                    "expected_complexity": {"time": "O(R * S)", "space": "O(S)"},
                    "hint_ladder": [
                        "Normalize both `path` and each `route.pattern` by splitting on `/` and filtering out empty segments.",
                        "Encode each matching route's specificity as an integer array `[...segmentScores, hasWildcard ? 0 : 4]` and compare lexicographically.",
                        "Keep track of the best match seen so far and only replace it when the new rank is strictly greater (preserving first-defined order on ties).",
                    ],
                    "hint_ladder_zh": [
                        "先用 `split('/').filter(Boolean)` 统一归一化 `path` 与 `pattern`，自动处理根路径与尾斜杠。",
                        "将每条命中路由转为权重数组 `[...段权重, hasWildcard ? 0 : 4]`，按字典序逐位比较。",
                        "仅在严格大于当前最优权重时更新结果，从而在同权重下自然保留先定义的路由。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Nested Route Tree Resolution & Query Parsing",
                    "title_zh": "Part 2：嵌套路由树解析、Meta 合并与 Query 解码",
                    "prompt_markdown_en": """### Problem Statement
Real SPA routers organize routes into nested layout trees and parse URL query parameters. Implement `resolveNestedRoute(routeTree, fullUrl)`:
- `routeTree`: array of nested route nodes `{ name: string, path: string, meta?: Record<string, any>, children?: RouteNode[] }`.
- `fullUrl`: URL string with path, optional query string (`?k=v&...`), and optional hash fragment (`#section`).
- **URL Preprocessing**:
  1. Strip any `#...` hash fragment first.
  2. Split at the first `?` into `pathname` and `queryString`.
  3. Parse `queryString` (if non-empty): split on `&`, ignore empty entries, split each entry at the first `=` (if no `=`, value is `""`), decode key and value via `decodeURIComponent(str.replace(/\\+/g, " "))`. If a key appears **once**, store its string value; if it appears **multiple times**, store an array of all its string values in appearance order.
- **Nested Tree Matching**:
  - Concatenate normalized segments from ancestor to descendant (`path: ""` represents an **index child route** sharing its parent's exact path).
  - Any node in the tree whose full pattern matches `pathname` is a candidate.
  - Rank candidates using the **Part 1 specificity rule**. If two candidates have the **exact same rank vector**, prefer the **deeper** node (so an index child route beats its bare parent layout!). If depth is also tied, keep the earlier DFS pre-order node.
  - For the winning node, return:
    - `matched`: array of route `name`s from root ancestor down to the winning node.
    - `params`: captured `:param` / `*` values along the full pattern (later segment overrides if duplicate param names occur).
    - `query`: parsed query object (`{}` if no query string).
    - `meta`: shallow merge of `meta` objects from root ancestor down to the winning node (child keys override parent keys).
- Return `null` if no node matches.

### Example
```js
const tree = [
  {
    name: "app",
    path: "/app",
    meta: { auth: true, layout: "main" },
    children: [
      { name: "appHome", path: "", meta: { title: "Home" } },
      { name: "project", path: "projects/:pid", meta: { layout: "project" } },
    ],
  },
];
resolveNestedRoute(tree, "/app/projects/9?tab=files&tag=ui&tag=ux#top");
// -> {
//   matched: ["app", "project"],
//   params: { pid: "9" },
//   query: { tab: "files", tag: ["ui", "ux"] },
//   meta: { auth: true, layout: "project", title: undefined -> omitted }
// }
```""",
                    "prompt_markdown_zh": """### 题目要求
真实前端路由通常采用嵌套布局树，并需要解析查询字符串（Query String）。实现 `resolveNestedRoute(routeTree, fullUrl)`：
- `routeTree`：嵌套路由节点数组，节点结构为 `{ name: string, path: string, meta?: Record<string, any>, children?: RouteNode[] }`。
- `fullUrl`：完整 URL 路径，可能包含查询串（`?k=v&...`）和锚点（`#section`）。
- **URL 预处理与 Query 解析**：
  1. 首先剥离 `#` 及其之后的 hash 片段。
  2. 按第一个 `?` 拆分为 `pathname` 和 `queryString`。
  3. 若 `queryString` 非空，按 `&` 拆分（忽略空项），每项按第一个 `=` 拆分为 `key` 和 `value`（无 `=` 时 `value` 为 `""`），并用 `decodeURIComponent(s.replace(/\\+/g, " "))` 解码。若某 `key` 仅出现 **1 次**，存为字符串；若出现**多次**，按出现顺序存为字符串数组。
- **嵌套树匹配与合并规则**：
  - 将从根到当前节点的各层 `path` 路径段依次拼接（`path: ""` 表示与父级路径完全相同的**默认子路由 / Index Route**）。
  - 树中任意完整路径匹配 `pathname` 的节点均作为候选。
  - 优先按 **Part 1 优先级向量**裁决；若优先级向量相同，选择**嵌套深度更深**的节点（确保 index 子路由优先于外层布局节点）；若深度也相同，保留 DFS 前序遍历中先出现的节点。
  - 返回 `{ matched, params, query, meta }`：
    - `matched`：从根节点到命中节点的 `name` 链路数组。
    - `params`：整条路径提取的动态参数与通配符字典。
    - `query`：解析后的查询参数字典（无查询串时为 `{}`）。
    - `meta`：沿祖先到命中节点依次浅合并的 `meta` 对象（子节点同名字段覆盖父节点）。
- 若无节点匹配，返回 `null`。""",
                    "glossary_en": {
                        "index route": "A child route with an empty relative path `\"\"` rendered inside its parent layout when the parent URL is visited directly.",
                        "route meta": "Arbitrary declarative metadata (e.g. `requiresAuth`, `layout`, `title`) inherited and overridden down the matched route chain.",
                    },
                    "glossary_zh": {
                        "默认子路由 (Index Route)": "相对路径为 `\"\"` 的子路由，当直接访问父路由路径时优先命中并在父布局内渲染。",
                        "路由元信息 (Meta)": "挂载在路由节点上的声明式配置（如鉴权标记、布局名称），沿匹配链路自顶向下浅合并覆盖。",
                    },
                    "reading_traps": [
                        "Strip `#hash` BEFORE splitting `?query`, otherwise the hash leaks into the last query value",
                        "Repeated query keys become string arrays while single keys stay plain strings",
                        "An index child (`path: ''`) has the same specificity rank as its parent, so deeper depth must win ties",
                    ],
                    "entry_function": {
                        "javascript": "resolveNestedRoute",
                        "typescript": "resolveNestedRoute",
                    },
                    "starter_code": {
                        "javascript": """function resolveNestedRoute(routeTree, fullUrl) {
  // Return { matched, params, query, meta } or null
  return null;
}
""",
                        "typescript": """interface RouteNode {
  name: string;
  path: string;
  meta?: Record<string, any>;
  children?: RouteNode[];
}

interface ResolvedRoute {
  matched: string[];
  params: Record<string, string>;
  query: Record<string, string | string[]>;
  meta: Record<string, any>;
}

function resolveNestedRoute(routeTree: RouteNode[], fullUrl: string): ResolvedRoute | null {
  return null;
}
""",
                    },
                    "reference_solution": {
                        "javascript": r"""function resolveNestedRoute(routeTree, fullUrl) {
  const withoutHash = String(fullUrl || "").split("#")[0];
  const qIdx = withoutHash.indexOf("?");
  const pathname = qIdx === -1 ? withoutHash : withoutHash.slice(0, qIdx);
  const queryStr = qIdx === -1 ? "" : withoutHash.slice(qIdx + 1);

  const splitSegments = (p) => String(p || "").split("/").filter(Boolean);
  const pathSegs = splitSegments(pathname);

  const decodePart = (s) => decodeURIComponent(s.replace(/\+/g, " "));
  const query = {};
  if (queryStr.length > 0) {
    for (const part of queryStr.split("&")) {
      if (!part) continue;
      const eqIdx = part.indexOf("=");
      const k = decodePart(eqIdx === -1 ? part : part.slice(0, eqIdx));
      const v = decodePart(eqIdx === -1 ? "" : part.slice(eqIdx + 1));
      if (Object.prototype.hasOwnProperty.call(query, k)) {
        if (Array.isArray(query[k])) {
          query[k].push(v);
        } else {
          query[k] = [query[k], v];
        }
      } else {
        query[k] = v;
      }
    }
  }

  const compareRanks = (a, b) => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  let best = null;
  let bestRank = null;
  let bestDepth = -1;

  const dfs = (nodes, prefixSegs, chainNames, mergedMeta, depth) => {
    for (const node of nodes || []) {
      const nodeSegs = splitSegments(node.path);
      const fullSegs = prefixSegs.concat(nodeSegs);
      const nextNames = chainNames.concat(node.name);
      const nextMeta = Object.assign({}, mergedMeta, node.meta || {});

      const hasWildcard = fullSegs.length > 0 && fullSegs[fullSegs.length - 1] === "*";
      const fixedLen = hasWildcard ? fullSegs.length - 1 : fullSegs.length;

      let canMatch = true;
      if (!hasWildcard && fullSegs.length !== pathSegs.length) canMatch = false;
      if (hasWildcard && pathSegs.length < fixedLen) canMatch = false;

      if (canMatch) {
        const params = {};
        const rank = [];
        for (let i = 0; i < fixedLen; i++) {
          const seg = fullSegs[i];
          if (seg.startsWith(":")) {
            params[seg.slice(1)] = pathSegs[i];
            rank.push(2);
          } else if (seg === pathSegs[i]) {
            rank.push(3);
          } else {
            canMatch = false;
            break;
          }
        }

        if (canMatch) {
          if (hasWildcard) {
            params["*"] = pathSegs.slice(fixedLen).join("/");
            rank.push(1, 0);
          } else {
            rank.push(4);
          }
          const cmp = bestRank ? compareRanks(rank, bestRank) : 1;
          if (cmp > 0 || (cmp === 0 && depth > bestDepth)) {
            bestRank = rank;
            bestDepth = depth;
            best = {
              matched: nextNames,
              params,
              query,
              meta: nextMeta,
            };
          }
        }
      }

      if (node.children && node.children.length > 0) {
        dfs(node.children, fullSegs, nextNames, nextMeta, depth + 1);
      }
    }
  };

  dfs(routeTree, [], [], {}, 0);
  return best;
}
""",
                        "typescript": r"""interface RouteNode {
  name: string;
  path: string;
  meta?: Record<string, any>;
  children?: RouteNode[];
}

interface ResolvedRoute {
  matched: string[];
  params: Record<string, string>;
  query: Record<string, string | string[]>;
  meta: Record<string, any>;
}

function resolveNestedRoute(routeTree: RouteNode[], fullUrl: string): ResolvedRoute | null {
  const withoutHash = String(fullUrl || "").split("#")[0];
  const qIdx = withoutHash.indexOf("?");
  const pathname = qIdx === -1 ? withoutHash : withoutHash.slice(0, qIdx);
  const queryStr = qIdx === -1 ? "" : withoutHash.slice(qIdx + 1);

  const splitSegments = (p: string): string[] => String(p || "").split("/").filter(Boolean);
  const pathSegs = splitSegments(pathname);

  const decodePart = (s: string): string => decodeURIComponent(s.replace(/\+/g, " "));
  const query: Record<string, string | string[]> = {};
  if (queryStr.length > 0) {
    for (const part of queryStr.split("&")) {
      if (!part) continue;
      const eqIdx = part.indexOf("=");
      const k = decodePart(eqIdx === -1 ? part : part.slice(0, eqIdx));
      const v = decodePart(eqIdx === -1 ? "" : part.slice(eqIdx + 1));
      if (Object.prototype.hasOwnProperty.call(query, k)) {
        const cur = query[k];
        if (Array.isArray(cur)) {
          cur.push(v);
        } else {
          query[k] = [cur, v];
        }
      } else {
        query[k] = v;
      }
    }
  }

  const compareRanks = (a: number[], b: number[]): number => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  let best: ResolvedRoute | null = null;
  let bestRank: number[] | null = null;
  let bestDepth = -1;

  const dfs = (
    nodes: RouteNode[] | undefined,
    prefixSegs: string[],
    chainNames: string[],
    mergedMeta: Record<string, any>,
    depth: number,
  ): void => {
    for (const node of nodes || []) {
      const nodeSegs = splitSegments(node.path);
      const fullSegs = prefixSegs.concat(nodeSegs);
      const nextNames = chainNames.concat(node.name);
      const nextMeta = Object.assign({}, mergedMeta, node.meta || {});

      const hasWildcard = fullSegs.length > 0 && fullSegs[fullSegs.length - 1] === "*";
      const fixedLen = hasWildcard ? fullSegs.length - 1 : fullSegs.length;

      let canMatch = true;
      if (!hasWildcard && fullSegs.length !== pathSegs.length) canMatch = false;
      if (hasWildcard && pathSegs.length < fixedLen) canMatch = false;

      if (canMatch) {
        const params: Record<string, string> = {};
        const rank: number[] = [];
        for (let i = 0; i < fixedLen; i++) {
          const seg = fullSegs[i];
          if (seg.startsWith(":")) {
            params[seg.slice(1)] = pathSegs[i];
            rank.push(2);
          } else if (seg === pathSegs[i]) {
            rank.push(3);
          } else {
            canMatch = false;
            break;
          }
        }

        if (canMatch) {
          if (hasWildcard) {
            params["*"] = pathSegs.slice(fixedLen).join("/");
            rank.push(1, 0);
          } else {
            rank.push(4);
          }
          const cmp = bestRank ? compareRanks(rank, bestRank) : 1;
          if (cmp > 0 || (cmp === 0 && depth > bestDepth)) {
            bestRank = rank;
            bestDepth = depth;
            best = {
              matched: nextNames,
              params,
              query,
              meta: nextMeta,
            };
          }
        }
      }

      if (node.children && node.children.length > 0) {
        dfs(node.children, fullSegs, nextNames, nextMeta, depth + 1);
      }
    }
  };

  dfs(routeTree, [], [], {}, 0);
  return best;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "nested_params_meta_override_and_query_parsing",
                            "args": [
                                [
                                    {
                                        "name": "app",
                                        "path": "/app",
                                        "meta": {"auth": True, "layout": "main"},
                                        "children": [
                                            {"name": "appHome", "path": "", "meta": {"title": "Home"}},
                                            {
                                                "name": "project",
                                                "path": "projects/:pid",
                                                "meta": {"layout": "project"},
                                            },
                                        ],
                                    }
                                ],
                                "/app/projects/9?tab=files&tag=ui&tag=ux#section-2",
                            ],
                            "expected": {
                                "matched": ["app", "project"],
                                "params": {"pid": "9"},
                                "query": {"tab": "files", "tag": ["ui", "ux"]},
                                "meta": {"auth": True, "layout": "project"},
                            },
                        },
                        {
                            "name": "index_child_beats_parent_layout",
                            "args": [
                                [
                                    {
                                        "name": "dashboard",
                                        "path": "/dashboard",
                                        "meta": {"auth": True},
                                        "children": [
                                            {"name": "dashboardIndex", "path": "", "meta": {"tab": "overview"}}
                                        ],
                                    }
                                ],
                                "/dashboard/",
                            ],
                            "expected": {
                                "matched": ["dashboard", "dashboardIndex"],
                                "params": {},
                                "query": {},
                                "meta": {"auth": True, "tab": "overview"},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "encoded_query_and_empty_flag_param",
                            "args": [
                                [{"name": "search", "path": "/search", "meta": {"public": True}}],
                                "/search?q=hello+world%21&debug&filter=a=b#results",
                            ],
                            "expected": {
                                "matched": ["search"],
                                "params": {},
                                "query": {"q": "hello world!", "debug": "", "filter": "a=b"},
                                "meta": {"public": True},
                            },
                        },
                        {
                            "name": "nested_wildcard_fallback_inherits_root_meta",
                            "args": [
                                [
                                    {
                                        "name": "root",
                                        "path": "/",
                                        "meta": {"theme": "dark"},
                                        "children": [
                                            {"name": "docs", "path": "docs/:slug", "meta": {"section": "docs"}},
                                            {"name": "notFound", "path": "*", "meta": {"status": 404}},
                                        ],
                                    }
                                ],
                                "/unknown/deep/path?ref=nav",
                            ],
                            "expected": {
                                "matched": ["root", "notFound"],
                                "params": {"*": "unknown/deep/path"},
                                "query": {"ref": "nav"},
                                "meta": {"theme": "dark", "status": 404},
                            },
                        },
                        {
                            "name": "unmatched_nested_tree_returns_null",
                            "args": [
                                [
                                    {
                                        "name": "admin",
                                        "path": "/admin",
                                        "children": [{"name": "users", "path": "users"}],
                                    }
                                ],
                                "/login?next=/admin",
                            ],
                            "expected": None,
                        },
                    ],
                    "expected_complexity": {"time": "O(N * S + Q)", "space": "O(D + Q)"},
                    "hint_ladder": [
                        "Parse the URL cleanly in order: strip `#hash`, split on the first `?`, then decode each `&` pair with `+` converted to space.",
                        "Run DFS over `routeTree`, passing down accumulated path segments, route name chain, merged `meta` object, and recursion `depth`.",
                        "Reuse the Part 1 specificity rank vector; break exact rank ties in favor of strictly greater `depth`.",
                    ],
                    "hint_ladder_zh": [
                        "严格按顺序预处理 URL：先去 `#hash`，再按首个 `?` 拆分路径和查询串，解码前把 `+` 替换为空格。",
                        "对路由树执行 DFS，沿途累积完整路径段、节点 `name` 链路、浅合并后的 `meta` 以及当前深度 `depth`。",
                        "复用 Part 1 的优先级向量比较逻辑；若权重完全一致，则深度更深的节点（如 index 子路由）胜出。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Declarative Route Guard Redirect Pipeline",
                    "title_zh": "Part 3：声明式路由守卫编排与死循环防护",
                    "prompt_markdown_en": """### Problem Statement
Before activating a route, an SPA router evaluates declarative navigation guards (authentication, RBAC roles, feature flags) that may allow, deny, or redirect navigation. Implement `runNavigationPipeline(routes, guards, startPath, context, maxRedirects)`:
- `routes`: array of `{ name: string, pattern: string, meta?: Record<string, any> }` matched using **Part 1** specificity rules. Normalize every path to `"/" + segments.join("/")` (so `"/"` stays `"/"` and `"/login/"` becomes `"/login"`).
- `context`: `{ isAuthenticated?: boolean, roles?: string[], flags?: Record<string, boolean> }`.
- `guards`: ordered array of declarative guard rules `{ name, matchRoute?, matchMeta?, condition, action, redirectTo? }`:
  - A guard **applies** to the matched route if:
    - (`!guard.matchRoute || guard.matchRoute === matched.name`) AND
    - every `[k, v]` in `guard.matchMeta` (if present) satisfies `(route.meta || {})[k] === v`.
  - An applicable guard **triggers** when its `condition` fires:
    - `{ type: "requireAuth" }`: triggers if `!context.isAuthenticated`.
    - `{ type: "requireRole", value }`: triggers if `!(context.roles || []).includes(value)`.
    - `{ type: "denyWhenAuth" }`: triggers if `Boolean(context.isAuthenticated)`.
    - `{ type: "featureFlag", value }`: triggers if `!(context.flags && context.flags[value])`.
- **Pipeline Execution**:
  - Maintain `trace = [normalizePath(startPath)]`, `visited = new Set(trace)`, and `redirects = 0`.
  - Loop on `currentPath`:
    1. Match `currentPath` against `routes`. If no match, return `{ status: "not_found", path: currentPath, route: null, params: {}, reason: null, trace }`.
    2. Check guards in order; stop at the **first** applicable guard that triggers:
       - If `guard.action === "deny"`: return `{ status: "denied", path: currentPath, route: matched.name, params: matched.params, reason: guard.name, trace }`.
       - If `guard.action === "redirect"`: let `target = normalizePath(guard.redirectTo)`:
         - **Cycle check first**: if `visited.has(target)`, return `{ status: "loop", path: target, route: null, params: {}, reason: guard.name, trace: [...trace, target] }`.
         - **Max redirects check**: if `redirects >= maxRedirects`, return `{ status: "max_redirects", path: currentPath, route: matched.name, params: matched.params, reason: guard.name, trace }`.
         - Otherwise increment `redirects`, add `target` to `visited` and `trace`, set `currentPath = target`, and continue the loop.
    3. If no guard triggers, return `{ status: "allowed", path: currentPath, route: matched.name, params: matched.params, reason: null, trace }`.

### Example
```js
// Unauthenticated user visits /admin/42 -> authGuard redirects to /login -> allowed
// Result: { status: "allowed", path: "/login", route: "login", params: {}, reason: null, trace: ["/admin/42", "/login"] }
```""",
                    "prompt_markdown_zh": """### 题目要求
SPA 路由在正式渲染页面前需要依次执行声明式导航守卫（登录校验、角色鉴权、灰度开关等），并防止重定向死循环或链条过长。实现 `runNavigationPipeline(routes, guards, startPath, context, maxRedirects)`：
- `routes`：扁平路由数组 `{ name, pattern, meta? }`，使用 **Part 1** 规则匹配。所有路径统一规范化为 `"/" + segments.join("/")`（根路径为 `"/"`，去除多余与尾部斜杠）。
- `context`：`{ isAuthenticated?: boolean, roles?: string[], flags?: Record<string, boolean> }`。
- `guards`：按顺序执行的守卫数组 `{ name, matchRoute?, matchMeta?, condition, action, redirectTo? }`：
  - **适用条件**：满足 `(!matchRoute || matchRoute === matched.name)` 且 `matchMeta`（若提供）中所有键值对与路由 `meta` 严格相等。
  - **触发条件**（`condition`）：
    - `{ type: "requireAuth" }`：`!context.isAuthenticated` 时触发。
    - `{ type: "requireRole", value }`：`!(context.roles || []).includes(value)` 时触发。
    - `{ type: "denyWhenAuth" }`：`Boolean(context.isAuthenticated)` 时触发。
    - `{ type: "featureFlag", value }`：`!(context.flags && context.flags[value])` 时触发。
- **执行流程**：
  - 维护 `trace = [normalizePath(startPath)]`、`visited = new Set(trace)` 和 `redirects = 0`。
  - 在每一跳 `currentPath` 上：
    1. 匹配路由；若无匹配，返回 `{ status: "not_found", path: currentPath, route: null, params: {}, reason: null, trace }`。
    2. 按序检查守卫，遇到**第一个**适用且触发的守卫立即处理：
       - `action === "deny"`：返回 `{ status: "denied", path: currentPath, route: matched.name, params: matched.params, reason: guard.name, trace }`。
       - `action === "redirect"`：计算 `target = normalizePath(guard.redirectTo)`：
         - **优先判环**：若 `visited.has(target)`，返回 `{ status: "loop", path: target, route: null, params: {}, reason: guard.name, trace: [...trace, target] }`。
         - **上限检查**：若 `redirects >= maxRedirects`，返回 `{ status: "max_redirects", path: currentPath, route: matched.name, params: matched.params, reason: guard.name, trace }`。
         - 否则 `redirects++`，将 `target` 加入 `visited` 和 `trace`，继续下一轮跳转。
    3. 若所有适用守卫均放行，返回 `{ status: "allowed", path: currentPath, route: matched.name, params: matched.params, reason: null, trace }`。""",
                    "glossary_en": {
                        "navigation guard": "Interceptor evaluated before route activation that can allow, deny, or redirect a navigation.",
                        "redirect cycle": "A closed loop of redirects (e.g. `/a -> /b -> /a` or `/login -> /login`) that would freeze the router if undetected.",
                    },
                    "glossary_zh": {
                        "导航守卫 (Navigation Guard)": "路由正式激活前的拦截器，用于鉴权、权限拒绝或重定向跳转。",
                        "重定向环路 (Redirect Cycle)": "形如 `/a -> /b -> /a` 或自跳转导致路由无限循环的错误配置。",
                    },
                    "reading_traps": [
                        "Check cycle detection (`visited.has(target)`) BEFORE checking `redirects >= maxRedirects` so a self/cycle loop always reports `status: 'loop'`",
                        "Normalize `startPath` and every `redirectTo` consistently (e.g., '/login/' === '/login')",
                        "When `status === 'loop'`, include the repeated `target` at the end of `trace`",
                    ],
                    "entry_function": {
                        "javascript": "runNavigationPipeline",
                        "typescript": "runNavigationPipeline",
                    },
                    "starter_code": {
                        "javascript": """function runNavigationPipeline(routes, guards, startPath, context, maxRedirects) {
  // Return { status, path, route, params, reason, trace }
  return null;
}
""",
                        "typescript": """interface PipelineRoute {
  name: string;
  pattern: string;
  meta?: Record<string, any>;
}

interface GuardRule {
  name: string;
  matchRoute?: string;
  matchMeta?: Record<string, any>;
  condition: { type: "requireAuth" | "requireRole" | "denyWhenAuth" | "featureFlag"; value?: string };
  action: "redirect" | "deny";
  redirectTo?: string;
}

interface NavContext {
  isAuthenticated?: boolean;
  roles?: string[];
  flags?: Record<string, boolean>;
}

interface PipelineResult {
  status: "allowed" | "denied" | "not_found" | "loop" | "max_redirects";
  path: string;
  route: string | null;
  params: Record<string, string>;
  reason: string | null;
  trace: string[];
}

function runNavigationPipeline(
  routes: PipelineRoute[],
  guards: GuardRule[],
  startPath: string,
  context: NavContext,
  maxRedirects: number,
): PipelineResult {
  return { status: "not_found", path: startPath, route: null, params: {}, reason: null, trace: [] };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function runNavigationPipeline(routes, guards, startPath, context, maxRedirects) {
  const splitSegments = (p) => String(p || "").split("/").filter(Boolean);
  const normalizePath = (p) => "/" + splitSegments(p).join("/");

  const compareRanks = (a, b) => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  const matchOne = (path) => {
    const pathSegs = splitSegments(path);
    let best = null;
    let bestRank = null;
    for (const route of routes) {
      const patSegs = splitSegments(route.pattern);
      const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
      const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;
      if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
      if (hasWildcard && pathSegs.length < fixedLen) continue;
      const params = {};
      const rank = [];
      let ok = true;
      for (let i = 0; i < fixedLen; i++) {
        const seg = patSegs[i];
        if (seg.startsWith(":")) {
          params[seg.slice(1)] = pathSegs[i];
          rank.push(2);
        } else if (seg === pathSegs[i]) {
          rank.push(3);
        } else {
          ok = false;
          break;
        }
      }
      if (!ok) continue;
      if (hasWildcard) {
        params["*"] = pathSegs.slice(fixedLen).join("/");
        rank.push(1, 0);
      } else {
        rank.push(4);
      }
      if (!bestRank || compareRanks(rank, bestRank) > 0) {
        bestRank = rank;
        best = { name: route.name, params, meta: route.meta || {} };
      }
    }
    return best;
  };

  const guardApplies = (guard, matched) => {
    if (guard.matchRoute && guard.matchRoute !== matched.name) return false;
    if (guard.matchMeta) {
      for (const [k, v] of Object.entries(guard.matchMeta)) {
        if (matched.meta[k] !== v) return false;
      }
    }
    return true;
  };

  const guardTriggers = (guard) => {
    const c = guard.condition;
    const ctx = context || {};
    if (c.type === "requireAuth") return !ctx.isAuthenticated;
    if (c.type === "requireRole") return !(ctx.roles || []).includes(c.value);
    if (c.type === "denyWhenAuth") return Boolean(ctx.isAuthenticated);
    if (c.type === "featureFlag") return !(ctx.flags && ctx.flags[c.value]);
    return false;
  };

  let currentPath = normalizePath(startPath);
  const trace = [currentPath];
  const visited = new Set([currentPath]);
  let redirects = 0;

  while (true) {
    const matched = matchOne(currentPath);
    if (!matched) {
      return {
        status: "not_found",
        path: currentPath,
        route: null,
        params: {},
        reason: null,
        trace,
      };
    }

    let redirected = false;
    for (const guard of guards) {
      if (!guardApplies(guard, matched)) continue;
      if (!guardTriggers(guard)) continue;

      if (guard.action === "deny") {
        return {
          status: "denied",
          path: currentPath,
          route: matched.name,
          params: matched.params,
          reason: guard.name,
          trace,
        };
      }

      if (guard.action === "redirect") {
        const target = normalizePath(guard.redirectTo);
        if (visited.has(target)) {
          return {
            status: "loop",
            path: target,
            route: null,
            params: {},
            reason: guard.name,
            trace: trace.concat(target),
          };
        }
        if (redirects >= maxRedirects) {
          return {
            status: "max_redirects",
            path: currentPath,
            route: matched.name,
            params: matched.params,
            reason: guard.name,
            trace,
          };
        }
        redirects += 1;
        visited.add(target);
        trace.push(target);
        currentPath = target;
        redirected = true;
        break;
      }
    }

    if (!redirected) {
      return {
        status: "allowed",
        path: currentPath,
        route: matched.name,
        params: matched.params,
        reason: null,
        trace,
      };
    }
  }
}
""",
                        "typescript": """interface PipelineRoute {
  name: string;
  pattern: string;
  meta?: Record<string, any>;
}

interface GuardRule {
  name: string;
  matchRoute?: string;
  matchMeta?: Record<string, any>;
  condition: { type: "requireAuth" | "requireRole" | "denyWhenAuth" | "featureFlag"; value?: string };
  action: "redirect" | "deny";
  redirectTo?: string;
}

interface NavContext {
  isAuthenticated?: boolean;
  roles?: string[];
  flags?: Record<string, boolean>;
}

interface PipelineResult {
  status: "allowed" | "denied" | "not_found" | "loop" | "max_redirects";
  path: string;
  route: string | null;
  params: Record<string, string>;
  reason: string | null;
  trace: string[];
}

function runNavigationPipeline(
  routes: PipelineRoute[],
  guards: GuardRule[],
  startPath: string,
  context: NavContext,
  maxRedirects: number,
): PipelineResult {
  const splitSegments = (p: string): string[] => String(p || "").split("/").filter(Boolean);
  const normalizePath = (p: string): string => "/" + splitSegments(p).join("/");

  const compareRanks = (a: number[], b: number[]): number => {
    const len = Math.max(a.length, b.length);
    for (let i = 0; i < len; i++) {
      const va = i < a.length ? a[i] : -1;
      const vb = i < b.length ? b[i] : -1;
      if (va !== vb) return va - vb;
    }
    return 0;
  };

  const matchOne = (
    path: string,
  ): { name: string; params: Record<string, string>; meta: Record<string, any> } | null => {
    const pathSegs = splitSegments(path);
    let best: { name: string; params: Record<string, string>; meta: Record<string, any> } | null = null;
    let bestRank: number[] | null = null;
    for (const route of routes) {
      const patSegs = splitSegments(route.pattern);
      const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
      const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;
      if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
      if (hasWildcard && pathSegs.length < fixedLen) continue;
      const params: Record<string, string> = {};
      const rank: number[] = [];
      let ok = true;
      for (let i = 0; i < fixedLen; i++) {
        const seg = patSegs[i];
        if (seg.startsWith(":")) {
          params[seg.slice(1)] = pathSegs[i];
          rank.push(2);
        } else if (seg === pathSegs[i]) {
          rank.push(3);
        } else {
          ok = false;
          break;
        }
      }
      if (!ok) continue;
      if (hasWildcard) {
        params["*"] = pathSegs.slice(fixedLen).join("/");
        rank.push(1, 0);
      } else {
        rank.push(4);
      }
      if (!bestRank || compareRanks(rank, bestRank) > 0) {
        bestRank = rank;
        best = { name: route.name, params, meta: route.meta || {} };
      }
    }
    return best;
  };

  const guardApplies = (
    guard: GuardRule,
    matched: { name: string; meta: Record<string, any> },
  ): boolean => {
    if (guard.matchRoute && guard.matchRoute !== matched.name) return false;
    if (guard.matchMeta) {
      for (const [k, v] of Object.entries(guard.matchMeta)) {
        if (matched.meta[k] !== v) return false;
      }
    }
    return true;
  };

  const guardTriggers = (guard: GuardRule): boolean => {
    const c = guard.condition;
    const ctx = context || {};
    if (c.type === "requireAuth") return !ctx.isAuthenticated;
    if (c.type === "requireRole") return !(ctx.roles || []).includes(c.value || "");
    if (c.type === "denyWhenAuth") return Boolean(ctx.isAuthenticated);
    if (c.type === "featureFlag") return !(ctx.flags && c.value && ctx.flags[c.value]);
    return false;
  };

  let currentPath = normalizePath(startPath);
  const trace: string[] = [currentPath];
  const visited = new Set<string>([currentPath]);
  let redirects = 0;

  while (true) {
    const matched = matchOne(currentPath);
    if (!matched) {
      return {
        status: "not_found",
        path: currentPath,
        route: null,
        params: {},
        reason: null,
        trace,
      };
    }

    let redirected = false;
    for (const guard of guards) {
      if (!guardApplies(guard, matched)) continue;
      if (!guardTriggers(guard)) continue;

      if (guard.action === "deny") {
        return {
          status: "denied",
          path: currentPath,
          route: matched.name,
          params: matched.params,
          reason: guard.name,
          trace,
        };
      }

      if (guard.action === "redirect") {
        const target = normalizePath(guard.redirectTo || "/");
        if (visited.has(target)) {
          return {
            status: "loop",
            path: target,
            route: null,
            params: {},
            reason: guard.name,
            trace: trace.concat(target),
          };
        }
        if (redirects >= maxRedirects) {
          return {
            status: "max_redirects",
            path: currentPath,
            route: matched.name,
            params: matched.params,
            reason: guard.name,
            trace,
          };
        }
        redirects += 1;
        visited.add(target);
        trace.push(target);
        currentPath = target;
        redirected = true;
        break;
      }
    }

    if (!redirected) {
      return {
        status: "allowed",
        path: currentPath,
        route: matched.name,
        params: matched.params,
        reason: null,
        trace,
      };
    }
  }
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "unauthenticated_redirects_to_login_and_allows",
                            "args": [
                                [
                                    {"name": "login", "pattern": "/login", "meta": {"public": True}},
                                    {"name": "adminUser", "pattern": "/admin/:id", "meta": {"auth": True}},
                                ],
                                [
                                    {
                                        "name": "authGuard",
                                        "matchMeta": {"auth": True},
                                        "condition": {"type": "requireAuth"},
                                        "action": "redirect",
                                        "redirectTo": "/login",
                                    }
                                ],
                                "/admin/42/",
                                {"isAuthenticated": False},
                                5,
                            ],
                            "expected": {
                                "status": "allowed",
                                "path": "/login",
                                "route": "login",
                                "params": {},
                                "reason": None,
                                "trace": ["/admin/42", "/login"],
                            },
                        },
                        {
                            "name": "detects_redirect_loop",
                            "args": [
                                [
                                    {"name": "login", "pattern": "/login"},
                                    {"name": "dashboard", "pattern": "/dashboard", "meta": {"role": "admin"}},
                                ],
                                [
                                    {
                                        "name": "guestOnly",
                                        "matchRoute": "login",
                                        "condition": {"type": "denyWhenAuth"},
                                        "action": "redirect",
                                        "redirectTo": "/dashboard",
                                    },
                                    {
                                        "name": "adminRedirect",
                                        "matchMeta": {"role": "admin"},
                                        "condition": {"type": "requireRole", "value": "admin"},
                                        "action": "redirect",
                                        "redirectTo": "/login",
                                    },
                                ],
                                "/login",
                                {"isAuthenticated": True, "roles": ["viewer"]},
                                5,
                            ],
                            "expected": {
                                "status": "loop",
                                "path": "/login",
                                "route": None,
                                "params": {},
                                "reason": "adminRedirect",
                                "trace": ["/login", "/dashboard", "/login"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "enforces_max_redirects_cap",
                            "args": [
                                [
                                    {"name": "step1", "pattern": "/s1"},
                                    {"name": "step2", "pattern": "/s2"},
                                    {"name": "step3", "pattern": "/s3"},
                                ],
                                [
                                    {
                                        "name": "g1",
                                        "matchRoute": "step1",
                                        "condition": {"type": "featureFlag", "value": "v2"},
                                        "action": "redirect",
                                        "redirectTo": "/s2",
                                    },
                                    {
                                        "name": "g2",
                                        "matchRoute": "step2",
                                        "condition": {"type": "featureFlag", "value": "v3"},
                                        "action": "redirect",
                                        "redirectTo": "/s3",
                                    },
                                ],
                                "/s1",
                                {"flags": {}},
                                1,
                            ],
                            "expected": {
                                "status": "max_redirects",
                                "path": "/s2",
                                "route": "step2",
                                "params": {},
                                "reason": "g2",
                                "trace": ["/s1", "/s2"],
                            },
                        },
                        {
                            "name": "rbac_deny_and_missing_redirect_target",
                            "args": [
                                [
                                    {"name": "billing", "pattern": "/billing/:org", "meta": {"auth": True}},
                                ],
                                [
                                    {
                                        "name": "authGuard",
                                        "matchMeta": {"auth": True},
                                        "condition": {"type": "requireAuth"},
                                        "action": "redirect",
                                        "redirectTo": "/login",
                                    },
                                    {
                                        "name": "billingRole",
                                        "matchRoute": "billing",
                                        "condition": {"type": "requireRole", "value": "finance"},
                                        "action": "deny",
                                    },
                                ],
                                "/billing/acme",
                                {"isAuthenticated": True, "roles": ["engineer"]},
                                3,
                            ],
                            "expected": {
                                "status": "denied",
                                "path": "/billing/acme",
                                "route": "billing",
                                "params": {"org": "acme"},
                                "reason": "billingRole",
                                "trace": ["/billing/acme"],
                            },
                        },
                        {
                            "name": "redirect_to_unknown_route_returns_not_found",
                            "args": [
                                [{"name": "beta", "pattern": "/beta", "meta": {"beta": True}}],
                                [
                                    {
                                        "name": "betaGate",
                                        "matchMeta": {"beta": True},
                                        "condition": {"type": "featureFlag", "value": "betaUI"},
                                        "action": "redirect",
                                        "redirectTo": "/waitlist",
                                    }
                                ],
                                "/beta",
                                {"flags": {"betaUI": False}},
                                3,
                            ],
                            "expected": {
                                "status": "not_found",
                                "path": "/waitlist",
                                "route": None,
                                "params": {},
                                "reason": None,
                                "trace": ["/beta", "/waitlist"],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(H * (R * S + G))", "space": "O(H + S)"},
                    "hint_ladder": [
                        "Normalize `startPath` and every `redirectTo` path first, and track visited normalized paths in a `Set` alongside the `trace` array.",
                        "On each hop, match the current path using Part 1 logic, then evaluate guards in array order and act on the first guard that both applies and triggers.",
                        "For `redirect`, test `visited.has(target)` before `redirects >= maxRedirects` so loops are always classified accurately.",
                    ],
                    "hint_ladder_zh": [
                        "对 `startPath` 和每次 `redirectTo` 做统一路径归一化，并用 `Set` 与 `trace` 数组同步记录已访问路径。",
                        "每一跳先按 Part 1 逻辑匹配路由，再依次检查守卫，遇到第一个适用且触发的守卫立即响应。",
                        "遇到 `redirect` 时务必先判断 `visited.has(target)` 判环，再判断是否超过 `maxRedirects`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 2 (Mid): Declarative Form Schema Validator & Dependency Graph
    # =========================================================================
    {
        "slug": "frontend-form-validator-mid",
        "title": "Declarative Form Schema Validator & Dependency Graph",
        "domain": "frontend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Declarative Form Schema Validator & Dependency Graph",
            "title_zh": "声明式表单校验引擎与字段联动依赖图",
            "domain": "frontend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a declarative frontend form engine featuring multi-rule schema validation, conditional field visibility & cross-field rules, and topological dependency recomputation.",
            "summary_zh": "构建声明式前端表单校验引擎，涵盖多规则字段校验、条件显隐与跨字段联动规则，以及基于拓扑排序的最小联动重算计划与循环依赖检测。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Controlled vs Uncontrolled Inputs & Async Validation Races",
                    "topic_zh": "受控与非受控表单及异步校验竞态治理",
                    "prompt_en": "When designing a 120-field enterprise onboarding form in React, how do you choose between controlled state and uncontrolled refs (e.g., React Hook Form)? Additionally, if a username field triggers a debounced async uniqueness check on every change, how do you prevent an older slow API response from overwriting a newer valid result?",
                    "prompt_zh": "在 React 中开发一个包含 120 个字段的企业级长表单时，如何权衡受控组件与非受控表单方案（如 React Hook Form）？此外，若用户名字段每次输入都会触发防抖异步查重，如何防止早发晚到的慢请求覆盖最新合法状态？",
                    "key_points": [
                        "Controlled inputs keep React state as single source of truth but can re-render large subtrees unless state is isolated per field or subscribed externally",
                        "Uncontrolled ref-based engines minimize re-renders on keystrokes while still syncing validation errors selectively",
                        "Debounce reduces request volume, while `AbortController` or a monotonically increasing validation request sequence ID discards stale async responses",
                        "Show pending validation state cleanly and block submit until in-flight async checks settle",
                    ],
                    "follow_ups": [
                        "Why is debouncing alone insufficient to prevent race conditions when network latency varies?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Accessible Form Validation Errors (ARIA) & Focus Management",
                    "topic_zh": "表单校验错误无障碍设计（ARIA）与焦点管理",
                    "prompt_en": "How do you wire up inline form validation errors so keyboard-only and screen-reader users immediately understand what failed and how to fix it upon submission?",
                    "prompt_zh": "在表单提交失败时，如何结合语义化 HTML、ARIA 属性与焦点管理，确保纯键盘用户与读屏器用户能第一时间感知错误位置与修复方式？",
                    "key_points": [
                        "Set `aria-invalid='true'` on invalid controls and link them via `aria-describedby` to the error element's unique `id`",
                        "Use `aria-live='polite'` (or `role='alert'` sparingly for submit summary) so dynamic errors are announced without interrupting typing aggressively",
                        "Move programmatic focus to the first invalid input or a top error summary with anchor links on failed submit",
                        "Never rely solely on red border color (WCAG color-contrast & non-color indicator requirements)",
                    ],
                    "follow_ups": [
                        "Why should `aria-describedby` be preferred over putting error messages inside `placeholder` attributes?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Synchronous Multi-Rule Field Schema Validator",
                    "title_zh": "Part 1：同步多规则声明式表单校验器",
                    "prompt_markdown_en": """### Background
Modern UI forms separate validation rules from rendering logic using a declarative JSON schema.

### Problem Statement
Implement `validateForm(schema, values)`:
- `schema`: object mapping `fieldName` -> rule config `{ required?, minLen?, maxLen?, min?, max?, pattern?, enum? }`.
- `values`: object mapping `fieldName` -> field value (`string | number | boolean | null | undefined`).
- **Empty Value Definition**: A value is considered **empty** iff it is `undefined`, `null`, or a string with `val.trim() === ""`. (Note: numeric `0` and boolean `false` are **NOT** empty!)
- **Validation Rules per Field**:
  1. If `rules.required === true` and value is empty -> add `"REQUIRED"`.
  2. **Short-circuit empty values**: If the value is empty (whether `required` is true or false), **skip** all remaining value rules below for this field.
  3. Otherwise (value is non-empty), evaluate all applicable rules independently:
     - `"MIN_LEN"`: `rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen`
     - `"MAX_LEN"`: `rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen`
     - `"MIN"`: `rules.min !== undefined && typeof val === "number" && val < rules.min`
     - `"MAX"`: `rules.max !== undefined && typeof val === "number" && val > rules.max`
     - `"PATTERN"`: `rules.pattern !== undefined && typeof val === "string" && !(new RegExp(rules.pattern).test(val))`
     - `"ENUM"`: `rules.enum !== undefined && !rules.enum.includes(val)`
- Return `{ valid, errors }`:
  - `errors`: map containing **only** fields with at least 1 error, where each field's array of error codes is **sorted alphabetically**.
  - `valid`: `true` iff `Object.keys(errors).length === 0`.

### Example
```js
validateForm(
  {
    username: { required: true, minLen: 4, pattern: "^[a-z0-9_]+$" },
    age: { min: 18, max: 120 },
  },
  { username: "A!", age: 16 }
);
// -> { valid: false, errors: { username: ["MIN_LEN", "PATTERN"], age: ["MIN"] } }
```""",
                    "prompt_markdown_zh": """### 业务背景
现代前端表单普遍通过声明式 JSON Schema 将校验逻辑与组件渲染解耦。

### 题目要求
实现 `validateForm(schema, values)`：
- `schema`：字段名到规则对象的映射 `{ required?, minLen?, maxLen?, min?, max?, pattern?, enum? }`。
- `values`：表单当前值字典（值可能为 `string | number | boolean | null | undefined`）。
- **空值判定**：当值为 `undefined`、`null` 或去首尾空白后为空字符串（`val.trim() === ""`）时视为空值。（注意：数字 `0` 和布尔 `false` **不是**空值！）
- **逐字段校验规则**：
  1. 若 `rules.required === true` 且值为空 -> 记录 `"REQUIRED"`。
  2. **空值短路**：只要值为空（无论是否必填），均**跳过**以下其余值规则，避免对可选空字段误报格式错或对必填空字段重复报错。
  3. 若值非空，独立检查所有配置规则：
     - `"MIN_LEN"`：配置了 `minLen` 且为字符串且 `val.length < rules.minLen`
     - `"MAX_LEN"`：配置了 `maxLen` 且为字符串且 `val.length > rules.maxLen`
     - `"MIN"`：配置了 `min` 且为数字且 `val < rules.min`
     - `"MAX"`：配置了 `max` 且为数字且 `val > rules.max`
     - `"PATTERN"`：配置了 `pattern` 且为字符串且 `!(new RegExp(rules.pattern).test(val))`
     - `"ENUM"`：配置了 `enum` 且 `!rules.enum.includes(val)`
- 返回 `{ valid, errors }`：
  - `errors` 仅包含**至少有 1 个错误**的字段，且每个字段的错误码数组按**字母升序**排列。
  - 当且仅当无任何字段报错时 `valid` 为 `true`。""",
                    "glossary_en": {
                        "declarative schema": "A serializable data description of validation rules decoupled from UI framework state.",
                        "empty short-circuit": "Skipping format/range checks when a field value is empty so optional fields remain valid and required fields emit only `REQUIRED`.",
                    },
                    "glossary_zh": {
                        "声明式 Schema": "与具体 UI 框架解耦、可序列化的表单规则描述对象。",
                        "空值短路": "字段值为空时跳过长度/正则/范围等后续规则，避免可选字段误报或错误堆积。",
                    },
                    "reading_traps": [
                        "Numeric 0 and boolean false are NOT empty — do not use `!val` for emptiness checks",
                        "Whitespace-only strings like '   ' count as empty",
                        "Sort each field's error codes alphabetically and omit valid fields from `errors`",
                    ],
                    "entry_function": {
                        "javascript": "validateForm",
                        "typescript": "validateForm",
                    },
                    "starter_code": {
                        "javascript": """function validateForm(schema, values) {
  // Return { valid: boolean, errors: Record<string, string[]> }
  return { valid: true, errors: {} };
}
""",
                        "typescript": """interface FieldRule {
  required?: boolean;
  minLen?: number;
  maxLen?: number;
  min?: number;
  max?: number;
  pattern?: string;
  enum?: Array<string | number>;
}

interface ValidationResult {
  valid: boolean;
  errors: Record<string, string[]>;
}

function validateForm(
  schema: Record<string, FieldRule>,
  values: Record<string, any>,
): ValidationResult {
  return { valid: true, errors: {} };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function validateForm(schema, values) {
  const errors = {};
  const isEmpty = (v) => v === undefined || v === null || (typeof v === "string" && v.trim() === "");

  for (const [field, rules] of Object.entries(schema)) {
    const val = values ? values[field] : undefined;
    const fieldErrors = [];
    const empty = isEmpty(val);

    if (rules.required && empty) {
      fieldErrors.push("REQUIRED");
    }
    if (!empty) {
      if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
        fieldErrors.push("MIN_LEN");
      }
      if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
        fieldErrors.push("MAX_LEN");
      }
      if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
        fieldErrors.push("MIN");
      }
      if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
        fieldErrors.push("MAX");
      }
      if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
        fieldErrors.push("PATTERN");
      }
      if (rules.enum !== undefined && !rules.enum.includes(val)) {
        fieldErrors.push("ENUM");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    errors,
  };
}
""",
                        "typescript": """interface FieldRule {
  required?: boolean;
  minLen?: number;
  maxLen?: number;
  min?: number;
  max?: number;
  pattern?: string;
  enum?: Array<string | number>;
}

interface ValidationResult {
  valid: boolean;
  errors: Record<string, string[]>;
}

function validateForm(
  schema: Record<string, FieldRule>,
  values: Record<string, any>,
): ValidationResult {
  const errors: Record<string, string[]> = {};
  const isEmpty = (v: any): boolean =>
    v === undefined || v === null || (typeof v === "string" && v.trim() === "");

  for (const [field, rules] of Object.entries(schema)) {
    const val = values ? values[field] : undefined;
    const fieldErrors: string[] = [];
    const empty = isEmpty(val);

    if (rules.required && empty) {
      fieldErrors.push("REQUIRED");
    }
    if (!empty) {
      if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
        fieldErrors.push("MIN_LEN");
      }
      if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
        fieldErrors.push("MAX_LEN");
      }
      if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
        fieldErrors.push("MIN");
      }
      if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
        fieldErrors.push("MAX");
      }
      if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
        fieldErrors.push("PATTERN");
      }
      if (rules.enum !== undefined && !rules.enum.includes(val)) {
        fieldErrors.push("ENUM");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    errors,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mixed_multi_rule_validation",
                            "args": [
                                {
                                    "username": {"required": True, "minLen": 4, "pattern": "^[a-z0-9_]+$"},
                                    "age": {"min": 18, "max": 120},
                                    "role": {"required": True, "enum": ["dev", "pm", "qa"]},
                                },
                                {"username": "A!", "age": 16, "role": "ceo"},
                            ],
                            "expected": {
                                "valid": False,
                                "errors": {
                                    "username": ["MIN_LEN", "PATTERN"],
                                    "age": ["MIN"],
                                    "role": ["ENUM"],
                                },
                            },
                        },
                        {
                            "name": "optional_empty_field_skips_rules",
                            "args": [
                                {
                                    "email": {"required": True, "pattern": "^[^@]+@[^@]+\\.[^@]+$"},
                                    "nickname": {"minLen": 3, "maxLen": 10},
                                },
                                {"email": "ada@example.com", "nickname": ""},
                            ],
                            "expected": {"valid": True, "errors": {}},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "whitespace_string_is_empty",
                            "args": [
                                {
                                    "title": {"required": True, "minLen": 5},
                                    "subtitle": {"minLen": 5},
                                },
                                {"title": "   ", "subtitle": "  \t "},
                            ],
                            "expected": {"valid": False, "errors": {"title": ["REQUIRED"]}},
                        },
                        {
                            "name": "numeric_zero_is_not_empty",
                            "args": [
                                {
                                    "discount": {"required": True, "min": 0, "max": 50},
                                    "seats": {"required": True, "min": 1},
                                },
                                {"discount": 0, "seats": 0},
                            ],
                            "expected": {"valid": False, "errors": {"seats": ["MIN"]}},
                        },
                        {
                            "name": "max_len_and_max_value_violations",
                            "args": [
                                {
                                    "code": {"maxLen": 3, "enum": ["US", "CA"]},
                                    "qty": {"max": 10},
                                },
                                {"code": "USA!", "qty": 11},
                            ],
                            "expected": {
                                "valid": False,
                                "errors": {"code": ["ENUM", "MAX_LEN"], "qty": ["MAX"]},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(F * R)", "space": "O(F)"},
                    "hint_ladder": [
                        "Write an explicit `isEmpty(v)` helper that checks `v === undefined || v === null || (typeof v === 'string' && v.trim() === '')`.",
                        "Evaluate `required` first; only evaluate `minLen`, `maxLen`, `min`, `max`, `pattern`, and `enum` when `!isEmpty(v)`.",
                        "Sort each field's error list before inserting it into `errors`, and skip fields with zero errors.",
                    ],
                    "hint_ladder_zh": [
                        "先封装 `isEmpty(v)`，明确区分 `undefined`/`null`/纯空白字符串与数字 `0`、布尔 `false`。",
                        "先判 `required`，仅当值非空时再逐条检查 `minLen`、`maxLen`、`min`、`max`、`pattern`、`enum`。",
                        "每个字段的错误码需排序，且零错误字段不要写入最终 `errors` 字典。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Conditional Visibility & Cross-Field Rules",
                    "title_zh": "Part 2：条件显隐控制与跨字段联合校验",
                    "prompt_markdown_en": """### Problem Statement
Extend Part 1 by implementing `validateConditionalForm(schema, values)` supporting dynamic visibility and cross-field constraints:
- Condition object shape: `{ field: string, eq?: any, neq?: any, in?: any[] }`:
  - Matches if `"eq" in cond` and `values[cond.field] === cond.eq`, OR `"neq" in cond` and `values[cond.field] !== cond.neq`, OR `"in" in cond` and `cond.in.includes(values[cond.field])`. (If multiple keys exist on one condition, all present predicates must hold.)
- Additional rule properties per field in `schema`:
  - `visibleWhen`: condition controlling visibility. If present and evaluates to `false`, the field is **hidden** — omit it from `visibleFields` and **skip all validation** for it!
  - `requiredWhen`: condition making a visible field required dynamically (`isRequired = Boolean(rules.required) || evalCond(rules.requiredWhen)`).
  - `equalsField`: string name of another field. When the current field is visible and **non-empty**, emit `"EQUALS_FIELD"` if `val !== values[rules.equalsField]`.
  - `gtField`: string name of another field. When the current field is visible and **non-empty** (`typeof val === "number"` and `typeof values[rules.gtField] === "number"`), emit `"GT_FIELD"` if `!(val > values[rules.gtField])`.
- All Part 1 rules (`required`, `minLen`, `maxLen`, `min`, `max`, `pattern`, `enum`) continue to apply for visible fields.
- Return `{ valid, visibleFields, errors }` where `visibleFields` is **sorted alphabetically**, and each field's error codes in `errors` are sorted alphabetically.

### Example
```js
validateConditionalForm(
  {
    accountType: { required: true, enum: ["personal", "business"] },
    taxId: { visibleWhen: { field: "accountType", eq: "business" }, required: true, minLen: 5 },
    password: { required: true, minLen: 6 },
    confirmPassword: { required: true, equalsField: "password" },
  },
  { accountType: "personal", taxId: "1", password: "secret", confirmPassword: "wrong" }
);
// taxId is hidden -> skipped!
// -> { valid: false, visibleFields: ["accountType", "confirmPassword", "password"], errors: { confirmPassword: ["EQUALS_FIELD"] } }
```""",
                    "prompt_markdown_zh": """### 题目要求
在 Part 1 基础上实现 `validateConditionalForm(schema, values)`，增加动态显隐与跨字段校验：
- 条件对象结构：`{ field: string, eq?: any, neq?: any, in?: any[] }`：
  - 对条件对象中出现的谓词逐一求值（全部成立则为真）：`"eq"` 要求 `values[field] === cond.eq`；`"neq"` 要求 `values[field] !== cond.neq`；`"in"` 要求 `cond.in.includes(values[field])`。
- 新增字段规则属性：
  - `visibleWhen`：显隐条件。若存在且求值为 `false`，该字段视为**隐藏**——不列入 `visibleFields`，且**跳过全部校验规则**。
  - `requiredWhen`：动态必填条件（字段可见时，若 `rules.required` 为真或 `requiredWhen` 为真，均按必填校验）。
  - `equalsField`：目标字段名。字段可见且**非空**时，若 `val !== values[rules.equalsField]`，记录 `"EQUALS_FIELD"`。
  - `gtField`：目标字段名。字段可见且**非空**（且自身与目标值均为数字）时，若 `!(val > values[rules.gtField])`，记录 `"GT_FIELD"`。
- 可见字段继续适用 Part 1 的全部规则。
- 返回 `{ valid, visibleFields, errors }`，其中 `visibleFields` 按字母升序排列，`errors` 中仅包含有错误的可见字段且错误码排序。""",
                    "glossary_en": {
                        "conditional visibility": "Showing or hiding form fields based on the current value of another controlling field.",
                        "cross-field validation": "A validation rule comparing one field against another field's value (e.g. password confirmation or min/max range).",
                    },
                    "glossary_zh": {
                        "条件显隐 (Conditional Visibility)": "根据控制字段的当前取值动态决定关联字段是否展示及参与校验。",
                        "跨字段校验 (Cross-Field Validation)": "依赖其他字段值完成比对的联合校验规则（如确认密码、价格区间）。",
                    },
                    "reading_traps": [
                        "Hidden fields must NEVER emit errors even if they currently hold stale invalid values",
                        "Use `'eq' in cond` instead of `cond.eq !== undefined` or truthiness checks so `eq: false` / `eq: 0` / `eq: ''` work",
                        "Sort `visibleFields` alphabetically before returning",
                    ],
                    "entry_function": {
                        "javascript": "validateConditionalForm",
                        "typescript": "validateConditionalForm",
                    },
                    "starter_code": {
                        "javascript": """function validateConditionalForm(schema, values) {
  // Return { valid, visibleFields, errors }
  return { valid: true, visibleFields: [], errors: {} };
}
""",
                        "typescript": """interface FieldCondition {
  field: string;
  eq?: any;
  neq?: any;
  in?: any[];
}

interface ConditionalFieldRule {
  required?: boolean;
  minLen?: number;
  maxLen?: number;
  min?: number;
  max?: number;
  pattern?: string;
  enum?: Array<string | number>;
  visibleWhen?: FieldCondition;
  requiredWhen?: FieldCondition;
  equalsField?: string;
  gtField?: string;
}

interface ConditionalValidationResult {
  valid: boolean;
  visibleFields: string[];
  errors: Record<string, string[]>;
}

function validateConditionalForm(
  schema: Record<string, ConditionalFieldRule>,
  values: Record<string, any>,
): ConditionalValidationResult {
  return { valid: true, visibleFields: [], errors: {} };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function validateConditionalForm(schema, values) {
  const vals = values || {};
  const errors = {};
  const visibleFields = [];

  const isEmpty = (v) => v === undefined || v === null || (typeof v === "string" && v.trim() === "");

  const evalCond = (cond) => {
    if (!cond) return true;
    const target = vals[cond.field];
    if (Object.prototype.hasOwnProperty.call(cond, "eq") && target !== cond.eq) return false;
    if (Object.prototype.hasOwnProperty.call(cond, "neq") && target === cond.neq) return false;
    if (Object.prototype.hasOwnProperty.call(cond, "in") && !cond.in.includes(target)) return false;
    return true;
  };

  for (const [field, rules] of Object.entries(schema)) {
    if (rules.visibleWhen && !evalCond(rules.visibleWhen)) {
      continue;
    }
    visibleFields.push(field);

    const val = vals[field];
    const empty = isEmpty(val);
    const fieldErrors = [];
    const isRequired = Boolean(rules.required) || (rules.requiredWhen ? evalCond(rules.requiredWhen) : false);

    if (isRequired && empty) {
      fieldErrors.push("REQUIRED");
    }

    if (!empty) {
      if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
        fieldErrors.push("MIN_LEN");
      }
      if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
        fieldErrors.push("MAX_LEN");
      }
      if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
        fieldErrors.push("MIN");
      }
      if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
        fieldErrors.push("MAX");
      }
      if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
        fieldErrors.push("PATTERN");
      }
      if (rules.enum !== undefined && !rules.enum.includes(val)) {
        fieldErrors.push("ENUM");
      }
      if (rules.equalsField !== undefined && val !== vals[rules.equalsField]) {
        fieldErrors.push("EQUALS_FIELD");
      }
      if (
        rules.gtField !== undefined &&
        typeof val === "number" &&
        typeof vals[rules.gtField] === "number" &&
        !(val > vals[rules.gtField])
      ) {
        fieldErrors.push("GT_FIELD");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  visibleFields.sort();
  return {
    valid: Object.keys(errors).length === 0,
    visibleFields,
    errors,
  };
}
""",
                        "typescript": """interface FieldCondition {
  field: string;
  eq?: any;
  neq?: any;
  in?: any[];
}

interface ConditionalFieldRule {
  required?: boolean;
  minLen?: number;
  maxLen?: number;
  min?: number;
  max?: number;
  pattern?: string;
  enum?: Array<string | number>;
  visibleWhen?: FieldCondition;
  requiredWhen?: FieldCondition;
  equalsField?: string;
  gtField?: string;
}

interface ConditionalValidationResult {
  valid: boolean;
  visibleFields: string[];
  errors: Record<string, string[]>;
}

function validateConditionalForm(
  schema: Record<string, ConditionalFieldRule>,
  values: Record<string, any>,
): ConditionalValidationResult {
  const vals = values || {};
  const errors: Record<string, string[]> = {};
  const visibleFields: string[] = [];

  const isEmpty = (v: any): boolean =>
    v === undefined || v === null || (typeof v === "string" && v.trim() === "");

  const evalCond = (cond?: FieldCondition): boolean => {
    if (!cond) return true;
    const target = vals[cond.field];
    if (Object.prototype.hasOwnProperty.call(cond, "eq") && target !== cond.eq) return false;
    if (Object.prototype.hasOwnProperty.call(cond, "neq") && target === cond.neq) return false;
    if (Object.prototype.hasOwnProperty.call(cond, "in") && !(cond.in || []).includes(target)) return false;
    return true;
  };

  for (const [field, rules] of Object.entries(schema)) {
    if (rules.visibleWhen && !evalCond(rules.visibleWhen)) {
      continue;
    }
    visibleFields.push(field);

    const val = vals[field];
    const empty = isEmpty(val);
    const fieldErrors: string[] = [];
    const isRequired = Boolean(rules.required) || (rules.requiredWhen ? evalCond(rules.requiredWhen) : false);

    if (isRequired && empty) {
      fieldErrors.push("REQUIRED");
    }

    if (!empty) {
      if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
        fieldErrors.push("MIN_LEN");
      }
      if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
        fieldErrors.push("MAX_LEN");
      }
      if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
        fieldErrors.push("MIN");
      }
      if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
        fieldErrors.push("MAX");
      }
      if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
        fieldErrors.push("PATTERN");
      }
      if (rules.enum !== undefined && !rules.enum.includes(val)) {
        fieldErrors.push("ENUM");
      }
      if (rules.equalsField !== undefined && val !== vals[rules.equalsField]) {
        fieldErrors.push("EQUALS_FIELD");
      }
      if (
        rules.gtField !== undefined &&
        typeof val === "number" &&
        typeof vals[rules.gtField] === "number" &&
        !(val > vals[rules.gtField])
      ) {
        fieldErrors.push("GT_FIELD");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  visibleFields.sort();
  return {
    valid: Object.keys(errors).length === 0,
    visibleFields,
    errors,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "hidden_field_skipped_and_equals_field_checked",
                            "args": [
                                {
                                    "accountType": {"required": True, "enum": ["personal", "business"]},
                                    "taxId": {
                                        "visibleWhen": {"field": "accountType", "eq": "business"},
                                        "required": True,
                                        "minLen": 5,
                                    },
                                    "password": {"required": True, "minLen": 6},
                                    "confirmPassword": {"required": True, "equalsField": "password"},
                                },
                                {
                                    "accountType": "personal",
                                    "taxId": "1",
                                    "password": "secret",
                                    "confirmPassword": "wrong",
                                },
                            ],
                            "expected": {
                                "valid": False,
                                "visibleFields": ["accountType", "confirmPassword", "password"],
                                "errors": {"confirmPassword": ["EQUALS_FIELD"]},
                            },
                        },
                        {
                            "name": "required_when_and_gt_field_range",
                            "args": [
                                {
                                    "shipping": {"required": True, "enum": ["pickup", "delivery"]},
                                    "address": {"requiredWhen": {"field": "shipping", "eq": "delivery"}},
                                    "minPrice": {"required": True, "min": 0},
                                    "maxPrice": {"required": True, "gtField": "minPrice"},
                                },
                                {"shipping": "delivery", "address": "", "minPrice": 100, "maxPrice": 100},
                            ],
                            "expected": {
                                "valid": False,
                                "visibleFields": ["address", "maxPrice", "minPrice", "shipping"],
                                "errors": {"address": ["REQUIRED"], "maxPrice": ["GT_FIELD"]},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "in_and_neq_predicates_valid_submission",
                            "args": [
                                {
                                    "country": {"required": True},
                                    "vat": {
                                        "visibleWhen": {"field": "country", "in": ["DE", "FR"]},
                                        "required": True,
                                    },
                                    "notes": {
                                        "visibleWhen": {"field": "country", "neq": "US"},
                                        "minLen": 2,
                                    },
                                },
                                {"country": "DE", "vat": "DE123", "notes": "EU order"},
                            ],
                            "expected": {
                                "valid": True,
                                "visibleFields": ["country", "notes", "vat"],
                                "errors": {},
                            },
                        },
                        {
                            "name": "eq_false_condition_handled_without_truthiness_bug",
                            "args": [
                                {
                                    "sameAsBilling": {"required": True},
                                    "shippingZip": {
                                        "visibleWhen": {"field": "sameAsBilling", "eq": False},
                                        "required": True,
                                    },
                                },
                                {"sameAsBilling": False, "shippingZip": ""},
                            ],
                            "expected": {
                                "valid": False,
                                "visibleFields": ["sameAsBilling", "shippingZip"],
                                "errors": {"shippingZip": ["REQUIRED"]},
                            },
                        },
                        {
                            "name": "gt_field_passes_with_zero_lower_bound",
                            "args": [
                                {
                                    "low": {"required": True, "min": 0},
                                    "high": {"required": True, "gtField": "low"},
                                },
                                {"low": 0, "high": 1},
                            ],
                            "expected": {
                                "valid": True,
                                "visibleFields": ["high", "low"],
                                "errors": {},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(F * R)", "space": "O(F)"},
                    "hint_ladder": [
                        "Implement `evalCond(cond)` checking property presence via `Object.prototype.hasOwnProperty.call(cond, ...)` so falsy values like `false` or `0` compare properly.",
                        "If `rules.visibleWhen` evaluates to `false`, immediately `continue` without adding the field to `visibleFields` or running rules.",
                        "Combine `rules.required` with `rules.requiredWhen`, then evaluate `equalsField` and `gtField` inside the non-empty block.",
                    ],
                    "hint_ladder_zh": [
                        "编写 `evalCond` 时用 `hasOwnProperty` 判断是否存在 `eq`/`neq`/`in`，避免 `false` 或 `0` 被误判。",
                        "若 `visibleWhen` 求值为 `false`，直接 `continue`，既不加入 `visibleFields` 也不校验。",
                        "将 `required` 与 `requiredWhen` 合并判定，再在非空分支里检查 `equalsField` 与 `gtField`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Reactive Field Dependency Propagation & Cycle Detection",
                    "title_zh": "Part 3：字段变更依赖传播、最小重算序与环路检测",
                    "prompt_markdown_en": """### Problem Statement
In a large reactive form, editing one field should re-evaluate **only** the changed fields and their transitive downstream dependents in valid topological order — while detecting cyclic field dependencies safely.

Implement `planValidationRecompute(dependencies, changedFields)`:
- `dependencies`: object `{ field: upstreamDeps[] }` where `field` depends on every upstream field listed in `upstreamDeps` (so a change in `u` propagates along directed edge `u -> field`).
- `changedFields`: array of field names edited by the user (may contain duplicates or fields with no entry in `dependencies`).
- **Algorithm**:
  1. Build the directed propagation graph (`upstream -> downstream`), deduplicating parallel edges.
  2. Collect the **minimal affected set** `affected`: all fields reachable from `changedFields` via 0 or more directed edges (`upstream -> downstream`). Unreachable fields (even if they contain cycles elsewhere in `dependencies`) are excluded.
  3. Restrict the directed edges to nodes inside `affected` and run **Kahn's topological sort** with **lexicographical tie-breaking**: whenever multiple nodes in `affected` have `inDegree === 0`, always emit the **alphabetically smallest** field name next.
  4. If all nodes in `affected` are ordered, return `{ hasCycle: false, order, blockedFields: [] }`.
  5. If any nodes in `affected` remain with `inDegree > 0` (due to a directed cycle in the reachable subgraph), return `{ hasCycle: true, order: [], blockedFields }` where `blockedFields` is the **sorted list** of all affected nodes that could not be ordered.

### Example
```js
planValidationRecompute(
  {
    subtotal: ["price", "qty"],
    tax: ["price", "subtotal"],
    total: ["subtotal", "tax"],
    notes: ["memo"],
  },
  ["price"]
);
// -> { hasCycle: false, order: ["price", "subtotal", "tax", "total"], blockedFields: [] }
```""",
                    "prompt_markdown_zh": """### 题目要求
在大型响应式表单中，用户修改某个字段时，应仅对受影响的最小子集按拓扑序重新计算与校验，并安全识别循环依赖。

实现 `planValidationRecompute(dependencies, changedFields)`：
- `dependencies`：字典 `{ field: upstreamDeps[] }`，表示 `field` 依赖 `upstreamDeps` 中的每个上游字段（变更沿有向边 `upstream -> field` 传播）。
- `changedFields`：本次被用户修改的字段名列表（可能包含重复项或未在 `dependencies` 中作为键出现的源字段）。
- **算法步骤**：
  1. 构建去重后的有向传播图（`upstream -> downstream`）。
  2. 从 `changedFields` 出发沿有向边 BFS/DFS，找出所有可达节点构成**最小受影响集合 `affected`**（包含起点自身；不可达的无关字段即便成环也忽略）。
  3. 在 `affected` 诱导子图上执行**字典序优先的 Kahn 拓扑排序**：当多个就绪节点入度为 0 时，始终先输出**字母序最小**的字段名。
  4. 若所有 `affected` 节点均成功排序，返回 `{ hasCycle: false, order, blockedFields: [] }`。
  5. 若仍有节点入度 `> 0`（受影响子图存在有向环），返回 `{ hasCycle: true, order: [], blockedFields }`，其中 `blockedFields` 为所有未能完成拓扑排序的受影响节点（按字母升序排列）。""",
                    "glossary_en": {
                        "topological order": "A linear ordering of DAG nodes where every upstream dependency appears strictly before every field that depends on it.",
                        "induced subgraph": "The subset of affected nodes together with only the directed edges whose endpoints both belong to that subset.",
                    },
                    "glossary_zh": {
                        "拓扑序 (Topological Order)": "有向无环图节点的线性排列，保证每个上游依赖字段严格排在下游联动字段之前。",
                        "诱导子图 (Induced Subgraph)": "仅保留受影响节点集合及两端均在该集合内的有向边所构成的子图。",
                    },
                    "reading_traps": [
                        "Edges in `dependencies` are listed as `field -> upstreamDeps`, so reverse them to `upstream -> field` for propagation!",
                        "Only count in-degrees from edges whose BOTH endpoints are inside `affected` (an unchanged upstream field must NOT block a changed downstream field!)",
                        "Always pick the lexicographically smallest zero-in-degree node next for deterministic ordering",
                    ],
                    "entry_function": {
                        "javascript": "planValidationRecompute",
                        "typescript": "planValidationRecompute",
                    },
                    "starter_code": {
                        "javascript": """function planValidationRecompute(dependencies, changedFields) {
  // Return { hasCycle: boolean, order: string[], blockedFields: string[] }
  return { hasCycle: false, order: [], blockedFields: [] };
}
""",
                        "typescript": """interface RecomputePlan {
  hasCycle: boolean;
  order: string[];
  blockedFields: string[];
}

function planValidationRecompute(
  dependencies: Record<string, string[]>,
  changedFields: string[],
): RecomputePlan {
  return { hasCycle: false, order: [], blockedFields: [] };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function planValidationRecompute(dependencies, changedFields) {
  const downstream = new Map();
  for (const [field, upstreams] of Object.entries(dependencies || {})) {
    for (const up of upstreams || []) {
      if (!downstream.has(up)) downstream.set(up, new Set());
      downstream.get(up).add(field);
    }
  }

  const affected = new Set();
  const queue = [];
  for (const f of changedFields || []) {
    if (!affected.has(f)) {
      affected.add(f);
      queue.push(f);
    }
  }

  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    const nexts = downstream.get(cur);
    if (!nexts) continue;
    for (const nxt of nexts) {
      if (!affected.has(nxt)) {
        affected.add(nxt);
        queue.push(nxt);
      }
    }
  }

  const inDegree = new Map();
  for (const node of affected) {
    inDegree.set(node, 0);
  }
  for (const u of affected) {
    const nexts = downstream.get(u);
    if (!nexts) continue;
    for (const v of nexts) {
      if (affected.has(v)) {
        inDegree.set(v, inDegree.get(v) + 1);
      }
    }
  }

  const ready = [];
  for (const [node, deg] of inDegree.entries()) {
    if (deg === 0) ready.push(node);
  }
  ready.sort();

  const order = [];
  while (ready.length > 0) {
    const u = ready.shift();
    order.push(u);
    const nexts = downstream.get(u);
    if (!nexts) continue;
    for (const v of nexts) {
      if (!affected.has(v)) continue;
      const nd = inDegree.get(v) - 1;
      inDegree.set(v, nd);
      if (nd === 0) {
        ready.push(v);
        ready.sort();
      }
    }
  }

  if (order.length < affected.size) {
    const orderedSet = new Set(order);
    const blockedFields = [...affected].filter((n) => !orderedSet.has(n)).sort();
    return { hasCycle: true, order: [], blockedFields };
  }

  return { hasCycle: false, order, blockedFields: [] };
}
""",
                        "typescript": """interface RecomputePlan {
  hasCycle: boolean;
  order: string[];
  blockedFields: string[];
}

function planValidationRecompute(
  dependencies: Record<string, string[]>,
  changedFields: string[],
): RecomputePlan {
  const downstream = new Map<string, Set<string>>();
  for (const [field, upstreams] of Object.entries(dependencies || {})) {
    for (const up of upstreams || []) {
      if (!downstream.has(up)) downstream.set(up, new Set<string>());
      downstream.get(up)!.add(field);
    }
  }

  const affected = new Set<string>();
  const queue: string[] = [];
  for (const f of changedFields || []) {
    if (!affected.has(f)) {
      affected.add(f);
      queue.push(f);
    }
  }

  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    const nexts = downstream.get(cur);
    if (!nexts) continue;
    for (const nxt of nexts) {
      if (!affected.has(nxt)) {
        affected.add(nxt);
        queue.push(nxt);
      }
    }
  }

  const inDegree = new Map<string, number>();
  for (const node of affected) {
    inDegree.set(node, 0);
  }
  for (const u of affected) {
    const nexts = downstream.get(u);
    if (!nexts) continue;
    for (const v of nexts) {
      if (affected.has(v)) {
        inDegree.set(v, (inDegree.get(v) || 0) + 1);
      }
    }
  }

  const ready: string[] = [];
  for (const [node, deg] of inDegree.entries()) {
    if (deg === 0) ready.push(node);
  }
  ready.sort();

  const order: string[] = [];
  while (ready.length > 0) {
    const u = ready.shift()!;
    order.push(u);
    const nexts = downstream.get(u);
    if (!nexts) continue;
    for (const v of nexts) {
      if (!affected.has(v)) continue;
      const nd = (inDegree.get(v) || 0) - 1;
      inDegree.set(v, nd);
      if (nd === 0) {
        ready.push(v);
        ready.sort();
      }
    }
  }

  if (order.length < affected.size) {
    const orderedSet = new Set<string>(order);
    const blockedFields = [...affected].filter((n) => !orderedSet.has(n)).sort();
    return { hasCycle: true, order: [], blockedFields };
  }

  return { hasCycle: false, order, blockedFields: [] };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "diamond_propagation_excludes_unrelated_fields",
                            "args": [
                                {
                                    "subtotal": ["price", "qty"],
                                    "tax": ["price", "subtotal"],
                                    "total": ["subtotal", "tax"],
                                    "notes": ["memo"],
                                },
                                ["price"],
                            ],
                            "expected": {
                                "hasCycle": False,
                                "order": ["price", "subtotal", "tax", "total"],
                                "blockedFields": [],
                            },
                        },
                        {
                            "name": "detects_mutual_dependency_cycle",
                            "args": [
                                {
                                    "discountPct": ["finalPrice"],
                                    "finalPrice": ["basePrice", "discountPct"],
                                },
                                ["basePrice"],
                            ],
                            "expected": {
                                "hasCycle": True,
                                "order": [],
                                "blockedFields": ["discountPct", "finalPrice"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "multiple_changed_fields_lexicographical_tie_break",
                            "args": [
                                {
                                    "summary": ["b", "a"],
                                    "badge": ["a"],
                                    "audit": ["b"],
                                },
                                ["b", "a", "a"],
                            ],
                            "expected": {
                                "hasCycle": False,
                                "order": ["a", "b", "audit", "badge", "summary"],
                                "blockedFields": [],
                            },
                        },
                        {
                            "name": "unreachable_cycle_ignored",
                            "args": [
                                {
                                    "loopA": ["loopB"],
                                    "loopB": ["loopA"],
                                    "fullName": ["firstName", "lastName"],
                                },
                                ["firstName"],
                            ],
                            "expected": {
                                "hasCycle": False,
                                "order": ["firstName", "fullName"],
                                "blockedFields": [],
                            },
                        },
                        {
                            "name": "self_loop_blocks_downstream_field",
                            "args": [
                                {
                                    "x": ["x"],
                                    "y": ["x"],
                                },
                                ["x"],
                            ],
                            "expected": {
                                "hasCycle": True,
                                "order": [],
                                "blockedFields": ["x", "y"],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O((V + E) log V)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Reverse `dependencies` into an adjacency map `upstream -> Set<downstream>` and BFS from `changedFields` to find the `affected` set.",
                        "Compute in-degrees considering ONLY edges where both endpoints belong to `affected`.",
                        "Keep the zero-in-degree frontier sorted alphabetically; if fewer than `affected.size` nodes finish, return `hasCycle: true` with the sorted remaining nodes.",
                    ],
                    "hint_ladder_zh": [
                        "将 `dependencies` 反转为 `upstream -> Set<downstream>` 邻接表，从 `changedFields` 做 BFS 收集 `affected` 集合。",
                        "仅统计两端都在 `affected` 内的边来初始化入度，避免未改动的上游字段错误阻塞下游。",
                        "维护按字母序排列的零入度队列；若最终输出数小于 `affected.size`，即存在环并返回剩余节点作为 `blockedFields`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 3 (Mid): Variable-Height Virtual List Viewport & Scroll Anchoring
    # =========================================================================
    {
        "slug": "frontend-virtual-list-mid",
        "title": "Variable-Height Virtual List Viewport & Scroll Anchoring",
        "domain": "frontend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Variable-Height Virtual List Viewport & Scroll Anchoring",
            "title_zh": "不定高虚拟列表视口计算与滚动锚点引擎",
            "domain": "frontend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Engineer the core viewport math for a variable-height virtualized list: prefix-sum binary search slicing, scroll-to-index alignment, and ResizeObserver scroll-anchor compensation.",
            "summary_zh": "实现不定高虚拟列表的核心视口引擎：前缀和二分查找可见切片、多对齐模式滚动定位（scrollToIndex），以及行高动态变化时的滚动锚点防跳动补偿。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Browser Rendering Pipeline & 60fps Scroll Jank Mitigation",
                    "topic_zh": "浏览器渲染管线与 60fps 滚动卡顿治理",
                    "prompt_en": "Walk through the browser rendering pipeline (Style -> Layout -> Paint -> Composite) when scrolling a 10,000-row chat feed. Why does positioning virtualized rows via `transform: translate3d(0, y, 0)` outperform mutating `top`, and how does forced synchronous layout cause frame drops?",
                    "prompt_zh": "结合浏览器渲染管线（Style -> Layout -> Paint -> Composite），分析滚动 10,000 条聊天消息列表时的性能瓶颈。为什么使用 `transform: translate3d(0, y, 0)` 定位虚拟列表项优于修改 `top`？强制同步布局（Forced Synchronous Layout）为何会导致掉帧？",
                    "key_points": [
                        "Virtualization keeps DOM node count O(visible + overscan) instead of O(N), shrinking Style/Layout/Paint cost dramatically",
                        "Mutating `top`/`height` triggers Layout + Paint; `transform` can stay on the GPU Composite thread",
                        "Reading layout geometry (`offsetHeight`, `getBoundingClientRect`) immediately after DOM writes forces synchronous layout thrashing inside the 16.6ms frame budget",
                        "Use `{ passive: true }` scroll listeners and `requestAnimationFrame` throttling to avoid blocking compositor scrolling",
                    ],
                    "follow_ups": [
                        "How does browser maximum CSS element height (~16M–33M px) break naive virtual lists with millions of rows?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "ResizeObserver, Dynamic Row Heights & Scroll Anchoring",
                    "topic_zh": "ResizeObserver 动态行高测量与滚动锚点防跳动",
                    "prompt_en": "In a variable-height feed where images load lazily or users expand comments above the current viewport, measured row heights change asynchronously. How do you integrate `ResizeObserver` with prefix-sum offsets and prevent the visible content from jumping?",
                    "prompt_zh": "在图片懒加载或评论展开等不定高信息流场景中，视口上方的列表项高度会异步变化。如何结合 `ResizeObserver` 更新前缀和偏移量，并防止当前阅读内容发生肉眼可见的跳动？",
                    "key_points": [
                        "Initialize unmeasured rows with an estimated height and update cached heights when `ResizeObserver` reports actual `borderBoxSize`",
                        "Apply scroll anchoring: if a resized row sits above the current top-most visible anchor item, shift `scrollTop` by `deltaHeight`",
                        "Keep `scrollTop === 0` pinned at the top so initial hydration above the fold does not drift downward",
                        "Batch height updates per frame or use a Fenwick tree / lazy prefix-sum invalidation when N is huge",
                    ],
                    "follow_ups": [
                        "When can browser-native CSS `overflow-anchor` conflict with a custom virtual list's DOM recycling?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Prefix-Sum Binary Search Visible Window",
                    "title_zh": "Part 1：前缀和二分查找可见切片与 Overscan",
                    "prompt_markdown_en": """### Background
Rendering 50,000 variable-height rows in the DOM freezes the browser. A virtual list computes which slice `[startIndex, endIndex]` intersects the viewport and translates it vertically by `offsetY`.

### Problem Statement
Implement `computeVisibleWindow(heights, scrollTop, viewportHeight, overscan)`:
- `heights`: array of positive integer pixel heights (`N = heights.length`).
- `scrollTop`: integer scroll position (clamp to `[0, Math.max(0, totalHeight - viewportHeight)]` before computing visibility).
- `viewportHeight`: positive integer viewport height.
- `overscan`: non-negative integer buffer count above and below the visible range.
- **Interval Semantics**:
  - Item `i` occupies half-open pixel interval `[offset[i], offset[i] + heights[i])` where `offset[0] = 0` and `totalHeight = sum(heights)`.
  - If `N === 0`, return `{ startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 }`.
  - Visible viewport covers `[effectiveScroll, effectiveScroll + viewportHeight)`.
  - Item `i` is **visible** iff it strictly overlaps the viewport: `offset[i] + heights[i] > effectiveScroll` AND `offset[i] < effectiveScroll + viewportHeight`.
  - Apply overscan clamped to `[0, N - 1]`:
    - `startIndex = Math.max(0, firstVisible - overscan)`
    - `endIndex = Math.min(N - 1, lastVisible + overscan)`
    - `offsetY = offset[startIndex]`
- Use prefix sums + binary search (`O(log N)` search step) and return `{ startIndex, endIndex, offsetY, totalHeight }`.

### Example
```js
computeVisibleWindow([50, 80, 40, 60, 70], 100, 100, 1);
// Offsets: [0, 50, 130, 170, 230], totalHeight = 300
// Viewport [100, 200) overlaps items 1 ([50,130)), 2 ([130,170)), 3 ([170,230))
// With overscan=1 -> startIndex=0, endIndex=4, offsetY=0, totalHeight=300
```""",
                    "prompt_markdown_zh": """### 业务背景
在 DOM 中直接渲染数万条不定高列表项会导致严重卡顿。虚拟列表通过计算当前视口相交的索引切片 `[startIndex, endIndex]` 及顶部偏移 `offsetY`，仅挂载少量节点。

### 题目要求
实现 `computeVisibleWindow(heights, scrollTop, viewportHeight, overscan)`：
- `heights`：正整数数组，表示每一项的像素高度（长度 `N`）。
- `scrollTop`：滚动距离（计算前先钳制到 `[0, Math.max(0, totalHeight - viewportHeight)]`）。
- `viewportHeight`：正整数视口高度；`overscan`：非负整数上下缓冲项数。
- **区间语义**：
  - 第 `i` 项占据左闭右开像素区间 `[offset[i], offset[i] + heights[i])`，`totalHeight = sum(heights)`。
  - 若 `N === 0`，返回 `{ startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 }`。
  - 视口覆盖区间 `[effectiveScroll, effectiveScroll + viewportHeight)`。
  - 第 `i` 项可见当且仅当与视口严格相交：`offset[i] + heights[i] > effectiveScroll` 且 `offset[i] < effectiveScroll + viewportHeight`。
  - 叠加缓冲区并钳制到 `[0, N - 1]`：`startIndex = Math.max(0, firstVisible - overscan)`、`endIndex = Math.min(N - 1, lastVisible + overscan)`、`offsetY = offset[startIndex]`。
- 利用前缀和与二分查找定位起止索引，返回 `{ startIndex, endIndex, offsetY, totalHeight }`。""",
                    "glossary_en": {
                        "overscan": "Extra off-screen rows rendered just above and below the viewport to prevent blank flashes during fast scrolling.",
                        "prefix sum": "Cumulative offset array `offset[i]` enabling O(log N) binary search from pixel coordinate to item index.",
                    },
                    "glossary_zh": {
                        "缓冲区 (Overscan)": "在可见视口上下额外多渲染的若干列表项，防止快速滚动时出现白屏闪烁。",
                        "前缀和 (Prefix Sum)": "记录每项起始像素坐标的累加数组，支持 O(log N) 二分反查索引。",
                    },
                    "reading_traps": [
                        "Use strict half-open overlap: an item ending at `effectiveScroll` (e.g. [0, 100) vs [100, 200)) is NOT visible",
                        "Clamp `scrollTop` to `[0, Math.max(0, totalHeight - viewportHeight)]` before searching",
                        "Return `offsetY = offset[startIndex]` (including overscan shift), NOT `offset[firstVisible]`",
                    ],
                    "entry_function": {
                        "javascript": "computeVisibleWindow",
                        "typescript": "computeVisibleWindow",
                    },
                    "starter_code": {
                        "javascript": """function computeVisibleWindow(heights, scrollTop, viewportHeight, overscan) {
  // Return { startIndex, endIndex, offsetY, totalHeight }
  return { startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 };
}
""",
                        "typescript": """interface VisibleWindow {
  startIndex: number;
  endIndex: number;
  offsetY: number;
  totalHeight: number;
}

function computeVisibleWindow(
  heights: number[],
  scrollTop: number,
  viewportHeight: number,
  overscan: number,
): VisibleWindow {
  return { startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function computeVisibleWindow(heights, scrollTop, viewportHeight, overscan) {
  const n = heights.length;
  if (n === 0) {
    return { startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 };
  }

  const offsets = new Array(n + 1);
  offsets[0] = 0;
  for (let i = 0; i < n; i++) {
    offsets[i + 1] = offsets[i] + heights[i];
  }
  const totalHeight = offsets[n];
  const maxScroll = Math.max(0, totalHeight - viewportHeight);
  const effectiveScroll = Math.max(0, Math.min(scrollTop, maxScroll));
  const viewportEnd = effectiveScroll + viewportHeight;

  // First index i where offsets[i + 1] > effectiveScroll
  let lo = 0;
  let hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (offsets[mid + 1] > effectiveScroll) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  const firstVisible = lo;

  // Last index i where offsets[i] < viewportEnd
  lo = firstVisible;
  hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (offsets[mid] < viewportEnd) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  const lastVisible = lo;

  const startIndex = Math.max(0, firstVisible - overscan);
  const endIndex = Math.min(n - 1, lastVisible + overscan);
  return {
    startIndex,
    endIndex,
    offsetY: offsets[startIndex],
    totalHeight,
  };
}
""",
                        "typescript": """interface VisibleWindow {
  startIndex: number;
  endIndex: number;
  offsetY: number;
  totalHeight: number;
}

function computeVisibleWindow(
  heights: number[],
  scrollTop: number,
  viewportHeight: number,
  overscan: number,
): VisibleWindow {
  const n = heights.length;
  if (n === 0) {
    return { startIndex: 0, endIndex: -1, offsetY: 0, totalHeight: 0 };
  }

  const offsets: number[] = new Array(n + 1);
  offsets[0] = 0;
  for (let i = 0; i < n; i++) {
    offsets[i + 1] = offsets[i] + heights[i];
  }
  const totalHeight = offsets[n];
  const maxScroll = Math.max(0, totalHeight - viewportHeight);
  const effectiveScroll = Math.max(0, Math.min(scrollTop, maxScroll));
  const viewportEnd = effectiveScroll + viewportHeight;

  let lo = 0;
  let hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (offsets[mid + 1] > effectiveScroll) {
      hi = mid;
    } else {
      lo = mid + 1;
    }
  }
  const firstVisible = lo;

  lo = firstVisible;
  hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (offsets[mid] < viewportEnd) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  const lastVisible = lo;

  const startIndex = Math.max(0, firstVisible - overscan);
  const endIndex = Math.min(n - 1, lastVisible + overscan);
  return {
    startIndex,
    endIndex,
    offsetY: offsets[startIndex],
    totalHeight,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "variable_heights_with_overscan",
                            "args": [[50, 80, 40, 60, 70], 100, 100, 1],
                            "expected": {"startIndex": 0, "endIndex": 4, "offsetY": 0, "totalHeight": 300},
                        },
                        {
                            "name": "exact_pixel_boundary_half_open_no_overscan",
                            "args": [[50, 50, 50, 50, 50], 100, 100, 0],
                            "expected": {"startIndex": 2, "endIndex": 3, "offsetY": 100, "totalHeight": 250},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_list",
                            "args": [[], 0, 200, 2],
                            "expected": {"startIndex": 0, "endIndex": -1, "offsetY": 0, "totalHeight": 0},
                        },
                        {
                            "name": "content_shorter_than_viewport",
                            "args": [[30, 40, 20], 50, 300, 2],
                            "expected": {"startIndex": 0, "endIndex": 2, "offsetY": 0, "totalHeight": 90},
                        },
                        {
                            "name": "scroll_past_max_clamps_to_bottom",
                            "args": [[40, 60, 50, 50, 100], 999, 100, 1],
                            "expected": {"startIndex": 3, "endIndex": 4, "offsetY": 150, "totalHeight": 300},
                        },
                    ],
                    "expected_complexity": {"time": "O(N) build, O(log N) query", "space": "O(N)"},
                    "hint_ladder": [
                        "Build a prefix-sum array `offsets` of length `N + 1` where item `i` spans `[offsets[i], offsets[i + 1])`.",
                        "Binary search for the smallest `i` with `offsets[i + 1] > effectiveScroll` and the largest `i` with `offsets[i] < effectiveScroll + viewportHeight`.",
                        "Expand `[firstVisible, lastVisible]` by `overscan`, clamp to `[0, N - 1]`, and return `offsets[startIndex]` as `offsetY`.",
                    ],
                    "hint_ladder_zh": [
                        "构建长度为 `N + 1` 的前缀和数组 `offsets`，第 `i` 项对应 `[offsets[i], offsets[i + 1])`。",
                        "分别用二分查找定位首个满足 `offsets[i + 1] > effectiveScroll` 的索引，以及最后一个满足 `offsets[i] < effectiveScroll + viewportHeight` 的索引。",
                        "向两侧扩展 `overscan` 并钳制在 `[0, N - 1]`，最后取 `offsets[startIndex]` 作为 `offsetY`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Scroll-to-Index Alignment Engine",
                    "title_zh": "Part 2：多对齐模式滚动定位（scrollToIndex）",
                    "prompt_markdown_en": """### Problem Statement
Users frequently jump to a specific row (e.g., jumping to a search hit or keyboard-navigating a listbox). Implement `computeScrollToIndex(heights, currentScrollTop, viewportHeight, targetIndex, align)`:
- `heights`: non-empty array of positive integer row heights (`0 <= targetIndex < heights.length`).
- `currentScrollTop`: integer current scroll position.
- `viewportHeight`: positive integer viewport height.
- `align`: one of `"start"`, `"center"`, `"end"`, `"nearest"`.
- Let `totalHeight = sum(heights)`, `maxScroll = Math.max(0, totalHeight - viewportHeight)`, `current = Math.max(0, Math.min(currentScrollTop, maxScroll))`, `itemTop = offset[targetIndex]`, `itemHeight = heights[targetIndex]`, `itemBottom = itemTop + itemHeight`.
- Compute `rawScrollTop` by alignment mode:
  - `"start"`: `itemTop`
  - `"end"`: `itemBottom - viewportHeight`
  - `"center"`: `Math.floor(itemTop - (viewportHeight - itemHeight) / 2)`
  - `"nearest"`:
    1. If item is already fully within `[current, current + viewportHeight]` (`itemTop >= current && itemBottom <= current + viewportHeight`): keep `current`.
    2. Else if `itemTop < current`: align top -> `itemTop`.
    3. Else (`itemBottom > current + viewportHeight`): align bottom -> `itemBottom - viewportHeight`.
- Return the final integer scroll position clamped to `[0, maxScroll]`.

### Example
```js
// heights=[50,50,50,50,50] (total=250), viewport=100, maxScroll=150
computeScrollToIndex([50, 50, 50, 50, 50], 0, 100, 2, "center"); // item 2 is [100,150) -> floor(100 - 25) = 75
computeScrollToIndex([50, 50, 50, 50, 50], 40, 100, 1, "nearest"); // item 1 [50,100) fully in [40,140) -> 40
```""",
                    "prompt_markdown_zh": """### 题目要求
在搜索跳转或键盘上下选择列表项时，虚拟列表需要精确计算目标 `scrollTop`。实现 `computeScrollToIndex(heights, currentScrollTop, viewportHeight, targetIndex, align)`：
- 令 `totalHeight = sum(heights)`、`maxScroll = Math.max(0, totalHeight - viewportHeight)`、`current = Math.max(0, Math.min(currentScrollTop, maxScroll))`，目标项区间 `[itemTop, itemBottom)`，`itemHeight = heights[targetIndex]`。
- 按 `align` 模式计算原始目标位置 `rawScrollTop`：
  - `"start"`：`itemTop`（顶部对齐视口顶部）。
  - `"end"`：`itemBottom - viewportHeight`（底部对齐视口底部）。
  - `"center"`：`Math.floor(itemTop - (viewportHeight - itemHeight) / 2)`（垂直居中，向下取整）。
  - `"nearest"`（最小滚动）：
    1. 若目标项已完全位于当前视口内（`itemTop >= current && itemBottom <= current + viewportHeight`），保持 `current` 不变；
    2. 否则若 `itemTop < current`，对齐顶部（`itemTop`）；
    3. 否则对齐底部（`itemBottom - viewportHeight`）。
- 最终返回钳制在 `[0, maxScroll]` 内的整数滚动偏移量。""",
                    "glossary_en": {
                        "nearest alignment": "Scrolls the minimum distance necessary to bring an off-screen item fully into view, doing nothing if already visible.",
                        "maxScroll": "Upper bound `Math.max(0, totalHeight - viewportHeight)` beyond which a scroll container cannot scroll.",
                    },
                    "glossary_zh": {
                        "最近对齐 (nearest)": "仅在目标项超出视口时滚动最小距离使其完整可见，已在视口内则不动。",
                        "最大滚动量 (maxScroll)": "容器允许滚动的像素上限 `Math.max(0, totalHeight - viewportHeight)`。",
                    },
                    "reading_traps": [
                        "Always clamp the final result to `[0, maxScroll]` (for example, `'end'` on index 0 could otherwise go negative)",
                        "Use `Math.floor(...)` for `'center'` alignment so odd pixel differences return an exact integer",
                        "Clamp `currentScrollTop` before evaluating `'nearest'` visibility checks",
                    ],
                    "entry_function": {
                        "javascript": "computeScrollToIndex",
                        "typescript": "computeScrollToIndex",
                    },
                    "starter_code": {
                        "javascript": """function computeScrollToIndex(heights, currentScrollTop, viewportHeight, targetIndex, align) {
  // Return integer scrollTop clamped to [0, maxScroll]
  return 0;
}
""",
                        "typescript": """type ScrollAlign = "start" | "center" | "end" | "nearest";

function computeScrollToIndex(
  heights: number[],
  currentScrollTop: number,
  viewportHeight: number,
  targetIndex: number,
  align: ScrollAlign,
): number {
  return 0;
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function computeScrollToIndex(heights, currentScrollTop, viewportHeight, targetIndex, align) {
  let totalHeight = 0;
  let itemTop = 0;
  for (let i = 0; i < heights.length; i++) {
    if (i < targetIndex) itemTop += heights[i];
    totalHeight += heights[i];
  }
  const itemHeight = heights[targetIndex];
  const itemBottom = itemTop + itemHeight;
  const maxScroll = Math.max(0, totalHeight - viewportHeight);
  const current = Math.max(0, Math.min(currentScrollTop, maxScroll));

  let raw = current;
  if (align === "start") {
    raw = itemTop;
  } else if (align === "end") {
    raw = itemBottom - viewportHeight;
  } else if (align === "center") {
    raw = Math.floor(itemTop - (viewportHeight - itemHeight) / 2);
  } else if (align === "nearest") {
    if (itemTop >= current && itemBottom <= current + viewportHeight) {
      raw = current;
    } else if (itemTop < current) {
      raw = itemTop;
    } else {
      raw = itemBottom - viewportHeight;
    }
  }

  return Math.max(0, Math.min(maxScroll, raw));
}
""",
                        "typescript": """type ScrollAlign = "start" | "center" | "end" | "nearest";

function computeScrollToIndex(
  heights: number[],
  currentScrollTop: number,
  viewportHeight: number,
  targetIndex: number,
  align: ScrollAlign,
): number {
  let totalHeight = 0;
  let itemTop = 0;
  for (let i = 0; i < heights.length; i++) {
    if (i < targetIndex) itemTop += heights[i];
    totalHeight += heights[i];
  }
  const itemHeight = heights[targetIndex];
  const itemBottom = itemTop + itemHeight;
  const maxScroll = Math.max(0, totalHeight - viewportHeight);
  const current = Math.max(0, Math.min(currentScrollTop, maxScroll));

  let raw = current;
  if (align === "start") {
    raw = itemTop;
  } else if (align === "end") {
    raw = itemBottom - viewportHeight;
  } else if (align === "center") {
    raw = Math.floor(itemTop - (viewportHeight - itemHeight) / 2);
  } else if (align === "nearest") {
    if (itemTop >= current && itemBottom <= current + viewportHeight) {
      raw = current;
    } else if (itemTop < current) {
      raw = itemTop;
    } else {
      raw = itemBottom - viewportHeight;
    }
  }

  return Math.max(0, Math.min(maxScroll, raw));
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "center_alignment_and_clamping",
                            "args": [[50, 50, 50, 50, 50], 0, 100, 2, "center"],
                            "expected": 75,
                        },
                        {
                            "name": "nearest_already_visible_does_not_scroll",
                            "args": [[50, 50, 50, 50, 50], 40, 100, 1, "nearest"],
                            "expected": 40,
                        },
                        {
                            "name": "nearest_scrolls_down_to_end_when_below_viewport",
                            "args": [[50, 60, 70, 80, 90], 20, 100, 3, "nearest"],
                            "expected": 160,
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "center_odd_pixel_floor_and_end_clamp_zero",
                            "args": [[40, 35, 40, 40, 40], 0, 100, 1, "center"],
                            "expected": 7,
                        },
                        {
                            "name": "nearest_scrolls_up_to_start_when_above_viewport",
                            "args": [[30, 50, 70, 60, 90], 150, 100, 1, "nearest"],
                            "expected": 30,
                        },
                        {
                            "name": "start_on_last_item_clamps_to_max_scroll",
                            "args": [[40, 40, 40, 40], 0, 100, 3, "start"],
                            "expected": 60,
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(1)"},
                    "hint_ladder": [
                        "Accumulate `itemTop` (sum of heights before `targetIndex`) and `totalHeight` in a single pass.",
                        "Compute `maxScroll = Math.max(0, totalHeight - viewportHeight)` and clamp `currentScrollTop` first.",
                        "Branch on `align` (`start`, `end`, `center`, `nearest`) and clamp the resulting integer to `[0, maxScroll]`.",
                    ],
                    "hint_ladder_zh": [
                        "一次遍历即可同时算出 `itemTop` 与 `totalHeight`，并求出 `maxScroll`。",
                        "先对 `currentScrollTop` 做范围钳制，再按四种 `align` 分支计算原始目标位置。",
                        "最后统一将结果钳制在 `[0, maxScroll]` 内，`center` 分支使用 `Math.floor` 保证整数结果。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Dynamic Row Height Updates & Scroll Anchoring",
                    "title_zh": "Part 3：动态行高更新与滚动锚点防跳动补偿",
                    "prompt_markdown_en": """### Problem Statement
When a row above the current viewport changes height asynchronously (e.g., an image finishes loading or a collapsible card expands), keeping `scrollTop` unchanged causes visible content to jump abruptly. Implement `applyHeightUpdatesWithAnchoring(initialHeights, initialScrollTop, viewportHeight, updates)`:
- `initialHeights`: array of positive integer row heights (do not mutate caller's input).
- `initialScrollTop`: non-negative integer initial scroll position (clamp to initial `[0, maxScroll]` before applying updates).
- `viewportHeight`: positive integer viewport height.
- `updates`: sequential array of `{ index: number, newHeight: number }`.
- **Scroll Anchoring Rule for Each Update**:
  1. Compute current offsets and locate the **anchor item** (`anchorIndex`):
     - If `heights.length === 0`, skip updates.
     - Find the **smallest index `i`** whose bottom edge is strictly below `scrollTop`: `offset[i] + heights[i] > scrollTop`.
  2. Let `delta = newHeight - heights[index]`, then apply `heights[index] = newHeight` and recompute `totalHeight`.
  3. **Compensation**:
     - If `scrollTop > 0` AND `index < anchorIndex`: the resized item lies strictly **above** the anchor item -> shift `scrollTop += delta` so the anchor stays locked at the exact same viewport pixel!
     - If `scrollTop === 0` (user is pinned at top) OR `index >= anchorIndex` (anchor item itself or below it): do **NOT** shift `scrollTop`.
  4. Clamp `scrollTop` to `[0, Math.max(0, totalHeight - viewportHeight)]`.
- After all updates complete, recompute the final `anchorIndex` (smallest `i` with `offset[i] + heights[i] > scrollTop`, or `0` if empty) and return `{ scrollTop, totalHeight, heights, anchorIndex }`.

### Example
```js
// heights=[50,50,50,50,50], scrollTop=120 -> anchorIndex=2 (spans [100,150))
// Update index 0 to 90 (+40): 0 < 2 -> scrollTop becomes 160 (item 2 now starts at 140, still 20px into viewport!)
applyHeightUpdatesWithAnchoring([50, 50, 50, 50, 50], 120, 100, [{ index: 0, newHeight: 90 }]);
// -> { scrollTop: 160, totalHeight: 290, heights: [90, 50, 50, 50, 50], anchorIndex: 2 }
```""",
                    "prompt_markdown_zh": """### 题目要求
当视口上方的某一行高度因图片加载或卡片展开而异步改变时，若不调整 `scrollTop`，用户正在阅读的内容会发生明显跳动。实现 `applyHeightUpdatesWithAnchoring(initialHeights, initialScrollTop, viewportHeight, updates)`：
- `initialHeights`：初始正整数行高数组（请勿原地修改入参）。
- `initialScrollTop`：初始滚动位置（开始前先钳制到初始 `[0, maxScroll]`）。
- `viewportHeight`：正整数视口高度；`updates`：按顺序发生的高度变更列表 `{ index, newHeight }`。
- **每条更新的锚点补偿规则**：
  1. 计算当前各行偏移并找到**锚点项 `anchorIndex`**：满足 `offset[i] + heights[i] > scrollTop` 的最小索引 `i`。
  2. 计算 `delta = newHeight - heights[index]`，更新 `heights[index] = newHeight` 与 `totalHeight`。
  3. **补偿判定**：
     - 当 `scrollTop > 0` 且 `index < anchorIndex` 时，说明高度变化发生在锚点项严格上方，调整 `scrollTop += delta` 以锁住锚点相对视口的位置；
     - 当 `scrollTop === 0`（用户停留在列表顶部）或 `index >= anchorIndex`（锚点本身或下方）时，不补偿 `scrollTop`。
  4. 每次更新后将 `scrollTop` 钳制到 `[0, Math.max(0, totalHeight - viewportHeight)]`。
- 全部更新结束后，重新计算最终 `anchorIndex`（空列表为 `0`），返回 `{ scrollTop, totalHeight, heights, anchorIndex }`。""",
                    "glossary_en": {
                        "scroll anchor": "The top-most visible item used as a visual reference point to keep content stationary when upstream items resize.",
                        "scroll compensation": "Adjusting `scrollTop` by `newHeight - oldHeight` when an item strictly above the anchor resizes.",
                    },
                    "glossary_zh": {
                        "滚动锚点 (Scroll Anchor)": "当前视口顶部首个可见项，用作上游高度变动时锁定视觉位置的参照物。",
                        "滚动补偿 (Scroll Compensation)": "当锚点上方元素增高或变矮时，将 `scrollTop` 同向平移高度差以消除跳动。",
                    },
                    "reading_traps": [
                        "When `scrollTop === 0`, stay pinned at 0 even if item 0 grows",
                        "Resizing the anchor item itself (`index === anchorIndex`) does NOT shift `scrollTop` because its top edge did not move",
                        "Clamp `scrollTop` to the updated `[0, maxScroll]` after every single resize event",
                    ],
                    "entry_function": {
                        "javascript": "applyHeightUpdatesWithAnchoring",
                        "typescript": "applyHeightUpdatesWithAnchoring",
                    },
                    "starter_code": {
                        "javascript": """function applyHeightUpdatesWithAnchoring(initialHeights, initialScrollTop, viewportHeight, updates) {
  // Return { scrollTop, totalHeight, heights, anchorIndex }
  return { scrollTop: 0, totalHeight: 0, heights: [], anchorIndex: 0 };
}
""",
                        "typescript": """interface HeightUpdate {
  index: number;
  newHeight: number;
}

interface AnchorResult {
  scrollTop: number;
  totalHeight: number;
  heights: number[];
  anchorIndex: number;
}

function applyHeightUpdatesWithAnchoring(
  initialHeights: number[],
  initialScrollTop: number,
  viewportHeight: number,
  updates: HeightUpdate[],
): AnchorResult {
  return { scrollTop: 0, totalHeight: 0, heights: [], anchorIndex: 0 };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function applyHeightUpdatesWithAnchoring(initialHeights, initialScrollTop, viewportHeight, updates) {
  const heights = initialHeights.slice();
  const n = heights.length;
  if (n === 0) {
    return { scrollTop: 0, totalHeight: 0, heights: [], anchorIndex: 0 };
  }

  let totalHeight = 0;
  for (let i = 0; i < n; i++) totalHeight += heights[i];

  const clampScroll = (s, tot) => Math.max(0, Math.min(s, Math.max(0, tot - viewportHeight)));
  const findAnchor = (s) => {
    let acc = 0;
    for (let i = 0; i < n; i++) {
      acc += heights[i];
      if (acc > s) return i;
    }
    return n - 1;
  };

  let scrollTop = clampScroll(initialScrollTop, totalHeight);

  for (const upd of updates || []) {
    const anchor = findAnchor(scrollTop);
    const delta = upd.newHeight - heights[upd.index];
    heights[upd.index] = upd.newHeight;
    totalHeight += delta;
    if (scrollTop > 0 && upd.index < anchor) {
      scrollTop += delta;
    }
    scrollTop = clampScroll(scrollTop, totalHeight);
  }

  return {
    scrollTop,
    totalHeight,
    heights,
    anchorIndex: findAnchor(scrollTop),
  };
}
""",
                        "typescript": """interface HeightUpdate {
  index: number;
  newHeight: number;
}

interface AnchorResult {
  scrollTop: number;
  totalHeight: number;
  heights: number[];
  anchorIndex: number;
}

function applyHeightUpdatesWithAnchoring(
  initialHeights: number[],
  initialScrollTop: number,
  viewportHeight: number,
  updates: HeightUpdate[],
): AnchorResult {
  const heights = initialHeights.slice();
  const n = heights.length;
  if (n === 0) {
    return { scrollTop: 0, totalHeight: 0, heights: [], anchorIndex: 0 };
  }

  let totalHeight = 0;
  for (let i = 0; i < n; i++) totalHeight += heights[i];

  const clampScroll = (s: number, tot: number): number =>
    Math.max(0, Math.min(s, Math.max(0, tot - viewportHeight)));

  const findAnchor = (s: number): number => {
    let acc = 0;
    for (let i = 0; i < n; i++) {
      acc += heights[i];
      if (acc > s) return i;
    }
    return n - 1;
  };

  let scrollTop = clampScroll(initialScrollTop, totalHeight);

  for (const upd of updates || []) {
    const anchor = findAnchor(scrollTop);
    const delta = upd.newHeight - heights[upd.index];
    heights[upd.index] = upd.newHeight;
    totalHeight += delta;
    if (scrollTop > 0 && upd.index < anchor) {
      scrollTop += delta;
    }
    scrollTop = clampScroll(scrollTop, totalHeight);
  }

  return {
    scrollTop,
    totalHeight,
    heights,
    anchorIndex: findAnchor(scrollTop),
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "above_anchor_growth_and_shrink_keep_anchor_locked",
                            "args": [
                                [50, 50, 50, 50, 50],
                                120,
                                100,
                                [
                                    {"index": 0, "newHeight": 90},
                                    {"index": 3, "newHeight": 120},
                                    {"index": 1, "newHeight": 20},
                                ],
                            ],
                            "expected": {
                                "scrollTop": 130,
                                "totalHeight": 330,
                                "heights": [90, 20, 50, 120, 50],
                                "anchorIndex": 2,
                            },
                        },
                        {
                            "name": "scroll_top_zero_stays_pinned_at_top",
                            "args": [
                                [40, 40, 40, 40],
                                0,
                                100,
                                [{"index": 0, "newHeight": 120}],
                            ],
                            "expected": {
                                "scrollTop": 0,
                                "totalHeight": 240,
                                "heights": [120, 40, 40, 40],
                                "anchorIndex": 0,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "resizing_anchor_item_itself_does_not_shift_scroll",
                            "args": [
                                [50, 50, 50, 50],
                                60,
                                100,
                                [{"index": 1, "newHeight": 120}],
                            ],
                            "expected": {
                                "scrollTop": 60,
                                "totalHeight": 270,
                                "heights": [50, 120, 50, 50],
                                "anchorIndex": 1,
                            },
                        },
                        {
                            "name": "shrink_clamps_scroll_to_new_max_scroll",
                            "args": [
                                [50, 50, 100, 100],
                                200,
                                100,
                                [{"index": 3, "newHeight": 20}],
                            ],
                            "expected": {
                                "scrollTop": 120,
                                "totalHeight": 220,
                                "heights": [50, 50, 100, 20],
                                "anchorIndex": 2,
                            },
                        },
                        {
                            "name": "shrink_above_anchor_clamps_to_zero_without_negative",
                            "args": [
                                [100, 40, 40, 40],
                                105,
                                80,
                                [{"index": 0, "newHeight": 10}, {"index": 1, "newHeight": 80}],
                            ],
                            "expected": {
                                "scrollTop": 15,
                                "totalHeight": 170,
                                "heights": [10, 80, 40, 40],
                                "anchorIndex": 1,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(U * N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Clone `initialHeights` so you don't mutate the caller's array, and clamp `initialScrollTop` before the loop.",
                        "Before applying each update, scan cumulative heights to find the first `anchor` where `cumulativeHeight > scrollTop`.",
                        "Only add `delta` to `scrollTop` when `scrollTop > 0 && upd.index < anchor`, then clamp `scrollTop` to `[0, maxScroll]`.",
                    ],
                    "hint_ladder_zh": [
                        "先拷贝 `initialHeights` 避免修改入参，并在循环前钳制初始 `scrollTop`。",
                        "每次更新前先找当前锚点索引 `anchor`（首个累加高度严格大于 `scrollTop` 的项）。",
                        "仅当 `scrollTop > 0 && upd.index < anchor` 时执行 `scrollTop += delta`，随后立刻钳制到新 `[0, maxScroll]`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 4 (Mid): Rich Editor Command History, Undo/Redo & Coalescing
    # =========================================================================
    {
        "slug": "frontend-undo-history-mid",
        "title": "Rich Editor Command History, Undo/Redo & Coalescing",
        "domain": "frontend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Rich Editor Command History, Undo/Redo & Coalescing",
            "title_zh": "富文本指令历史栈、撤销重做与事务合并",
            "domain": "frontend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a rich-text editor history manager supporting bounded undo/redo stacks, time-window keystroke coalescing, and atomic transactions with named checkpoints.",
            "summary_zh": "实现富文本编辑器的历史栈管理器，支持有界撤销/重做栈、时间窗口内的连续输入合并（Coalescing），以及原子事务提交/回滚与命名检查点恢复。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Command Pattern vs Immutable Snapshots & Memory Bounding",
                    "topic_zh": "命令模式与不可变快照权衡及历史栈内存治理",
                    "prompt_en": "Compare storing full immutable document snapshots (e.g., via structural sharing / Immer) versus storing forward + inverse Command deltas for Undo/Redo in a rich document editor. How do you cap memory growth during hours-long editing sessions?",
                    "prompt_zh": "在富文本编辑器实现撤销/重做时，对比保存不可变文档快照（配合结构共享/Immer）与保存正向+逆向 Command 增量指令的优劣。长会话编辑下如何控制历史栈的内存上限？",
                    "key_points": [
                        "Immutable snapshots are simpler to implement and immune to inverse-drift bugs, especially with structural sharing (persistent trees / Immer patches)",
                        "Command pattern uses O(delta) memory for large documents but requires exact reversible operations (saving deleted text/marks)",
                        "Bound history depth (`maxHistory`) or total byte budget by dropping oldest entries (ring buffer / deque)",
                        "Avoid retaining detached DOM nodes or large image blobs directly inside command closures",
                    ],
                    "follow_ups": [
                        "What happens if an editor plugin mutates document state outside the Command pipeline?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Typing Coalescing & Collaborative Undo Nuances",
                    "topic_zh": "连续打字合并与多人协同编辑的撤销难题",
                    "prompt_en": "Why is per-keystroke undo unusable in practice, and what heuristics decide when to break a coalesced typing group? Separately, why does pressing Ctrl+Z in a multiplayer editor (CRDT/OT) behave fundamentally differently from single-user undo?",
                    "prompt_zh": "为什么按单字符粒度撤销在体验上不可用，常见富文本编辑器会依据哪些边界拆合并组？此外，在 Google Docs / Figma 这类多人协同编辑器中，为什么按 Ctrl+Z 不能简单回退全局文档状态？",
                    "key_points": [
                        "Coalescing merges adjacent insertions within a time threshold (~300–1000ms) and breaks on cursor jumps, deletions, formatting changes, or undo/redo boundaries",
                        "In collaborative editing, Ctrl+Z must undo only the local user's own operations without erasing concurrent remote teammates' edits",
                        "OT transforms the inverse local op against intervening remote ops; CRDTs (e.g., Yjs UndoManager) track local item IDs and tombstone/restore selectively",
                    ],
                    "follow_ups": [
                        "How should IME composition (`compositionstart` / `compositionend` for CJK input) interact with undo coalescing?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Bounded Undo/Redo Command Stack",
                    "title_zh": "Part 1：有界撤销/重做指令栈",
                    "prompt_markdown_en": """### Background
A text editor records every edit as a reversible command so users can step backward (`undo`) and forward (`redo`) safely within a bounded memory budget.

### Problem Statement
Implement `simulateUndoHistory(initialText, ops, maxHistory)`:
- Start with `doc = initialText`, an empty `undoStack`, and an empty `redoStack`.
- Process each operation in `ops` sequentially:
  - `{ type: "insert", pos: number, text: string }`: insert `text` at index `pos` (`0 <= pos <= doc.length`). If `text === ""`, ignore completely (no-op; does NOT push history or clear `redoStack`).
  - `{ type: "delete", pos: number, length: number }`: delete `length` characters starting at `pos` (`0 <= pos`, `pos + length <= doc.length`). If `length === 0`, ignore completely (no-op).
  - `{ type: "undo" }`: if `undoStack` is non-empty, pop the latest command, revert its effect on `doc`, and push it onto `redoStack`. Otherwise no-op.
  - `{ type: "redo" }`: if `redoStack` is non-empty, pop the latest command, re-apply it to `doc`, and push it onto `undoStack`. Otherwise no-op.
- **Stack Rules**:
  - Every non-empty `insert` or `delete` pushes a command onto `undoStack` and **clears `redoStack`**.
  - Whenever `undoStack.length > maxHistory` (`maxHistory >= 1`), evict the **oldest** entry (index `0`).
- Return `{ text, undoDepth, redoDepth }`.

### Example
```js
simulateUndoHistory("hello", [
  { type: "insert", pos: 5, text: " world" },
  { type: "delete", pos: 0, length: 6 },
  { type: "undo" },
  { type: "insert", pos: 11, text: "!" },
], 10);
// -> { text: "hello world!", undoDepth: 2, redoDepth: 0 }
```""",
                    "prompt_markdown_zh": """### 业务背景
文本编辑器通过可逆命令栈支持撤销（`undo`）与重做（`redo`），并通过最大容量限制防止历史记录无限占用内存。

### 题目要求
实现 `simulateUndoHistory(initialText, ops, maxHistory)`：
- 初始文档为 `initialText`，`undoStack` 与 `redoStack` 均为空。
- 按顺序模拟 `ops` 中的每条指令：
  - `{ type: "insert", pos, text }`：在下标 `pos` 处插入 `text`。若 `text === ""` 则视为无效空操作（不入栈，也**不清空** `redoStack`）。
  - `{ type: "delete", pos, length }`：从 `pos` 起删除 `length` 个字符（需记录被删子串以便撤销恢复）。若 `length === 0` 则视为无效空操作。
  - `{ type: "undo" }`：若 `undoStack` 非空，弹出栈顶命令、逆向还原 `doc` 并压入 `redoStack`；否则忽略。
  - `{ type: "redo" }`：若 `redoStack` 非空，弹出栈顶命令、重新应用到 `doc` 并压入 `undoStack`；否则忽略。
- **容量与清空规则**：
  - 每次有效的 `insert` / `delete` 均会压入 `undoStack` 并**立即清空 `redoStack`**。
  - 若压栈后 `undoStack.length > maxHistory`（`maxHistory >= 1`），丢弃**最早**的历史项（下标 `0`）。
- 返回 `{ text, undoDepth, redoDepth }`。""",
                    "glossary_en": {
                        "redo invalidation": "Clearing the redo stack as soon as a new mutating edit branches history after an undo.",
                        "command inverse": "Metadata (such as the deleted substring) saved when executing a command so it can be cleanly undone.",
                    },
                    "glossary_zh": {
                        "重做分支清空 (Redo Invalidation)": "撤销后一旦执行新编辑，原未来分支失效并立即清空 `redoStack`。",
                        "逆向元数据": "执行删除命令时保存的被删文本内容，供撤销时原位恢复。",
                    },
                    "reading_traps": [
                        "Empty edits (`insert` with `''` or `delete` with `length === 0`) are complete no-ops and must NOT clear `redoStack`",
                        "Store the deleted substring before mutating `doc` so `delete` can be reversed accurately",
                        "Evict the oldest entry (front of stack) when `undoStack.length > maxHistory`",
                    ],
                    "entry_function": {
                        "javascript": "simulateUndoHistory",
                        "typescript": "simulateUndoHistory",
                    },
                    "starter_code": {
                        "javascript": """function simulateUndoHistory(initialText, ops, maxHistory) {
  // Return { text, undoDepth, redoDepth }
  return { text: initialText, undoDepth: 0, redoDepth: 0 };
}
""",
                        "typescript": """type HistoryOp =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; length: number }
  | { type: "undo" }
  | { type: "redo" };

interface HistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
}

function simulateUndoHistory(
  initialText: string,
  ops: HistoryOp[],
  maxHistory: number,
): HistorySnapshot {
  return { text: initialText, undoDepth: 0, redoDepth: 0 };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateUndoHistory(initialText, ops, maxHistory) {
  let doc = initialText;
  const undoStack = [];
  const redoStack = [];

  const applyCmd = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    }
  };

  const revertCmd = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    }
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const cmd = { type: "insert", pos: op.pos, text: op.text };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      redoStack.length = 0;
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      redoStack.length = 0;
    } else if (op.type === "undo") {
      if (undoStack.length === 0) continue;
      const cmd = undoStack.pop();
      revertCmd(cmd);
      redoStack.push(cmd);
    } else if (op.type === "redo") {
      if (redoStack.length === 0) continue;
      const cmd = redoStack.pop();
      applyCmd(cmd);
      undoStack.push(cmd);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
  };
}
""",
                        "typescript": """type HistoryOp =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; length: number }
  | { type: "undo" }
  | { type: "redo" };

interface HistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
}

type StoredCmd =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; deleted: string };

function simulateUndoHistory(
  initialText: string,
  ops: HistoryOp[],
  maxHistory: number,
): HistorySnapshot {
  let doc = initialText;
  const undoStack: StoredCmd[] = [];
  const redoStack: StoredCmd[] = [];

  const applyCmd = (cmd: StoredCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    }
  };

  const revertCmd = (cmd: StoredCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    }
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const cmd: StoredCmd = { type: "insert", pos: op.pos, text: op.text };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      redoStack.length = 0;
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd: StoredCmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      redoStack.length = 0;
    } else if (op.type === "undo") {
      if (undoStack.length === 0) continue;
      const cmd = undoStack.pop()!;
      revertCmd(cmd);
      redoStack.push(cmd);
    } else if (op.type === "redo") {
      if (redoStack.length === 0) continue;
      const cmd = redoStack.pop()!;
      applyCmd(cmd);
      undoStack.push(cmd);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "insert_delete_undo_redo_and_clear_redo",
                            "args": [
                                "hello",
                                [
                                    {"type": "insert", "pos": 5, "text": " world"},
                                    {"type": "delete", "pos": 0, "length": 6},
                                    {"type": "undo"},
                                    {"type": "redo"},
                                    {"type": "undo"},
                                    {"type": "insert", "pos": 11, "text": "!"},
                                ],
                                10,
                            ],
                            "expected": {"text": "hello world!", "undoDepth": 2, "redoDepth": 0},
                        },
                        {
                            "name": "bounded_max_history_evicts_oldest",
                            "args": [
                                "",
                                [
                                    {"type": "insert", "pos": 0, "text": "a"},
                                    {"type": "insert", "pos": 1, "text": "b"},
                                    {"type": "insert", "pos": 2, "text": "c"},
                                    {"type": "undo"},
                                    {"type": "undo"},
                                    {"type": "undo"},
                                ],
                                2,
                            ],
                            "expected": {"text": "a", "undoDepth": 0, "redoDepth": 2},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_stacks_and_empty_edits_preserve_redo",
                            "args": [
                                "ab",
                                [
                                    {"type": "undo"},
                                    {"type": "redo"},
                                    {"type": "insert", "pos": 2, "text": "c"},
                                    {"type": "undo"},
                                    {"type": "insert", "pos": 0, "text": ""},
                                    {"type": "delete", "pos": 0, "length": 0},
                                    {"type": "redo"},
                                ],
                                5,
                            ],
                            "expected": {"text": "abc", "undoDepth": 1, "redoDepth": 0},
                        },
                        {
                            "name": "delete_middle_then_undo_restores_exact_substring",
                            "args": [
                                "abcdef",
                                [
                                    {"type": "delete", "pos": 2, "length": 3},
                                    {"type": "undo"},
                                ],
                                5,
                            ],
                            "expected": {"text": "abcdef", "undoDepth": 0, "redoDepth": 1},
                        },
                        {
                            "name": "max_history_one_keeps_only_latest_edit",
                            "args": [
                                "x",
                                [
                                    {"type": "insert", "pos": 1, "text": "y"},
                                    {"type": "insert", "pos": 2, "text": "z"},
                                    {"type": "undo"},
                                    {"type": "undo"},
                                ],
                                1,
                            ],
                            "expected": {"text": "xy", "undoDepth": 0, "redoDepth": 1},
                        },
                    ],
                    "expected_complexity": {"time": "O(O * L)", "space": "O(H * L)"},
                    "hint_ladder": [
                        "For `delete`, capture `deleted = doc.slice(op.pos, op.pos + op.length)` before slicing it out so `undo` can re-insert it.",
                        "Write symmetric `applyCmd` and `revertCmd` helpers so `undo` and `redo` share the exact same command representation.",
                        "Ignore empty `insert`/`delete` operations before touching `redoStack` or `undoStack`.",
                    ],
                    "hint_ladder_zh": [
                        "执行 `delete` 前先截取保存被删子串 `deleted`，以便 `undo` 时在原 `pos` 处恢复。",
                        "封装对称的 `applyCmd` 和 `revertCmd` 函数，让 `undo` 和 `redo` 复用同一命令对象结构。",
                        "遇到空文本插入或 0 长度删除直接 `continue`，不要清空 `redoStack`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Time-Window Typing Coalescing",
                    "title_zh": "Part 2：时间窗口内的连续输入合并（Coalescing）",
                    "prompt_markdown_en": """### Problem Statement
Pressing Ctrl+Z after typing `"hello"` should undo the whole burst instead of one character at a time. Implement `simulateCoalescedHistory(initialText, ops, coalesceMs, maxHistory)`:
- Each mutating operation now includes an integer timestamp `ts` (non-decreasing across `ops`):
  - `{ type: "insert", pos: number, text: string, ts: number }`
  - `{ type: "delete", pos: number, length: number, ts: number }`
  - `{ type: "undo" }`
  - `{ type: "redo" }`
- **Insert Coalescing Rule**:
  - When a non-empty `insert(pos, text, ts)` arrives, **merge** it into the top entry `prev` of `undoStack` iff ALL four conditions hold:
    1. `undoStack` is non-empty and `prev.type === "insert"`.
    2. The coalescing group is still **open** (`canCoalesce === true`). Any `undo`, `redo`, or `delete` immediately sets `canCoalesce = false` (closing the current typing group).
    3. **Adjacent cursor position**: `pos === prev.pos + prev.text.length`.
    4. **Within time window**: `ts - prev.lastTs <= coalesceMs` (where `prev.lastTs` is the timestamp of the **most recent** keystroke merged into `prev`).
  - When coalesced: update `prev.text += text`, `prev.lastTs = ts`, keep `canCoalesce = true`, and clear `redoStack` (note: `undoStack.length` does **not** increase and nothing is evicted!).
  - Otherwise, push a new `insert` entry `{ type: "insert", pos, text, lastTs: ts }`, set `canCoalesce = true`, enforce `maxHistory`, and clear `redoStack`.
- Non-empty `delete` always pushes a new entry, sets `canCoalesce = false`, enforces `maxHistory`, and clears `redoStack`.
- Empty edits (`text === ""` or `length === 0`) are ignored completely (do not alter `canCoalesce`, `undoStack`, or `redoStack`).
- Return `{ text, undoDepth, redoDepth }`.

### Example
```js
// With coalesceMs=500: "h"@100, "i"@300, "!"@800 all coalesce into ONE entry (300-100<=500, 800-300<=500),
// while "?"@1400 starts a SECOND entry (1400-800 > 500).
```""",
                    "prompt_markdown_zh": """### 题目要求
用户快速输入 `"hello"` 后按下撤销，应一次性撤销整段连续输入而非逐字撤销。实现 `simulateCoalescedHistory(initialText, ops, coalesceMs, maxHistory)`：
- 编辑操作携带单调非递减的整数时间戳 `ts`（`insert` / `delete` / `undo` / `redo`）。
- **连续插入合并（Coalescing）条件**：当非空 `insert(pos, text, ts)` 到达时，若同时满足以下全部 4 条，则将其**合并**进 `undoStack` 栈顶记录 `prev`：
  1. `undoStack` 非空且 `prev.type === "insert"`；
  2. 当前合并组处于**打开状态**（`canCoalesce === true`；任意 `undo`、`redo` 或 `delete` 均会立即将 `canCoalesce` 置为 `false` 断开合并组）；
  3. **光标紧邻**：`pos === prev.pos + prev.text.length`；
  4. **时间窗口内**：`ts - prev.lastTs <= coalesceMs`（`prev.lastTs` 为上一次合入 `prev` 的字符时间戳）。
- 合并成功时：更新 `prev.text += text`、`prev.lastTs = ts`、清空 `redoStack`（不增加栈深，不触发 `maxHistory` 淘汰）。
- 否则压入新的 `insert` 命令，置 `canCoalesce = true`，执行 `maxHistory` 淘汰并清空 `redoStack`。
- 非空 `delete` 始终新建命令并置 `canCoalesce = false`；空编辑完全忽略。
- 返回 `{ text, undoDepth, redoDepth }`。""",
                    "glossary_en": {
                        "typing coalescing": "Merging consecutive adjacent character insertions typed within a short idle threshold into a single undoable step.",
                        "sliding timestamp (`lastTs`)": "Comparing each keystroke against the previous merged keystroke's timestamp rather than the first keystroke of the burst.",
                    },
                    "glossary_zh": {
                        "输入合并 (Coalescing)": "将短时间间隔内连续相邻的字符插入合并为单条可撤销历史记录。",
                        "滑动时间戳 (`lastTs`)": "每次按键与上一次合入时间戳比较，而非与整段输入的起始时间比较。",
                    },
                    "reading_traps": [
                        "Update `prev.lastTs = ts` on every coalesced insert so continuous typing chains within `coalesceMs`",
                        "Any `undo` or `redo` closes the active coalescing group (`canCoalesce = false`), so typing after redo starts a new history step",
                        "Boundary `ts - prev.lastTs === coalesceMs` IS inclusive and MUST coalesce",
                    ],
                    "entry_function": {
                        "javascript": "simulateCoalescedHistory",
                        "typescript": "simulateCoalescedHistory",
                    },
                    "starter_code": {
                        "javascript": """function simulateCoalescedHistory(initialText, ops, coalesceMs, maxHistory) {
  // Return { text, undoDepth, redoDepth }
  return { text: initialText, undoDepth: 0, redoDepth: 0 };
}
""",
                        "typescript": """type TimedHistoryOp =
  | { type: "insert"; pos: number; text: string; ts: number }
  | { type: "delete"; pos: number; length: number; ts: number }
  | { type: "undo" }
  | { type: "redo" };

interface HistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
}

function simulateCoalescedHistory(
  initialText: string,
  ops: TimedHistoryOp[],
  coalesceMs: number,
  maxHistory: number,
): HistorySnapshot {
  return { text: initialText, undoDepth: 0, redoDepth: 0 };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateCoalescedHistory(initialText, ops, coalesceMs, maxHistory) {
  let doc = initialText;
  const undoStack = [];
  const redoStack = [];
  let canCoalesce = false;

  const applyCmd = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    }
  };

  const revertCmd = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    }
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const prev = undoStack.length > 0 ? undoStack[undoStack.length - 1] : null;
      doc = doc.slice(0, op.pos) + op.text + doc.slice(op.pos);
      if (
        canCoalesce &&
        prev &&
        prev.type === "insert" &&
        op.pos === prev.pos + prev.text.length &&
        op.ts - prev.lastTs <= coalesceMs
      ) {
        prev.text += op.text;
        prev.lastTs = op.ts;
      } else {
        undoStack.push({ type: "insert", pos: op.pos, text: op.text, lastTs: op.ts });
        if (undoStack.length > maxHistory) undoStack.shift();
      }
      canCoalesce = true;
      redoStack.length = 0;
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      canCoalesce = false;
      redoStack.length = 0;
    } else if (op.type === "undo") {
      canCoalesce = false;
      if (undoStack.length === 0) continue;
      const cmd = undoStack.pop();
      revertCmd(cmd);
      redoStack.push(cmd);
    } else if (op.type === "redo") {
      canCoalesce = false;
      if (redoStack.length === 0) continue;
      const cmd = redoStack.pop();
      applyCmd(cmd);
      undoStack.push(cmd);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
  };
}
""",
                        "typescript": """type TimedHistoryOp =
  | { type: "insert"; pos: number; text: string; ts: number }
  | { type: "delete"; pos: number; length: number; ts: number }
  | { type: "undo" }
  | { type: "redo" };

interface HistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
}

type TimedCmd =
  | { type: "insert"; pos: number; text: string; lastTs: number }
  | { type: "delete"; pos: number; deleted: string };

function simulateCoalescedHistory(
  initialText: string,
  ops: TimedHistoryOp[],
  coalesceMs: number,
  maxHistory: number,
): HistorySnapshot {
  let doc = initialText;
  const undoStack: TimedCmd[] = [];
  const redoStack: TimedCmd[] = [];
  let canCoalesce = false;

  const applyCmd = (cmd: TimedCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    }
  };

  const revertCmd = (cmd: TimedCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    }
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const prev = undoStack.length > 0 ? undoStack[undoStack.length - 1] : null;
      doc = doc.slice(0, op.pos) + op.text + doc.slice(op.pos);
      if (
        canCoalesce &&
        prev &&
        prev.type === "insert" &&
        op.pos === prev.pos + prev.text.length &&
        op.ts - prev.lastTs <= coalesceMs
      ) {
        prev.text += op.text;
        prev.lastTs = op.ts;
      } else {
        undoStack.push({ type: "insert", pos: op.pos, text: op.text, lastTs: op.ts });
        if (undoStack.length > maxHistory) undoStack.shift();
      }
      canCoalesce = true;
      redoStack.length = 0;
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd: TimedCmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.shift();
      canCoalesce = false;
      redoStack.length = 0;
    } else if (op.type === "undo") {
      canCoalesce = false;
      if (undoStack.length === 0) continue;
      const cmd = undoStack.pop()!;
      revertCmd(cmd);
      redoStack.push(cmd);
    } else if (op.type === "redo") {
      canCoalesce = false;
      if (redoStack.length === 0) continue;
      const cmd = redoStack.pop()!;
      applyCmd(cmd);
      undoStack.push(cmd);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "chained_fast_typing_coalesces_and_pause_splits",
                            "args": [
                                "",
                                [
                                    {"type": "insert", "pos": 0, "text": "h", "ts": 100},
                                    {"type": "insert", "pos": 1, "text": "i", "ts": 300},
                                    {"type": "insert", "pos": 2, "text": "!", "ts": 800},
                                    {"type": "insert", "pos": 3, "text": "?", "ts": 1400},
                                    {"type": "undo"},
                                    {"type": "undo"},
                                ],
                                500,
                                10,
                            ],
                            "expected": {"text": "", "undoDepth": 0, "redoDepth": 2},
                        },
                        {
                            "name": "cursor_jump_and_redo_close_coalescing_group",
                            "args": [
                                "ac",
                                [
                                    {"type": "insert", "pos": 1, "text": "b", "ts": 100},
                                    {"type": "insert", "pos": 0, "text": "x", "ts": 200},
                                    {"type": "undo"},
                                    {"type": "redo"},
                                    {"type": "insert", "pos": 1, "text": "y", "ts": 250},
                                ],
                                500,
                                10,
                            ],
                            "expected": {"text": "xyabc", "undoDepth": 3, "redoDepth": 0},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "coalescing_does_not_trigger_max_history_eviction",
                            "args": [
                                "",
                                [
                                    {"type": "insert", "pos": 0, "text": "A", "ts": 0},
                                    {"type": "insert", "pos": 1, "text": "B", "ts": 1000},
                                    {"type": "insert", "pos": 2, "text": "C", "ts": 1100},
                                    {"type": "insert", "pos": 3, "text": "D", "ts": 1200},
                                    {"type": "undo"},
                                ],
                                500,
                                2,
                            ],
                            "expected": {"text": "A", "undoDepth": 1, "redoDepth": 1},
                        },
                        {
                            "name": "delete_between_inserts_breaks_coalescing",
                            "args": [
                                "hi",
                                [
                                    {"type": "insert", "pos": 2, "text": "!", "ts": 100},
                                    {"type": "delete", "pos": 2, "length": 1, "ts": 120},
                                    {"type": "insert", "pos": 2, "text": "?", "ts": 140},
                                ],
                                500,
                                10,
                            ],
                            "expected": {"text": "hi?", "undoDepth": 3, "redoDepth": 0},
                        },
                        {
                            "name": "zero_coalesce_window_merges_only_same_timestamp",
                            "args": [
                                "",
                                [
                                    {"type": "insert", "pos": 0, "text": "a", "ts": 50},
                                    {"type": "insert", "pos": 1, "text": "b", "ts": 50},
                                    {"type": "insert", "pos": 2, "text": "c", "ts": 51},
                                ],
                                0,
                                10,
                            ],
                            "expected": {"text": "abc", "undoDepth": 2, "redoDepth": 0},
                        },
                    ],
                    "expected_complexity": {"time": "O(O * L)", "space": "O(H * L)"},
                    "hint_ladder": [
                        "Track a boolean `canCoalesce` that flips to `true` after an `insert` and resets to `false` on `delete`, `undo`, or `redo`.",
                        "When checking whether an `insert` coalesces, verify `op.pos === prev.pos + prev.text.length` AND `op.ts - prev.lastTs <= coalesceMs`.",
                        "On merge, mutate `prev.text += op.text` and `prev.lastTs = op.ts` in place without pushing a new stack frame.",
                    ],
                    "hint_ladder_zh": [
                        "维护布尔标志 `canCoalesce`：`insert` 后置为 `true`，`delete`/`undo`/`redo` 时置为 `false`。",
                        "合并判断需同时校验 `op.pos === prev.pos + prev.text.length` 与 `op.ts - prev.lastTs <= coalesceMs`。",
                        "合入时直接原地扩展栈顶的 `text` 并更新 `lastTs`，不新增栈元素也不触发容量淘汰。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Grouped Transactions & Named Checkpoints",
                    "title_zh": "Part 3：原子编辑事务与命名检查点恢复",
                    "prompt_markdown_en": """### Problem Statement
Complex editor actions (e.g., Find & Replace All, Paste + Auto-Format) perform multiple low-level edits that must undo/redo as **one atomic step**, or roll back cleanly if an intermediate step aborts. Users can also save and restore named checkpoints.

Implement `simulateTransactionalHistory(initialText, ops, maxHistory)`:
- Supported operations in `ops`:
  - `{ type: "insert", pos: number, text: string }` / `{ type: "delete", pos: number, length: number }`:
    - Ignore empty edits (`text === ""` or `length === 0`).
    - If **inside** an active transaction (`inTransaction === true`): apply immediately to `doc` and append to the transaction buffer `txBuffer` (do **not** touch `undoStack` or `redoStack` yet).
    - If **outside** a transaction: behave exactly like Part 1 (push single command onto `undoStack`, enforce `maxHistory`, clear `redoStack`).
  - `{ type: "beginTx" }`: start a non-nested transaction (`inTransaction = true`, `txBuffer = []`). If already inside a transaction, no-op.
  - `{ type: "commitTx" }`: if inside a transaction, set `inTransaction = false`. If `txBuffer.length > 0`, push the entire batch as **ONE atomic entry** onto `undoStack` (enforcing `maxHistory` and clearing `redoStack`). If `txBuffer.length === 0`, leave `undoStack` and `redoStack` untouched!
  - `{ type: "rollbackTx" }`: if inside a transaction, revert every command in `txBuffer` in **reverse order**, clear `txBuffer`, set `inTransaction = false`, and leave `undoStack` and `redoStack` untouched!
  - `{ type: "saveCheckpoint", name: string }`: store current `doc` text under `name` (overwriting if `name` exists).
  - `{ type: "restoreCheckpoint", name: string }`: ignored if inside an active transaction OR if `name` does not exist OR if `checkpoints[name] === doc`. Otherwise push a single atomic replace command `{ before: doc, after: checkpoints[name] }` onto `undoStack`, set `doc = checkpoints[name]`, enforce `maxHistory`, and clear `redoStack` (so the restore itself is undoable!).
  - `{ type: "undo" }` / `{ type: "redo" }`: ignored while `inTransaction === true`; otherwise undo/redo one atomic entry (single edit, committed transaction batch, or checkpoint restore).
- Return `{ text, undoDepth, redoDepth, inTransaction }`.

### Example
```js
simulateTransactionalHistory("Hello", [
  { type: "beginTx" },
  { type: "insert", pos: 5, text: ", World" },
  { type: "delete", pos: 0, length: 1 },
  { type: "insert", pos: 0, text: "h" },
  { type: "commitTx" },
  { type: "undo" },
], 5);
// Single undo reverts all 3 edits in the committed transaction!
// -> { text: "Hello", undoDepth: 0, redoDepth: 1, inTransaction: false }
```""",
                    "prompt_markdown_zh": """### 题目要求
富文本中的“批量替换”或“粘贴并自动格式化”等复合动作包含多步底层修改，要求**作为单条原子历史统一撤销/重做**，或在异常时一键回滚；此外还支持保存与恢复命名检查点。

实现 `simulateTransactionalHistory(initialText, ops, maxHistory)`：
- 支持指令如下：
  - `insert` / `delete`（空操作忽略）：若处于活动事务内，实时修改 `doc` 并将子命令记入 `txBuffer`（暂不动历史栈）；否则按 Part 1 规则入栈并清空 `redoStack`。
  - `{ type: "beginTx" }`：开启非嵌套事务（若已在事务中则忽略）。
  - `{ type: "commitTx" }`：结束事务；若 `txBuffer` 非空，将整个批次打包为**单条原子历史**压入 `undoStack`（执行 `maxHistory` 淘汰并清空 `redoStack`）；若为空事务，则**不入栈且不清空 `redoStack`**。
  - `{ type: "rollbackTx" }`：结束事务并按**逆序**逐条撤回 `txBuffer` 中的所有修改，使 `doc` 回到事务开始前状态，且不改动 `undoStack` 与 `redoStack`。
  - `{ type: "saveCheckpoint", name }`：将当前 `doc` 文本保存到命名检查点 `name`（同名覆盖）。
  - `{ type: "restoreCheckpoint", name }`：若在事务内、或 `name` 不存在、或目标文本与当前 `doc` 相同，则忽略；否则压入一条可撤销的替换命令 `{ before: doc, after: target }`，更新 `doc`，淘汰超限历史并清空 `redoStack`。
  - `undo` / `redo`：活动事务期间忽略；否则按单条原子历史撤销或重做。
- 返回 `{ text, undoDepth, redoDepth, inTransaction }`。""",
                    "glossary_en": {
                        "atomic transaction": "A group of edits buffered between `beginTx` and `commitTx` that appears as a single entry on the undo/redo stack.",
                        "rollback": "Reverting buffered transaction commands in reverse order without polluting undo or redo history.",
                    },
                    "glossary_zh": {
                        "原子事务 (Atomic Transaction)": "在 `beginTx` 与 `commitTx` 之间缓存的多步编辑，提交后合并为单条可撤销记录。",
                        "事务回滚 (Rollback)": "将事务内已执行的子命令按逆序逐一还原，且不污染现有撤销/重做栈。",
                    },
                    "reading_traps": [
                        "An empty transaction (`beginTx` followed immediately by `commitTx`) must NOT push onto `undoStack` or clear `redoStack`",
                        "Revert a committed transaction's inner commands in REVERSE order on `undo`, and replay in FORWARD order on `redo`",
                        "Restoring a checkpoint that differs from current `doc` IS itself an undoable command on `undoStack`",
                    ],
                    "entry_function": {
                        "javascript": "simulateTransactionalHistory",
                        "typescript": "simulateTransactionalHistory",
                    },
                    "starter_code": {
                        "javascript": """function simulateTransactionalHistory(initialText, ops, maxHistory) {
  // Return { text, undoDepth, redoDepth, inTransaction }
  return { text: initialText, undoDepth: 0, redoDepth: 0, inTransaction: false };
}
""",
                        "typescript": """type TxHistoryOp =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; length: number }
  | { type: "beginTx" }
  | { type: "commitTx" }
  | { type: "rollbackTx" }
  | { type: "saveCheckpoint"; name: string }
  | { type: "restoreCheckpoint"; name: string }
  | { type: "undo" }
  | { type: "redo" };

interface TxHistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
  inTransaction: boolean;
}

function simulateTransactionalHistory(
  initialText: string,
  ops: TxHistoryOp[],
  maxHistory: number,
): TxHistorySnapshot {
  return { text: initialText, undoDepth: 0, redoDepth: 0, inTransaction: false };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateTransactionalHistory(initialText, ops, maxHistory) {
  let doc = initialText;
  const undoStack = [];
  const redoStack = [];
  const checkpoints = new Map();
  let inTransaction = false;
  let txBuffer = [];

  const applyPrimitive = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else if (cmd.type === "delete") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    } else if (cmd.type === "replace") {
      doc = cmd.after;
    }
  };

  const revertPrimitive = (cmd) => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else if (cmd.type === "delete") {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    } else if (cmd.type === "replace") {
      doc = cmd.before;
    }
  };

  const applyEntry = (entry) => {
    for (let i = 0; i < entry.length; i++) {
      applyPrimitive(entry[i]);
    }
  };

  const revertEntry = (entry) => {
    for (let i = entry.length - 1; i >= 0; i--) {
      revertPrimitive(entry[i]);
    }
  };

  const pushHistory = (entry) => {
    undoStack.push(entry);
    if (undoStack.length > maxHistory) undoStack.shift();
    redoStack.length = 0;
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const cmd = { type: "insert", pos: op.pos, text: op.text };
      applyPrimitive(cmd);
      if (inTransaction) {
        txBuffer.push(cmd);
      } else {
        pushHistory([cmd]);
      }
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd = { type: "delete", pos: op.pos, deleted };
      applyPrimitive(cmd);
      if (inTransaction) {
        txBuffer.push(cmd);
      } else {
        pushHistory([cmd]);
      }
    } else if (op.type === "beginTx") {
      if (!inTransaction) {
        inTransaction = true;
        txBuffer = [];
      }
    } else if (op.type === "commitTx") {
      if (inTransaction) {
        inTransaction = false;
        if (txBuffer.length > 0) {
          pushHistory(txBuffer);
        }
        txBuffer = [];
      }
    } else if (op.type === "rollbackTx") {
      if (inTransaction) {
        revertEntry(txBuffer);
        txBuffer = [];
        inTransaction = false;
      }
    } else if (op.type === "saveCheckpoint") {
      checkpoints.set(op.name, doc);
    } else if (op.type === "restoreCheckpoint") {
      if (inTransaction || !checkpoints.has(op.name)) continue;
      const target = checkpoints.get(op.name);
      if (target === doc) continue;
      const cmd = { type: "replace", before: doc, after: target };
      applyPrimitive(cmd);
      pushHistory([cmd]);
    } else if (op.type === "undo") {
      if (inTransaction || undoStack.length === 0) continue;
      const entry = undoStack.pop();
      revertEntry(entry);
      redoStack.push(entry);
    } else if (op.type === "redo") {
      if (inTransaction || redoStack.length === 0) continue;
      const entry = redoStack.pop();
      applyEntry(entry);
      undoStack.push(entry);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
    inTransaction,
  };
}
""",
                        "typescript": """type TxHistoryOp =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; length: number }
  | { type: "beginTx" }
  | { type: "commitTx" }
  | { type: "rollbackTx" }
  | { type: "saveCheckpoint"; name: string }
  | { type: "restoreCheckpoint"; name: string }
  | { type: "undo" }
  | { type: "redo" };

interface TxHistorySnapshot {
  text: string;
  undoDepth: number;
  redoDepth: number;
  inTransaction: boolean;
}

type PrimitiveCmd =
  | { type: "insert"; pos: number; text: string }
  | { type: "delete"; pos: number; deleted: string }
  | { type: "replace"; before: string; after: string };

function simulateTransactionalHistory(
  initialText: string,
  ops: TxHistoryOp[],
  maxHistory: number,
): TxHistorySnapshot {
  let doc = initialText;
  const undoStack: PrimitiveCmd[][] = [];
  const redoStack: PrimitiveCmd[][] = [];
  const checkpoints = new Map<string, string>();
  let inTransaction = false;
  let txBuffer: PrimitiveCmd[] = [];

  const applyPrimitive = (cmd: PrimitiveCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + cmd.text + doc.slice(cmd.pos);
    } else if (cmd.type === "delete") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.deleted.length);
    } else {
      doc = cmd.after;
    }
  };

  const revertPrimitive = (cmd: PrimitiveCmd): void => {
    if (cmd.type === "insert") {
      doc = doc.slice(0, cmd.pos) + doc.slice(cmd.pos + cmd.text.length);
    } else if (cmd.type === "delete") {
      doc = doc.slice(0, cmd.pos) + cmd.deleted + doc.slice(cmd.pos);
    } else {
      doc = cmd.before;
    }
  };

  const applyEntry = (entry: PrimitiveCmd[]): void => {
    for (let i = 0; i < entry.length; i++) {
      applyPrimitive(entry[i]);
    }
  };

  const revertEntry = (entry: PrimitiveCmd[]): void => {
    for (let i = entry.length - 1; i >= 0; i--) {
      revertPrimitive(entry[i]);
    }
  };

  const pushHistory = (entry: PrimitiveCmd[]): void => {
    undoStack.push(entry);
    if (undoStack.length > maxHistory) undoStack.shift();
    redoStack.length = 0;
  };

  for (const op of ops || []) {
    if (op.type === "insert") {
      if (!op.text || op.text.length === 0) continue;
      const cmd: PrimitiveCmd = { type: "insert", pos: op.pos, text: op.text };
      applyPrimitive(cmd);
      if (inTransaction) {
        txBuffer.push(cmd);
      } else {
        pushHistory([cmd]);
      }
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd: PrimitiveCmd = { type: "delete", pos: op.pos, deleted };
      applyPrimitive(cmd);
      if (inTransaction) {
        txBuffer.push(cmd);
      } else {
        pushHistory([cmd]);
      }
    } else if (op.type === "beginTx") {
      if (!inTransaction) {
        inTransaction = true;
        txBuffer = [];
      }
    } else if (op.type === "commitTx") {
      if (inTransaction) {
        inTransaction = false;
        if (txBuffer.length > 0) {
          pushHistory(txBuffer);
        }
        txBuffer = [];
      }
    } else if (op.type === "rollbackTx") {
      if (inTransaction) {
        revertEntry(txBuffer);
        txBuffer = [];
        inTransaction = false;
      }
    } else if (op.type === "saveCheckpoint") {
      checkpoints.set(op.name, doc);
    } else if (op.type === "restoreCheckpoint") {
      if (inTransaction || !checkpoints.has(op.name)) continue;
      const target = checkpoints.get(op.name)!;
      if (target === doc) continue;
      const cmd: PrimitiveCmd = { type: "replace", before: doc, after: target };
      applyPrimitive(cmd);
      pushHistory([cmd]);
    } else if (op.type === "undo") {
      if (inTransaction || undoStack.length === 0) continue;
      const entry = undoStack.pop()!;
      revertEntry(entry);
      redoStack.push(entry);
    } else if (op.type === "redo") {
      if (inTransaction || redoStack.length === 0) continue;
      const entry = redoStack.pop()!;
      applyEntry(entry);
      undoStack.push(entry);
    }
  }

  return {
    text: doc,
    undoDepth: undoStack.length,
    redoDepth: redoStack.length,
    inTransaction,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "commit_tx_undone_and_redone_atomically",
                            "args": [
                                "Hello",
                                [
                                    {"type": "beginTx"},
                                    {"type": "insert", "pos": 5, "text": ", World"},
                                    {"type": "delete", "pos": 0, "length": 1},
                                    {"type": "insert", "pos": 0, "text": "h"},
                                    {"type": "commitTx"},
                                    {"type": "undo"},
                                    {"type": "redo"},
                                ],
                                5,
                            ],
                            "expected": {
                                "text": "hello, World",
                                "undoDepth": 1,
                                "redoDepth": 0,
                                "inTransaction": False,
                            },
                        },
                        {
                            "name": "rollback_tx_reverts_without_touching_stacks",
                            "args": [
                                "draft",
                                [
                                    {"type": "insert", "pos": 5, "text": "1"},
                                    {"type": "undo"},
                                    {"type": "beginTx"},
                                    {"type": "insert", "pos": 5, "text": "_tmp"},
                                    {"type": "delete", "pos": 0, "length": 5},
                                    {"type": "rollbackTx"},
                                ],
                                5,
                            ],
                            "expected": {
                                "text": "draft",
                                "undoDepth": 0,
                                "redoDepth": 1,
                                "inTransaction": False,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "checkpoint_restore_is_undoable",
                            "args": [
                                "v1",
                                [
                                    {"type": "saveCheckpoint", "name": "clean"},
                                    {"type": "insert", "pos": 2, "text": "-edit"},
                                    {"type": "delete", "pos": 0, "length": 2},
                                    {"type": "restoreCheckpoint", "name": "clean"},
                                    {"type": "undo"},
                                ],
                                5,
                            ],
                            "expected": {
                                "text": "-edit",
                                "undoDepth": 2,
                                "redoDepth": 1,
                                "inTransaction": False,
                            },
                        },
                        {
                            "name": "empty_tx_and_noop_restore_preserve_redo_stack",
                            "args": [
                                "abc",
                                [
                                    {"type": "insert", "pos": 3, "text": "d"},
                                    {"type": "undo"},
                                    {"type": "saveCheckpoint", "name": "same"},
                                    {"type": "beginTx"},
                                    {"type": "undo"},
                                    {"type": "commitTx"},
                                    {"type": "restoreCheckpoint", "name": "same"},
                                    {"type": "restoreCheckpoint", "name": "missing"},
                                ],
                                5,
                            ],
                            "expected": {
                                "text": "abc",
                                "undoDepth": 0,
                                "redoDepth": 1,
                                "inTransaction": False,
                            },
                        },
                        {
                            "name": "uncommitted_tx_reports_in_transaction_true",
                            "args": [
                                "start",
                                [
                                    {"type": "beginTx"},
                                    {"type": "insert", "pos": 5, "text": "_wip"},
                                ],
                                5,
                            ],
                            "expected": {
                                "text": "start_wip",
                                "undoDepth": 0,
                                "redoDepth": 0,
                                "inTransaction": True,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(O * L)", "space": "O(H * L + C * L)"},
                    "hint_ladder": [
                        "Model every entry on `undoStack`/`redoStack` uniformly as an array of primitive commands (`PrimitiveCmd[]`), so single edits, batches, and checkpoint replaces share one undo/redo mechanism.",
                        "Reverting a batch loops from `entry.length - 1` down to `0`; re-applying loops from `0` to `entry.length - 1`.",
                        "Guard `undo`, `redo`, and `restoreCheckpoint` when `inTransaction` is `true`, and skip pushing empty transactions on `commitTx`.",
                    ],
                    "hint_ladder_zh": [
                        "将历史栈中的每条记录统一建模为原始命令数组 `PrimitiveCmd[]`，单步编辑、事务批次与检查点替换即可共用一套撤销/重做逻辑。",
                        "撤销批次时从后向前逆序还原，重做时从前向后顺序重放。",
                        "处于活动事务中时忽略 `undo`/`redo`/`restoreCheckpoint`，并在 `commitTx` 时跳过空事务。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 5 (Senior): Fine-Grained Reactive Signals, Computed DAG & Batching
    # =========================================================================
    {
        "slug": "frontend-reactive-signals-senior",
        "title": "Fine-Grained Reactive Signals, Computed DAG & Batching",
        "domain": "frontend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Fine-Grained Reactive Signals, Computed DAG & Batching",
            "title_zh": "细粒度响应式信号、计算依赖图与批量调度",
            "domain": "frontend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Build a fine-grained reactive signal engine featuring computed DAG evaluation, glitch-free diamond topological updates, and batched propagation with equality short-circuiting.",
            "summary_zh": "设计并实现细粒度响应式信号（Signals）调度内核，涵盖计算依赖图求值、菱形依赖无闪烁拓扑更新，以及批量写入与值相等短路剪枝优化。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "React VDOM Re-Rendering vs Fine-Grained Signals Reactivity",
                    "topic_zh": "React 虚拟 DOM 重渲染与 Signals 细粒度响应式对比",
                    "prompt_en": "Compare React's component-level VDOM reconciliation against fine-grained reactivity (SolidJS, Preact Signals, Vue 3 `ref`/`computed`, Angular Signals). How do Signals auto-track dependencies without explicit dependency arrays, and what are the trade-offs?",
                    "prompt_zh": "深入对比 React 的组件级虚拟 DOM Diff 机制与细粒度响应式框架（SolidJS、Vue 3、Preact/Angular Signals）。Signals 如何在不手写依赖数组的情况下自动收集依赖？两种模型各自有哪些工程权衡？",
                    "key_points": [
                        "VDOM re-runs component functions top-down and diffs trees; Signals bind signal reads directly to specific DOM text/attribute effects with O(affected) updates",
                        "Auto-tracking uses a global active-observer stack: reading `sig()` inside a computed/effect registers the observer as a subscriber dynamically",
                        "Signals avoid stale closure & dependency-array bugs, but require careful discipline around reactive destructuring and debugging indirect push graphs",
                        "React Compiler narrows the gap by memoizing VDOM subtrees automatically at build time",
                    ],
                    "follow_ups": [
                        "Why does destructuring props early in SolidJS (`const { count } = props`) break reactivity?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Glitch-Free Topological Updates & Subscription Memory Leaks",
                    "topic_zh": "无闪烁拓扑更新与响应式订阅内存泄漏治理",
                    "prompt_en": "Explain the 'diamond dependency glitch' (`A -> B`, `A -> C`, `B + C -> D`) in naive event-emitter reactivity and how modern push-pull / topological schedulers guarantee glitch-freedom. Also, how can conditional reactive branches (`cond() ? a() : b()`) leak subscriptions if not cleaned up?",
                    "prompt_zh": "解释朴素发布-订阅模型中经典的“菱形依赖闪烁（Diamond Glitch）”问题（`A -> B`, `A -> C`, `B + C -> D`），以及现代 Push-Pull 脏标记或拓扑调度如何保证无闪烁。另外，条件分支（`cond() ? a() : b()`）若不清理旧依赖为何会引发内存泄漏或僵尸计算？",
                    "key_points": [
                        "Naive eager push evaluates `D` twice when `A` updates: first transiently with new `B` + stale `C` (an inconsistent 'glitch' state), then again with new `C`",
                        "Topological sorting or push-pull dirty marking (mark `MayBeDirty` / `Dirty` eagerly, pull lazily in dependency order) ensures `D` computes at most once per propagation cycle",
                        "Equality short-circuiting stops downstream propagation when an intermediate computed outputs the same value (`Object.is`)",
                        "Before re-running a dynamic computed/effect, detach previous dependencies (or reconcile dependency links) and dispose scopes on component unmount to prevent leaks and zombie effects",
                    ],
                    "follow_ups": [
                        "What is the difference between eager push-based computeds and lazy pull-based computeds when nobody currently reads a computed node?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Build Computed Dependency DAG & Initial Evaluation",
                    "title_zh": "Part 1：构建计算属性依赖图（DAG）并完成初始求值",
                    "prompt_markdown_en": """### Background
A reactive state engine separates primitive writable **signals** from derived **computed** nodes defined over upstream signals or other computed nodes.

### Problem Statement
Implement `evaluateSignalGraph(signals, computeds)`:
- `signals`: object mapping signal names to initial values (`number | string`).
- `computeds`: array of computed definitions `{ name: string, op: "sum" | "mul" | "sub" | "max" | "concat", deps: string[] }` in **arbitrary order** (a computed may appear in the array before another computed it depends on!). The dependency graph is guaranteed to be a valid DAG (no cycles), and every name in `deps` exists in `signals` or `computeds`.
- **Formula Operations** over the ordered values `vals = deps.map(d => values[d])`:
  - `"sum"`: sum of numeric values (`0` if `deps` is empty).
  - `"mul"`: product of numeric values (`1` if `deps` is empty).
  - `"sub"`: left-fold subtraction `vals[0] - vals[1] - ...` (or `vals[0]` if length 1).
  - `"max"`: maximum numeric value among `vals` (`deps` non-empty).
  - `"concat"`: string concatenation `vals.map(String).join("")`.
- Note: a computed's `deps` list may reference the same dependency more than once (e.g., `mul` with `["x", "x"]` computes `x * x`).
- Evaluate all computed nodes in valid topological order and return a plain object mapping every signal AND computed name to its evaluated value.

### Example
```js
evaluateSignalGraph(
  { a: 2, b: 3, c: 10 },
  [
    { name: "total", op: "sub", deps: ["prod", "sumAB"] },
    { name: "prod", op: "mul", deps: ["sumAB", "c"] },
    { name: "sumAB", op: "sum", deps: ["a", "b"] },
  ]
);
// -> { a: 2, b: 3, c: 10, sumAB: 5, prod: 50, total: 45 }
```""",
                    "prompt_markdown_zh": """### 业务背景
响应式状态内核将基础可写信号（Signals）与衍生计算节点（Computeds）组织成有向无环依赖图（DAG）。

### 题目要求
实现 `evaluateSignalGraph(signals, computeds)`：
- `signals`：基础信号名到初始值（整数或字符串）的映射字典。
- `computeds`：计算节点定义数组 `{ name, op, deps }`，**输入顺序任意**（依赖方可能排在被依赖方前面），保证构成合法 DAG 且所有依赖名均存在。
- **运算语义**（按 `deps` 顺序取值 `vals`）：
  - `"sum"`：数值求和（空列表为 `0`）；
  - `"mul"`：数值求积（空列表为 `1`）；
  - `"sub"`：从左到右连减 `vals[0] - vals[1] - ...`；
  - `"max"`：取最大数值；
  - `"concat"`：全部转为字符串后直接拼接 `vals.map(String).join("")`。
- 注意：`deps` 中可能重复引用同一依赖（例如 `mul` 配合 `["x", "x"]` 计算平方），建图拓扑排序时需对有向边去重，但求值时保留完整 `deps` 列表。
- 按拓扑序计算全部节点，返回包含所有信号与计算节点最终值的字典。""",
                    "glossary_en": {
                        "computed node": "A pure derived reactive value whose result is deterministically computed from its upstream signal/computed dependencies.",
                        "DAG": "Directed Acyclic Graph guaranteeing a valid topological evaluation order without circular dependencies.",
                    },
                    "glossary_zh": {
                        "计算节点 (Computed)": "由上游信号或其他计算节点纯函数派生出的响应式节点。",
                        "有向无环图 (DAG)": "不含循环依赖的有向依赖图，保证存在合法拓扑求值顺序。",
                    },
                    "reading_traps": [
                        "`computeds` is NOT guaranteed to be sorted topologically — build a DAG and sort before evaluating",
                        "Deduplicate edges (`Set`) when counting in-degrees so `deps: ['x', 'x']` does not double-count in-degree!",
                        "Do NOT use `Math.max(...vals)` with initial `0` — negative numbers exist, so start from `vals[0]`",
                    ],
                    "entry_function": {
                        "javascript": "evaluateSignalGraph",
                        "typescript": "evaluateSignalGraph",
                    },
                    "starter_code": {
                        "javascript": """function evaluateSignalGraph(signals, computeds) {
  // Return map of all signal and computed values
  return {};
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

function evaluateSignalGraph(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
): Record<string, number | string> {
  return {};
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function evaluateSignalGraph(signals, computeds) {
  const values = Object.assign({}, signals);
  const compByName = new Map();
  const adj = new Map();
  const inDegree = new Map();

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set(c.deps || []);
    for (const d of uniqueDeps) {
      if (compByName.has(d)) {
        if (!adj.has(d)) adj.set(d, []);
        adj.get(d).push(c.name);
        inDegree.set(c.name, inDegree.get(c.name) + 1);
      }
    }
  }

  const evalOp = (c) => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return vals.reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return vals.reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return vals.slice(1).reduce((acc, v) => acc - v, vals[0]);
    if (c.op === "max") {
      let best = vals[0];
      for (let i = 1; i < vals.length; i++) {
        if (vals[i] > best) best = vals[i];
      }
      return best;
    }
    if (c.op === "concat") return vals.map(String).join("");
    throw new Error("Unsupported op: " + c.op);
  };

  const queue = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) queue.push(name);
  }

  for (let i = 0; i < queue.length; i++) {
    const name = queue[i];
    const def = compByName.get(name);
    values[name] = evalOp(def);
    for (const nxt of adj.get(name) || []) {
      const nd = inDegree.get(nxt) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) queue.push(nxt);
    }
  }

  return values;
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

function evaluateSignalGraph(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
): Record<string, number | string> {
  const values: Record<string, number | string> = Object.assign({}, signals);
  const compByName = new Map<string, ComputedDef>();
  const adj = new Map<string, string[]>();
  const inDegree = new Map<string, number>();

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set<string>(c.deps || []);
    for (const d of uniqueDeps) {
      if (compByName.has(d)) {
        if (!adj.has(d)) adj.set(d, []);
        adj.get(d)!.push(c.name);
        inDegree.set(c.name, (inDegree.get(c.name) || 0) + 1);
      }
    }
  }

  const evalOp = (c: ComputedDef): number | string => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return (vals as number[]).reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return (vals as number[]).reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return (vals as number[]).slice(1).reduce((acc, v) => acc - v, vals[0] as number);
    if (c.op === "max") {
      let best = vals[0] as number;
      for (let i = 1; i < vals.length; i++) {
        if ((vals[i] as number) > best) best = vals[i] as number;
      }
      return best;
    }
    return vals.map(String).join("");
  };

  const queue: string[] = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) queue.push(name);
  }

  for (let i = 0; i < queue.length; i++) {
    const name = queue[i];
    const def = compByName.get(name)!;
    values[name] = evalOp(def);
    for (const nxt of adj.get(name) || []) {
      const nd = (inDegree.get(nxt) || 0) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) queue.push(nxt);
    }
  }

  return values;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "out_of_order_diamond_and_ops",
                            "args": [
                                {"a": 2, "b": 3, "c": 10},
                                [
                                    {"name": "top", "op": "max", "deps": ["total", "c"]},
                                    {"name": "total", "op": "sub", "deps": ["prod", "sumAB"]},
                                    {"name": "prod", "op": "mul", "deps": ["sumAB", "c"]},
                                    {"name": "sumAB", "op": "sum", "deps": ["a", "b"]},
                                ],
                            ],
                            "expected": {
                                "a": 2,
                                "b": 3,
                                "c": 10,
                                "sumAB": 5,
                                "prod": 50,
                                "total": 45,
                                "top": 45,
                            },
                        },
                        {
                            "name": "duplicate_dep_and_string_concat",
                            "args": [
                                {"prefix": "v", "x": 4},
                                [
                                    {"name": "label", "op": "concat", "deps": ["prefix", "sq"]},
                                    {"name": "sq", "op": "mul", "deps": ["x", "x"]},
                                ],
                            ],
                            "expected": {"prefix": "v", "x": 4, "sq": 16, "label": "v16"},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "sub_three_operands_and_negative_max",
                            "args": [
                                {"x": -5, "y": -2, "z": 3},
                                [
                                    {"name": "diff", "op": "sub", "deps": ["x", "y", "z"]},
                                    {"name": "peak", "op": "max", "deps": ["x", "y", "diff"]},
                                ],
                            ],
                            "expected": {"x": -5, "y": -2, "z": 3, "diff": -6, "peak": -2},
                        },
                        {
                            "name": "deep_four_layer_reversed_dag",
                            "args": [
                                {"s": 2},
                                [
                                    {"name": "n4", "op": "sum", "deps": ["n3", "n1"]},
                                    {"name": "n3", "op": "mul", "deps": ["n2", "n2"]},
                                    {"name": "n2", "op": "sum", "deps": ["n1", "s"]},
                                    {"name": "n1", "op": "mul", "deps": ["s", "s"]},
                                ],
                            ],
                            "expected": {"s": 2, "n1": 4, "n2": 6, "n3": 36, "n4": 40},
                        },
                        {
                            "name": "no_computeds_returns_signals",
                            "args": [{"k": 7, "msg": "ok"}, []],
                            "expected": {"k": 7, "msg": "ok"},
                        },
                    ],
                    "expected_complexity": {"time": "O(V + E)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Only computed-to-computed dependencies contribute to `inDegree` because all primitive `signals` already have initial values.",
                        "Wrap `c.deps` in a `Set` when wiring graph edges so duplicate dependencies like `['x', 'x']` add only 1 edge.",
                        "Run Kahn's BFS queue to compute every node strictly after all its dependencies.",
                    ],
                    "hint_ladder_zh": [
                        "基础 `signals` 已有初始值，因此只需统计 `computed -> computed` 依赖边来初始化各计算节点的入度。",
                        "建边时先用 `Set` 对 `c.deps` 去重，避免 `['x', 'x']` 导致入度翻倍卡死拓扑队列。",
                        "使用 Kahn BFS 队列依次求值，确保每个计算节点在其全部依赖就绪后再计算。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Glitch-Free Topological Signal Updates",
                    "title_zh": "Part 2：菱形依赖无闪烁拓扑更新与重算计数",
                    "prompt_markdown_en": """### Problem Statement
Naive reactive propagation recomputes join nodes multiple times on diamond dependencies (`A -> B`, `A -> C`, `(B, C) -> D`). Implement `simulateGlitchFreeUpdates(signals, computeds, updates)`:
- Perform initial evaluation of the DAG first (initial evaluation is **not** counted in recomputation stats; initialize `recomputesByNode[c.name] = 0` for every computed).
- Then apply each `{ signal: string, value: number | string }` in `updates` sequentially:
  - If `values[signal] === value` (no-op write), trigger **0 recomputations**.
  - Otherwise, update `values[signal] = value`, find all computed nodes **transitively downstream** of `signal`, and recompute each affected computed **exactly once** in valid topological order!
  - Increment `recomputesByNode[name]` and `totalRecomputes` by `1` for every recomputed node.
  - Unaffected computed nodes must **not** be recomputed.
- Return `{ values, totalRecomputes, recomputesByNode }`.

### Example
```js
// Diamond: a -> b, a -> c, (b, c) -> d; unrelated: z -> e
// Updating a -> 3 recomputes b, c, d ONCE each (totalRecomputes: 3, NOT 4!), e: 0.
```""",
                    "prompt_markdown_zh": """### 题目要求
朴素事件推送在遇到菱形依赖（`A -> B`、`A -> C`、`(B, C) -> D`）时会重复触发汇聚节点 `D` 造成“闪烁（Glitch）”。实现 `simulateGlitchFreeUpdates(signals, computeds, updates)`：
- 先完成图谱初始求值（初始求值**不计入**重算次数，每个计算节点的 `recomputesByNode` 初始化为 `0`）。
- 随后逐条执行 `updates` 中的 `{ signal, value }`：
  - 若 `values[signal] === value`（值未变化），直接跳过，触发 **0 次重算**。
  - 否则更新 `values[signal] = value`，找出所有从 `signal` **直接或间接可达**的下游计算节点，并按全局拓扑顺序将每个受影响节点**恰好重算 1 次**（累加 `recomputesByNode` 与 `totalRecomputes`）。
  - 不可达的无关计算节点绝不重算。
- 返回 `{ values, totalRecomputes, recomputesByNode }`。""",
                    "glossary_en": {
                        "diamond glitch": "A transient inconsistent state when a join node recomputes twice—once after the first branch updates and again after the second branch updates.",
                        "global topological order": "A precomputed linear order of all computed nodes; filtering it to reachable nodes yields a valid glitch-free update sequence in O(V).",
                    },
                    "glossary_zh": {
                        "菱形闪烁 (Diamond Glitch)": "汇聚节点在一条上游分支更新后、另一条分支尚未更新前被提前重算产生的短暂脏状态。",
                        "全局拓扑序": "预先算好的全图拓扑序列；每次更新只需按该序列过滤并执行可达节点，即可保证无闪烁。",
                    },
                    "reading_traps": [
                        "Initial DAG evaluation does NOT count toward `totalRecomputes` or `recomputesByNode`",
                        "Include every computed node in `recomputesByNode` (even those with `0` recomputes)",
                        "Writing the exact same value to a signal (`values[signal] === value`) is a no-op with 0 recomputes",
                    ],
                    "entry_function": {
                        "javascript": "simulateGlitchFreeUpdates",
                        "typescript": "simulateGlitchFreeUpdates",
                    },
                    "starter_code": {
                        "javascript": """function simulateGlitchFreeUpdates(signals, computeds, updates) {
  // Return { values, totalRecomputes, recomputesByNode }
  return { values: {}, totalRecomputes: 0, recomputesByNode: {} };
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

interface SignalUpdate {
  signal: string;
  value: number | string;
}

interface ReactiveUpdateResult {
  values: Record<string, number | string>;
  totalRecomputes: number;
  recomputesByNode: Record<string, number>;
}

function simulateGlitchFreeUpdates(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
  updates: SignalUpdate[],
): ReactiveUpdateResult {
  return { values: {}, totalRecomputes: 0, recomputesByNode: {} };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateGlitchFreeUpdates(signals, computeds, updates) {
  const values = Object.assign({}, signals);
  const compByName = new Map();
  const children = new Map();
  const inDegree = new Map();
  const recomputesByNode = {};

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
    recomputesByNode[c.name] = 0;
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set(c.deps || []);
    for (const d of uniqueDeps) {
      if (!children.has(d)) children.set(d, []);
      children.get(d).push(c.name);
      if (compByName.has(d)) {
        inDegree.set(c.name, inDegree.get(c.name) + 1);
      }
    }
  }

  const evalOp = (c) => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return vals.reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return vals.reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return vals.slice(1).reduce((acc, v) => acc - v, vals[0]);
    if (c.op === "max") {
      let best = vals[0];
      for (let i = 1; i < vals.length; i++) {
        if (vals[i] > best) best = vals[i];
      }
      return best;
    }
    return vals.map(String).join("");
  };

  const topoOrder = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) topoOrder.push(name);
  }
  for (let i = 0; i < topoOrder.length; i++) {
    const name = topoOrder[i];
    values[name] = evalOp(compByName.get(name));
    for (const nxt of children.get(name) || []) {
      const nd = inDegree.get(nxt) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) topoOrder.push(nxt);
    }
  }

  let totalRecomputes = 0;

  for (const upd of updates || []) {
    if (values[upd.signal] === upd.value) continue;
    values[upd.signal] = upd.value;

    const affected = new Set();
    const bfs = [...(children.get(upd.signal) || [])];
    for (const n of bfs) affected.add(n);
    for (let i = 0; i < bfs.length; i++) {
      for (const nxt of children.get(bfs[i]) || []) {
        if (!affected.has(nxt)) {
          affected.add(nxt);
          bfs.push(nxt);
        }
      }
    }

    for (const name of topoOrder) {
      if (!affected.has(name)) continue;
      values[name] = evalOp(compByName.get(name));
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

interface SignalUpdate {
  signal: string;
  value: number | string;
}

interface ReactiveUpdateResult {
  values: Record<string, number | string>;
  totalRecomputes: number;
  recomputesByNode: Record<string, number>;
}

function simulateGlitchFreeUpdates(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
  updates: SignalUpdate[],
): ReactiveUpdateResult {
  const values: Record<string, number | string> = Object.assign({}, signals);
  const compByName = new Map<string, ComputedDef>();
  const children = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  const recomputesByNode: Record<string, number> = {};

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
    recomputesByNode[c.name] = 0;
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set<string>(c.deps || []);
    for (const d of uniqueDeps) {
      if (!children.has(d)) children.set(d, []);
      children.get(d)!.push(c.name);
      if (compByName.has(d)) {
        inDegree.set(c.name, (inDegree.get(c.name) || 0) + 1);
      }
    }
  }

  const evalOp = (c: ComputedDef): number | string => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return (vals as number[]).reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return (vals as number[]).reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return (vals as number[]).slice(1).reduce((acc, v) => acc - v, vals[0] as number);
    if (c.op === "max") {
      let best = vals[0] as number;
      for (let i = 1; i < vals.length; i++) {
        if ((vals[i] as number) > best) best = vals[i] as number;
      }
      return best;
    }
    return vals.map(String).join("");
  };

  const topoOrder: string[] = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) topoOrder.push(name);
  }
  for (let i = 0; i < topoOrder.length; i++) {
    const name = topoOrder[i];
    values[name] = evalOp(compByName.get(name)!);
    for (const nxt of children.get(name) || []) {
      const nd = (inDegree.get(nxt) || 0) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) topoOrder.push(nxt);
    }
  }

  let totalRecomputes = 0;

  for (const upd of updates || []) {
    if (values[upd.signal] === upd.value) continue;
    values[upd.signal] = upd.value;

    const affected = new Set<string>();
    const bfs: string[] = [...(children.get(upd.signal) || [])];
    for (const n of bfs) affected.add(n);
    for (let i = 0; i < bfs.length; i++) {
      for (const nxt of children.get(bfs[i]) || []) {
        if (!affected.has(nxt)) {
          affected.add(nxt);
          bfs.push(nxt);
        }
      }
    }

    for (const name of topoOrder) {
      if (!affected.has(name)) continue;
      values[name] = evalOp(compByName.get(name)!);
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "diamond_computes_join_node_only_once",
                            "args": [
                                {"a": 1, "z": 5},
                                [
                                    {"name": "b", "op": "sum", "deps": ["a", "a"]},
                                    {"name": "c", "op": "mul", "deps": ["a", "z"]},
                                    {"name": "d", "op": "sum", "deps": ["b", "c"]},
                                    {"name": "e", "op": "mul", "deps": ["z", "z"]},
                                ],
                                [{"signal": "a", "value": 3}],
                            ],
                            "expected": {
                                "values": {"a": 3, "z": 5, "b": 6, "c": 15, "d": 21, "e": 25},
                                "totalRecomputes": 3,
                                "recomputesByNode": {"b": 1, "c": 1, "d": 1, "e": 0},
                            },
                        },
                        {
                            "name": "noop_same_value_update_triggers_zero_recomputes",
                            "args": [
                                {"a": 10},
                                [{"name": "dbl", "op": "sum", "deps": ["a", "a"]}],
                                [{"signal": "a", "value": 10}],
                            ],
                            "expected": {
                                "values": {"a": 10, "dbl": 20},
                                "totalRecomputes": 0,
                                "recomputesByNode": {"dbl": 0},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "double_diamond_cascading_once_per_node",
                            "args": [
                                {"x": 2},
                                [
                                    {"name": "l1", "op": "sum", "deps": ["x", "x"]},
                                    {"name": "r1", "op": "mul", "deps": ["x", "x"]},
                                    {"name": "m", "op": "sum", "deps": ["l1", "r1"]},
                                    {"name": "l2", "op": "sum", "deps": ["m", "l1"]},
                                    {"name": "r2", "op": "sum", "deps": ["m", "r1"]},
                                    {"name": "end", "op": "sum", "deps": ["l2", "r2"]},
                                ],
                                [{"signal": "x", "value": 3}],
                            ],
                            "expected": {
                                "values": {"x": 3, "l1": 6, "r1": 9, "m": 15, "l2": 21, "r2": 24, "end": 45},
                                "totalRecomputes": 6,
                                "recomputesByNode": {"l1": 1, "r1": 1, "m": 1, "l2": 1, "r2": 1, "end": 1},
                            },
                        },
                        {
                            "name": "multiple_sequential_updates_accumulate_counts",
                            "args": [
                                {"a": 1, "b": 2},
                                [
                                    {"name": "s", "op": "sum", "deps": ["a", "b"]},
                                    {"name": "t", "op": "mul", "deps": ["s", "b"]},
                                ],
                                [
                                    {"signal": "a", "value": 4},
                                    {"signal": "b", "value": 3},
                                    {"signal": "a", "value": 4},
                                ],
                            ],
                            "expected": {
                                "values": {"a": 4, "b": 3, "s": 7, "t": 21},
                                "totalRecomputes": 4,
                                "recomputesByNode": {"s": 2, "t": 2},
                            },
                        },
                        {
                            "name": "unused_signal_update_recomputes_nothing",
                            "args": [
                                {"a": 1, "unused": 0},
                                [{"name": "b", "op": "sum", "deps": ["a"]}],
                                [{"signal": "unused", "value": 99}],
                            ],
                            "expected": {
                                "values": {"a": 1, "unused": 99, "b": 1},
                                "totalRecomputes": 0,
                                "recomputesByNode": {"b": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(U * (V + E))", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Precompute the full DAG's `topoOrder` once during initial evaluation along with a `children` map (`dep -> downstreamComputeds[]`).",
                        "On each signal update where `value !== values[signal]`, BFS through `children` to collect the `affected` Set.",
                        "Iterate through `topoOrder` and recompute each node in `affected` exactly once — guaranteed glitch-free!",
                    ],
                    "hint_ladder_zh": [
                        "在初始求值阶段预先算好全图拓扑序 `topoOrder` 和下游邻接表 `children`。",
                        "每次信号真正发生变化时，沿 `children` 做 BFS 收集 `affected` 集合。",
                        "按 `topoOrder` 顺序遍历，仅对 `affected` 中的节点各重算一次，天然消除菱形闪烁。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Batched Signal Writes & Equality Short-Circuiting",
                    "title_zh": "Part 3：批量信号写入与值相等短路剪枝",
                    "prompt_markdown_en": """### Problem Statement
Production reactive frameworks optimize further with two key techniques:
1. **Batching**: updating multiple signals together triggers at most **one** propagation pass.
2. **Equality Short-Circuiting**: if a recomputed node produces the **exact same value** (`newVal === oldVal`), do **not** mark its downstream dependents dirty — skipping unnecessary downstream work!

Implement `simulateBatchedReactive(signals, computeds, operations)`:
- Initial DAG evaluation is performed once (not counted in recompute stats).
- Process each operation in `operations` sequentially:
  - `{ type: "set", signal: string, value: number | string }`: update `signal` and propagate immediately if its value actually changed.
  - `{ type: "batch", sets: Array<{ signal: string, value: number | string }> }`: apply all writes in `sets` in order (later writes to the same signal overwrite earlier ones in the batch). Collect all signals whose **net value** after the batch differs from their value **before** the batch, then perform **one** propagation pass from that set! (If no signal has a net change, trigger 0 recomputations.)
- **Propagation with Equality Short-Circuiting**:
  - Maintain a `dirty` set initialized with the **direct** downstream computed children of all changed signals in this cycle.
  - Walk the precomputed global `topoOrder` of computed nodes:
    - If `dirty.has(node)`:
      - Recompute `newVal = evalOp(node)` and increment `recomputesByNode[node]` and `totalRecomputes`.
      - If `newVal !== values[node]`: update `values[node] = newVal` and add all **direct** downstream children of `node` to `dirty`!
      - If `newVal === values[node]`: **short-circuit** — do NOT add `node`'s children to `dirty`!
- Return `{ values, totalRecomputes, recomputesByNode }`.

### Example
```js
// clamped = max(a, floor=10), scaled = mul(clamped, mult=3)
// set(a=7): clamped recomputes -> still 10 -> scaled is SKIPPED! (clamped: 1, scaled: 0)
// set(a=12): clamped recomputes -> 12 -> scaled recomputes -> 36! (clamped: 2, scaled: 1)
```""",
                    "prompt_markdown_zh": """### 题目要求
生产级响应式内核还具备两项关键性能优化：
1. **批量更新（Batching）**：一次批处理内修改多个信号，最终只触发**一轮**拓扑传播。
2. **相等短路剪枝（Equality Short-Circuiting）**：若某计算节点重算后结果与旧值严格相等（`newVal === oldVal`），则**不再将它的下游子节点标脏**，跳过无意义的级联重算！

实现 `simulateBatchedReactive(signals, computeds, operations)`：
- 初始求值不计入重算统计。
- 依次处理 `operations`：
  - `{ type: "set", signal, value }`：单次信号写入，若值变化则立即传播一轮。
  - `{ type: "batch", sets: [{ signal, value }, ...] }`：按序执行批内所有写入（对同一信号的后续写入覆盖前值），筛选出批处理前后**净值发生实际变化**的信号集合，仅触发**一轮**传播（若所有信号净值均未变则触发 0 次重算）。
- **短路传播规则**：
  - 将本轮所有净变更信号的**直接**下游计算节点放入 `dirty` 集合。
  - 沿全局 `topoOrder` 依次扫描每个计算节点：
    - 若 `dirty.has(node)`：重算 `newVal` 并计数 `+1`；仅当 `newVal !== values[node]` 时更新其值并将其**直接**下游加入 `dirty`；否则短路跳过下游标脏。
- 返回 `{ values, totalRecomputes, recomputesByNode }`。""",
                    "glossary_en": {
                        "batching": "Deferring reactive propagation until a group of related signal writes finishes so shared downstream computeds run only once.",
                        "equality short-circuiting": "Halting downstream dirty propagation whenever a computed node evaluates to the same value as before.",
                    },
                    "glossary_zh": {
                        "批量调度 (Batching)": "延迟依赖传播直到一组关联写入全部完成，使共享下游只重算一次。",
                        "相等短路 (Equality Short-Circuiting)": "当中间计算节点输出值未改变时提前中止脏标记向更深层扩散。",
                    },
                    "reading_traps": [
                        "Inside a batch, compare each touched signal's final value against its pre-batch value (a write A: 1 -> 5 -> 1 has NO net change!)",
                        "Only mark DIRECT children dirty initially and propagate dirtiness step-by-step along `topoOrder` when `newVal !== oldVal`",
                        "In a diamond where branch B is unchanged (`===`) but branch C changed (`!==`), join node D IS still marked dirty by C and recomputes once",
                    ],
                    "entry_function": {
                        "javascript": "simulateBatchedReactive",
                        "typescript": "simulateBatchedReactive",
                    },
                    "starter_code": {
                        "javascript": """function simulateBatchedReactive(signals, computeds, operations) {
  // Return { values, totalRecomputes, recomputesByNode }
  return { values: {}, totalRecomputes: 0, recomputesByNode: {} };
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

type ReactiveOperation =
  | { type: "set"; signal: string; value: number | string }
  | { type: "batch"; sets: Array<{ signal: string; value: number | string }> };

interface ReactiveUpdateResult {
  values: Record<string, number | string>;
  totalRecomputes: number;
  recomputesByNode: Record<string, number>;
}

function simulateBatchedReactive(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
  operations: ReactiveOperation[],
): ReactiveUpdateResult {
  return { values: {}, totalRecomputes: 0, recomputesByNode: {} };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateBatchedReactive(signals, computeds, operations) {
  const values = Object.assign({}, signals);
  const compByName = new Map();
  const children = new Map();
  const inDegree = new Map();
  const recomputesByNode = {};

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
    recomputesByNode[c.name] = 0;
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set(c.deps || []);
    for (const d of uniqueDeps) {
      if (!children.has(d)) children.set(d, []);
      children.get(d).push(c.name);
      if (compByName.has(d)) {
        inDegree.set(c.name, inDegree.get(c.name) + 1);
      }
    }
  }

  const evalOp = (c) => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return vals.reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return vals.reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return vals.slice(1).reduce((acc, v) => acc - v, vals[0]);
    if (c.op === "max") {
      let best = vals[0];
      for (let i = 1; i < vals.length; i++) {
        if (vals[i] > best) best = vals[i];
      }
      return best;
    }
    return vals.map(String).join("");
  };

  const topoOrder = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) topoOrder.push(name);
  }
  for (let i = 0; i < topoOrder.length; i++) {
    const name = topoOrder[i];
    values[name] = evalOp(compByName.get(name));
    for (const nxt of children.get(name) || []) {
      const nd = inDegree.get(nxt) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) topoOrder.push(nxt);
    }
  }

  let totalRecomputes = 0;

  const propagate = (changedSignals) => {
    if (changedSignals.size === 0) return;
    const dirty = new Set();
    for (const sig of changedSignals) {
      for (const ch of children.get(sig) || []) {
        dirty.add(ch);
      }
    }
    for (const name of topoOrder) {
      if (!dirty.has(name)) continue;
      const newVal = evalOp(compByName.get(name));
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
      if (newVal !== values[name]) {
        values[name] = newVal;
        for (const ch of children.get(name) || []) {
          dirty.add(ch);
        }
      }
    }
  };

  for (const op of operations || []) {
    if (op.type === "set") {
      if (values[op.signal] !== op.value) {
        values[op.signal] = op.value;
        propagate(new Set([op.signal]));
      }
    } else if (op.type === "batch") {
      const preBatch = new Map();
      for (const s of op.sets || []) {
        if (!preBatch.has(s.signal)) {
          preBatch.set(s.signal, values[s.signal]);
        }
        values[s.signal] = s.value;
      }
      const changed = new Set();
      for (const [sig, oldVal] of preBatch.entries()) {
        if (values[sig] !== oldVal) {
          changed.add(sig);
        }
      }
      propagate(changed);
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}
""",
                        "typescript": """interface ComputedDef {
  name: string;
  op: "sum" | "mul" | "sub" | "max" | "concat";
  deps: string[];
}

type ReactiveOperation =
  | { type: "set"; signal: string; value: number | string }
  | { type: "batch"; sets: Array<{ signal: string; value: number | string }> };

interface ReactiveUpdateResult {
  values: Record<string, number | string>;
  totalRecomputes: number;
  recomputesByNode: Record<string, number>;
}

function simulateBatchedReactive(
  signals: Record<string, number | string>,
  computeds: ComputedDef[],
  operations: ReactiveOperation[],
): ReactiveUpdateResult {
  const values: Record<string, number | string> = Object.assign({}, signals);
  const compByName = new Map<string, ComputedDef>();
  const children = new Map<string, string[]>();
  const inDegree = new Map<string, number>();
  const recomputesByNode: Record<string, number> = {};

  for (const c of computeds || []) {
    compByName.set(c.name, c);
    inDegree.set(c.name, 0);
    recomputesByNode[c.name] = 0;
  }

  for (const c of computeds || []) {
    const uniqueDeps = new Set<string>(c.deps || []);
    for (const d of uniqueDeps) {
      if (!children.has(d)) children.set(d, []);
      children.get(d)!.push(c.name);
      if (compByName.has(d)) {
        inDegree.set(c.name, (inDegree.get(c.name) || 0) + 1);
      }
    }
  }

  const evalOp = (c: ComputedDef): number | string => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return (vals as number[]).reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return (vals as number[]).reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return (vals as number[]).slice(1).reduce((acc, v) => acc - v, vals[0] as number);
    if (c.op === "max") {
      let best = vals[0] as number;
      for (let i = 1; i < vals.length; i++) {
        if ((vals[i] as number) > best) best = vals[i] as number;
      }
      return best;
    }
    return vals.map(String).join("");
  };

  const topoOrder: string[] = [];
  for (const [name, deg] of inDegree.entries()) {
    if (deg === 0) topoOrder.push(name);
  }
  for (let i = 0; i < topoOrder.length; i++) {
    const name = topoOrder[i];
    values[name] = evalOp(compByName.get(name)!);
    for (const nxt of children.get(name) || []) {
      const nd = (inDegree.get(nxt) || 0) - 1;
      inDegree.set(nxt, nd);
      if (nd === 0) topoOrder.push(nxt);
    }
  }

  let totalRecomputes = 0;

  const propagate = (changedSignals: Set<string>): void => {
    if (changedSignals.size === 0) return;
    const dirty = new Set<string>();
    for (const sig of changedSignals) {
      for (const ch of children.get(sig) || []) {
        dirty.add(ch);
      }
    }
    for (const name of topoOrder) {
      if (!dirty.has(name)) continue;
      const newVal = evalOp(compByName.get(name)!);
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
      if (newVal !== values[name]) {
        values[name] = newVal;
        for (const ch of children.get(name) || []) {
          dirty.add(ch);
        }
      }
    }
  };

  for (const op of operations || []) {
    if (op.type === "set") {
      if (values[op.signal] !== op.value) {
        values[op.signal] = op.value;
        propagate(new Set([op.signal]));
      }
    } else if (op.type === "batch") {
      const preBatch = new Map<string, number | string>();
      for (const s of op.sets || []) {
        if (!preBatch.has(s.signal)) {
          preBatch.set(s.signal, values[s.signal]);
        }
        values[s.signal] = s.value;
      }
      const changed = new Set<string>();
      for (const [sig, oldVal] of preBatch.entries()) {
        if (values[sig] !== oldVal) {
          changed.add(sig);
        }
      }
      propagate(changed);
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "batch_updates_two_signals_in_single_pass",
                            "args": [
                                {"price": 10, "qty": 2, "tax": 5},
                                [
                                    {"name": "sub", "op": "mul", "deps": ["price", "qty"]},
                                    {"name": "total", "op": "sum", "deps": ["sub", "tax"]},
                                ],
                                [
                                    {
                                        "type": "batch",
                                        "sets": [
                                            {"signal": "price", "value": 15},
                                            {"signal": "qty", "value": 4},
                                        ],
                                    }
                                ],
                            ],
                            "expected": {
                                "values": {"price": 15, "qty": 4, "tax": 5, "sub": 60, "total": 65},
                                "totalRecomputes": 2,
                                "recomputesByNode": {"sub": 1, "total": 1},
                            },
                        },
                        {
                            "name": "equality_short_circuit_skips_downstream",
                            "args": [
                                {"a": 2, "floor": 10, "mult": 3},
                                [
                                    {"name": "clamped", "op": "max", "deps": ["a", "floor"]},
                                    {"name": "scaled", "op": "mul", "deps": ["clamped", "mult"]},
                                ],
                                [
                                    {"type": "set", "signal": "a", "value": 7},
                                    {"type": "set", "signal": "a", "value": 12},
                                ],
                            ],
                            "expected": {
                                "values": {"a": 12, "floor": 10, "mult": 3, "clamped": 12, "scaled": 36},
                                "totalRecomputes": 3,
                                "recomputesByNode": {"clamped": 2, "scaled": 1},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "batch_reverting_signal_to_original_triggers_zero_recomputes",
                            "args": [
                                {"a": 5, "b": 2},
                                [{"name": "c", "op": "sum", "deps": ["a", "b"]}],
                                [
                                    {
                                        "type": "batch",
                                        "sets": [
                                            {"signal": "a", "value": 99},
                                            {"signal": "a", "value": 5},
                                        ],
                                    }
                                ],
                            ],
                            "expected": {
                                "values": {"a": 5, "b": 2, "c": 7},
                                "totalRecomputes": 0,
                                "recomputesByNode": {"c": 0},
                            },
                        },
                        {
                            "name": "diamond_one_branch_short_circuits_other_propagates",
                            "args": [
                                {"a": 2, "cap": 10},
                                [
                                    {"name": "b", "op": "max", "deps": ["a", "cap"]},
                                    {"name": "c", "op": "sum", "deps": ["a", "a"]},
                                    {"name": "d", "op": "sum", "deps": ["b", "c"]},
                                    {"name": "onlyB", "op": "mul", "deps": ["b", "cap"]},
                                ],
                                [{"type": "set", "signal": "a", "value": 4}],
                            ],
                            "expected": {
                                "values": {"a": 4, "cap": 10, "b": 10, "c": 8, "d": 18, "onlyB": 100},
                                "totalRecomputes": 3,
                                "recomputesByNode": {"b": 1, "c": 1, "d": 1, "onlyB": 0},
                            },
                        },
                        {
                            "name": "zero_multiplier_short_circuits_deep_chain",
                            "args": [
                                {"x": 3, "zero": 0, "offset": 5},
                                [
                                    {"name": "p", "op": "mul", "deps": ["x", "zero"]},
                                    {"name": "q", "op": "sum", "deps": ["p", "offset"]},
                                    {"name": "r", "op": "mul", "deps": ["q", "offset"]},
                                ],
                                [{"type": "set", "signal": "x", "value": 99}],
                            ],
                            "expected": {
                                "values": {"x": 99, "zero": 0, "offset": 5, "p": 0, "q": 5, "r": 25},
                                "totalRecomputes": 1,
                                "recomputesByNode": {"p": 1, "q": 0, "r": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(O * (V + E))", "space": "O(V + E)"},
                    "hint_ladder": [
                        "In a `batch`, record each touched signal's initial pre-batch value in a Map so you can check net equality after applying all writes in `sets`.",
                        "Seed `dirty` with ONLY the direct children of net-changed signals (do NOT pre-BFS all transitive descendants!).",
                        "Walk `topoOrder`: when a `dirty` node recomputes, add its direct children to `dirty` ONLY if `newVal !== values[name]`.",
                    ],
                    "hint_ladder_zh": [
                        "在 `batch` 中先记录被修改信号批前的原始值，批内全部写完后再对比净值是否变化。",
                        "初始只把净变更信号的**直接**子节点加入 `dirty` 集合，切勿提前 BFS 标脏整个子图。",
                        "沿 `topoOrder` 遍历 `dirty` 节点：重算后仅当 `newVal !== values[name]` 时才把它的直接子节点加入 `dirty`。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 6 (Senior): Stale-While-Revalidate Query Cache & Optimistic Rollback
    # =========================================================================
    {
        "slug": "frontend-query-cache-senior",
        "title": "Stale-While-Revalidate Query Cache & Optimistic Rollback",
        "domain": "frontend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Stale-While-Revalidate Query Cache & Optimistic Rollback",
            "title_zh": "SWR 数据查询缓存、依赖失效与乐观更新回滚",
            "domain": "frontend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Engineer a TanStack Query / SWR-style client data cache covering stale/gc lifecycle classification, hierarchical key-prefix invalidation with in-flight deduplication, and out-of-order optimistic mutation rollback.",
            "summary_zh": "实现类 SWR / TanStack Query 前端数据查询缓存核心：新鲜/过期/GC 淘汰状态机、层级 Query Key 前缀失效与在途请求去重，以及并发乱序下的乐观更新叠加与安全回滚。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "SWR / TanStack Query Cache Lifecycle & Request Deduplication",
                    "topic_zh": "SWR / TanStack Query 缓存生命周期与请求去重机制",
                    "prompt_en": "Explain the difference between `staleTime` and `gcTime` (formerly `cacheTime`) in TanStack Query / SWR. If five sibling components mount at the exact same tick calling `useQuery(['user', 42])`, how does the cache avoid firing five redundant HTTP requests?",
                    "prompt_zh": "对比 TanStack Query / SWR 中 `staleTime` 与 `gcTime`（旧称 `cacheTime`）的本质区别。当 5 个同级组件在同一渲染周期挂载并都调用 `useQuery(['user', 42])` 时，缓存层如何保证只发 1 次网络请求？",
                    "key_points": [
                        "`staleTime` controls freshness (whether cached data triggers a background revalidation); `gcTime` controls how long an entry with 0 active observers stays in memory before garbage collection",
                        "An active subscriber prevents GC even after `staleTime` expires; unsubscribing the last observer starts the `gcTime` countdown",
                        "In-flight deduplication stores the active Promise per canonical serialized query key so concurrent callers attach to the same request",
                        "Window focus / network reconnect refetches stale queries seamlessly while serving cached data immediately (stale-while-revalidate)",
                    ],
                    "follow_ups": [
                        "What race condition happens if a mutation invalidates `['users']` while an older GET `['users', 42]` is still in-flight?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Optimistic UI Rollback Under Concurrent Out-of-Order Mutations",
                    "topic_zh": "并发乱序变更下的乐观更新与安全回滚设计",
                    "prompt_en": "A user toggles 'Pin' (mutation M1) and clicks 'Like' (mutation M2) in quick succession. M2 succeeds first, then M1 fails. Why does a naive `previousSnapshot` rollback in `onError` corrupt the UI, and how do you architect safe concurrent optimistic updates?",
                    "prompt_zh": "用户连续点击“置顶”（变更 M1）和“点赞”（变更 M2），服务端先返回 M2 成功，随后 M1 失败。为什么在 `onError` 中直接把缓存恢复为 M1 发起前的 `previousSnapshot` 会导致数据错乱？你会如何设计安全的并发乐观更新模型？",
                    "key_points": [
                        "Naive full-snapshot restore on M1 failure overwrites M2's already-committed server update (`likes` reverts unexpectedly)",
                        "Separate confirmed `serverState` from an ordered queue of pending optimistic patches (`uiState = applyPending(serverState, pending)`)",
                        "Rolling back M1 simply removes M1 from `pending` and re-derives UI state from confirmed `serverState` plus remaining pending patches",
                        "Pair optimistic overlays with `cancelQueries` before mutating and `invalidateQueries` once the last concurrent mutation settles",
                    ],
                    "follow_ups": [
                        "How does React 19's `useOptimistic` hook conceptually mirror this confirmed-state + pending-overlay model?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Cache State Classifier (`fresh` / `stale` / `miss` / `gc-evicted`)",
                    "title_zh": "Part 1：缓存生命周期状态机（fresh / stale / miss / gc-evicted）",
                    "prompt_markdown_en": """### Background
A modern query cache tracks two independent timers per key:
- `staleTime`: how long cached data remains **fresh** after being written.
- `gcTime`: how long an **inactive** (0-subscriber) cached entry stays in memory before garbage collection evicts it.

### Problem Statement
Implement `simulateCacheLifecycle(staleTime, gcTime, ops)`:
- `staleTime` and `gcTime` are non-negative integers (ms).
- `ops` is a chronologically ordered array (non-decreasing integer `ts`) of operations:
  - `{ type: "subscribe", key: string, ts: number }`: increments active subscriber count for `key`. If `key` currently has a live cache entry, cancels its GC countdown (`inactiveSince = null`).
  - `{ type: "unsubscribe", key: string, ts: number }`: decrements active subscriber count for `key` (minimum `0`). If count reaches `0` and `key` has a live cache entry, starts its GC countdown (`inactiveSince = ts`).
  - `{ type: "set", key: string, data: any, ts: number }`: writes/overwrites the cache entry for `key` with `{ data, updatedAt: ts }` (clearing any previous GC-evicted status). If `key` currently has `0` subscribers, sets `inactiveSince = ts`; otherwise `inactiveSince = null`.
  - `{ type: "read", key: string, ts: number }`: inspects `key` at time `ts` and appends `{ key, ts, status, data }` to the output array.
- **Garbage Collection Rule**:
  - Before processing **every** operation at timestamp `ts`, evict any live cache entry where `subscribers === 0`, `inactiveSince !== null`, AND `ts - inactiveSince >= gcTime`, marking that key as **GC-evicted** (until a future `set` writes it again).
- **Read Classification**:
  - Live entry exists and `ts - updatedAt < staleTime` -> `status: "fresh"`, `data: entry.data`.
  - Live entry exists and `ts - updatedAt >= staleTime` -> `status: "stale"`, `data: entry.data`.
  - Entry was previously cached and evicted by GC (and not re-set since) -> `status: "gc-evicted"`, `data: null`.
  - Key was never written -> `status: "miss"`, `data: null`.
- Return the array of read results in chronological order.

### Example
```js
simulateCacheLifecycle(500, 2000, [
  { type: "subscribe", key: "k", ts: 0 },
  { type: "set", key: "k", data: 42, ts: 0 },
  { type: "read", key: "k", ts: 10000 },     // subscriber active -> "stale", 42
  { type: "unsubscribe", key: "k", ts: 10000 },
  { type: "read", key: "k", ts: 12000 },     // 12000 - 10000 >= 2000 -> "gc-evicted", null
]);
```""",
                    "prompt_markdown_zh": """### 业务背景
前端查询缓存为每个 Key 独立维护两个时间窗口：
- `staleTime`：数据写入后保持**新鲜（fresh）**的时长；
- `gcTime`：缓存条目变为**无订阅者（inactive）**后在内存中保留的最大时长，超时即被垃圾回收淘汰。

### 题目要求
实现 `simulateCacheLifecycle(staleTime, gcTime, ops)`：
- `staleTime` 与 `gcTime` 为非负整数（毫秒）；`ops` 按时间戳 `ts` 单调非递减排列：
  - `{ type: "subscribe", key, ts }`：`key` 的活跃订阅数 `+1`；若存在存活缓存条目则取消其 GC 倒计时（`inactiveSince = null`）。
  - `{ type: "unsubscribe", key, ts }`：订阅数 `-1`（下限 `0`）；若降至 `0` 且存在存活条目，则开启 GC 倒计时（`inactiveSince = ts`）。
  - `{ type: "set", key, data, ts }`：写入或覆盖缓存 `{ data, updatedAt: ts }`（清除曾经的 `gc-evicted` 标记）；若当前无订阅者则 `inactiveSince = ts`，否则 `null`。
  - `{ type: "read", key, ts }`：查询 `key` 当前状态并向结果数组追加 `{ key, ts, status, data }`。
- **垃圾回收时机**：在执行每条位于时刻 `ts` 的操作**之前**，先检查所有存活条目：若 `subscribers === 0` 且 `inactiveSince !== null` 且 `ts - inactiveSince >= gcTime`，立刻淘汰该条目并标记为已 GC 淘汰（直到下次 `set` 重新写入）。
- **状态分类**：
  - 存活且 `ts - updatedAt < staleTime` -> `"fresh"`，返回 `data`；
  - 存活且 `ts - updatedAt >= staleTime` -> `"stale"`，返回 `data`；
  - 曾写入并已被 GC 淘汰 -> `"gc-evicted"`，`data: null`；
  - 从未写入 -> `"miss"`，`data: null`。
- 返回所有 `read` 操作的结果列表。""",
                    "glossary_en": {
                        "staleTime": "Duration after `updatedAt` during which cached data is considered fresh (`ts - updatedAt < staleTime`).",
                        "gcTime": "Garbage-collection grace period starting when a query key's active observer count drops to zero.",
                    },
                    "glossary_zh": {
                        "新鲜时间 (staleTime)": "缓存写入后被视为 `fresh` 的有效窗口（严格小于 `staleTime`）。",
                        "回收时间 (gcTime)": "查询键失去全部活跃订阅者后，触发内存清理前的宽限等待时长。",
                    },
                    "reading_traps": [
                        "Run GC eviction BEFORE processing each operation at `ts`, so a `subscribe` arriving at `ts === inactiveSince + gcTime` cannot revive an already-expired entry",
                        "An active subscriber (`subscribers > 0`) prevents GC indefinitely — the entry becomes `stale` but never `gc-evicted`",
                        "When `staleTime === 0`, `ts - updatedAt < 0` is always false so entries are immediately `stale` (matching TanStack Query defaults)",
                    ],
                    "entry_function": {
                        "javascript": "simulateCacheLifecycle",
                        "typescript": "simulateCacheLifecycle",
                    },
                    "starter_code": {
                        "javascript": """function simulateCacheLifecycle(staleTime, gcTime, ops) {
  // Return array of { key, ts, status, data } for each read op
  return [];
}
""",
                        "typescript": """type CacheOp =
  | { type: "subscribe"; key: string; ts: number }
  | { type: "unsubscribe"; key: string; ts: number }
  | { type: "set"; key: string; data: any; ts: number }
  | { type: "read"; key: string; ts: number };

interface CacheReadResult {
  key: string;
  ts: number;
  status: "fresh" | "stale" | "miss" | "gc-evicted";
  data: any;
}

function simulateCacheLifecycle(
  staleTime: number,
  gcTime: number,
  ops: CacheOp[],
): CacheReadResult[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateCacheLifecycle(staleTime, gcTime, ops) {
  const subs = new Map();
  const entries = new Map();
  const evicted = new Set();
  const results = [];

  const runGc = (ts) => {
    for (const [k, entry] of entries.entries()) {
      const count = subs.get(k) || 0;
      if (count === 0 && entry.inactiveSince !== null && ts - entry.inactiveSince >= gcTime) {
        entries.delete(k);
        evicted.add(k);
      }
    }
  };

  for (const op of ops || []) {
    runGc(op.ts);

    if (op.type === "subscribe") {
      const next = (subs.get(op.key) || 0) + 1;
      subs.set(op.key, next);
      const entry = entries.get(op.key);
      if (entry) entry.inactiveSince = null;
    } else if (op.type === "unsubscribe") {
      const next = Math.max(0, (subs.get(op.key) || 0) - 1);
      subs.set(op.key, next);
      const entry = entries.get(op.key);
      if (next === 0 && entry) entry.inactiveSince = op.ts;
    } else if (op.type === "set") {
      evicted.delete(op.key);
      const active = (subs.get(op.key) || 0) > 0;
      entries.set(op.key, {
        data: op.data,
        updatedAt: op.ts,
        inactiveSince: active ? null : op.ts,
      });
    } else if (op.type === "read") {
      const entry = entries.get(op.key);
      if (entry) {
        const status = op.ts - entry.updatedAt < staleTime ? "fresh" : "stale";
        results.push({ key: op.key, ts: op.ts, status, data: entry.data });
      } else if (evicted.has(op.key)) {
        results.push({ key: op.key, ts: op.ts, status: "gc-evicted", data: null });
      } else {
        results.push({ key: op.key, ts: op.ts, status: "miss", data: null });
      }
    }
  }

  return results;
}
""",
                        "typescript": """type CacheOp =
  | { type: "subscribe"; key: string; ts: number }
  | { type: "unsubscribe"; key: string; ts: number }
  | { type: "set"; key: string; data: any; ts: number }
  | { type: "read"; key: string; ts: number };

interface CacheReadResult {
  key: string;
  ts: number;
  status: "fresh" | "stale" | "miss" | "gc-evicted";
  data: any;
}

interface CacheEntry {
  data: any;
  updatedAt: number;
  inactiveSince: number | null;
}

function simulateCacheLifecycle(
  staleTime: number,
  gcTime: number,
  ops: CacheOp[],
): CacheReadResult[] {
  const subs = new Map<string, number>();
  const entries = new Map<string, CacheEntry>();
  const evicted = new Set<string>();
  const results: CacheReadResult[] = [];

  const runGc = (ts: number): void => {
    for (const [k, entry] of entries.entries()) {
      const count = subs.get(k) || 0;
      if (count === 0 && entry.inactiveSince !== null && ts - entry.inactiveSince >= gcTime) {
        entries.delete(k);
        evicted.add(k);
      }
    }
  };

  for (const op of ops || []) {
    runGc(op.ts);

    if (op.type === "subscribe") {
      const next = (subs.get(op.key) || 0) + 1;
      subs.set(op.key, next);
      const entry = entries.get(op.key);
      if (entry) entry.inactiveSince = null;
    } else if (op.type === "unsubscribe") {
      const next = Math.max(0, (subs.get(op.key) || 0) - 1);
      subs.set(op.key, next);
      const entry = entries.get(op.key);
      if (next === 0 && entry) entry.inactiveSince = op.ts;
    } else if (op.type === "set") {
      evicted.delete(op.key);
      const active = (subs.get(op.key) || 0) > 0;
      entries.set(op.key, {
        data: op.data,
        updatedAt: op.ts,
        inactiveSince: active ? null : op.ts,
      });
    } else if (op.type === "read") {
      const entry = entries.get(op.key);
      if (entry) {
        const status = op.ts - entry.updatedAt < staleTime ? "fresh" : "stale";
        results.push({ key: op.key, ts: op.ts, status, data: entry.data });
      } else if (evicted.has(op.key)) {
        results.push({ key: op.key, ts: op.ts, status: "gc-evicted", data: null });
      } else {
        results.push({ key: op.key, ts: op.ts, status: "miss", data: null });
      }
    }
  }

  return results;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "miss_fresh_and_stale_boundaries",
                            "args": [
                                1000,
                                5000,
                                [
                                    {"type": "read", "key": "u1", "ts": 0},
                                    {"type": "subscribe", "key": "u1", "ts": 10},
                                    {"type": "set", "key": "u1", "data": {"name": "Ada"}, "ts": 100},
                                    {"type": "read", "key": "u1", "ts": 1099},
                                    {"type": "read", "key": "u1", "ts": 1100},
                                ],
                            ],
                            "expected": [
                                {"key": "u1", "ts": 0, "status": "miss", "data": None},
                                {"key": "u1", "ts": 1099, "status": "fresh", "data": {"name": "Ada"}},
                                {"key": "u1", "ts": 1100, "status": "stale", "data": {"name": "Ada"}},
                            ],
                        },
                        {
                            "name": "active_subscriber_blocks_gc_until_unsubscribe",
                            "args": [
                                500,
                                2000,
                                [
                                    {"type": "subscribe", "key": "k", "ts": 0},
                                    {"type": "set", "key": "k", "data": 42, "ts": 0},
                                    {"type": "read", "key": "k", "ts": 10000},
                                    {"type": "unsubscribe", "key": "k", "ts": 10000},
                                    {"type": "read", "key": "k", "ts": 11999},
                                    {"type": "read", "key": "k", "ts": 12000},
                                ],
                            ],
                            "expected": [
                                {"key": "k", "ts": 10000, "status": "stale", "data": 42},
                                {"key": "k", "ts": 11999, "status": "stale", "data": 42},
                                {"key": "k", "ts": 12000, "status": "gc-evicted", "data": None},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "resubscribe_before_gc_cancels_eviction",
                            "args": [
                                100,
                                1000,
                                [
                                    {"type": "set", "key": "k", "data": "v1", "ts": 0},
                                    {"type": "subscribe", "key": "k", "ts": 900},
                                    {"type": "read", "key": "k", "ts": 5000},
                                ],
                            ],
                            "expected": [
                                {"key": "k", "ts": 5000, "status": "stale", "data": "v1"},
                            ],
                        },
                        {
                            "name": "exact_gc_boundary_evicts_before_subscribe_and_reset_recovers",
                            "args": [
                                100,
                                1000,
                                [
                                    {"type": "set", "key": "k", "data": "v1", "ts": 0},
                                    {"type": "subscribe", "key": "k", "ts": 1000},
                                    {"type": "read", "key": "k", "ts": 1000},
                                    {"type": "set", "key": "k", "data": "v2", "ts": 1200},
                                    {"type": "read", "key": "k", "ts": 1250},
                                ],
                            ],
                            "expected": [
                                {"key": "k", "ts": 1000, "status": "gc-evicted", "data": None},
                                {"key": "k", "ts": 1250, "status": "fresh", "data": "v2"},
                            ],
                        },
                        {
                            "name": "zero_stale_time_immediately_stale",
                            "args": [
                                0,
                                1000,
                                [
                                    {"type": "set", "key": "now", "data": True, "ts": 50},
                                    {"type": "read", "key": "now", "ts": 50},
                                ],
                            ],
                            "expected": [
                                {"key": "now", "ts": 50, "status": "stale", "data": True},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(O * K)", "space": "O(K)"},
                    "hint_ladder": [
                        "Track `subs` (`Map<string, number>`), live `entries` (`Map<string, { data, updatedAt, inactiveSince }>`), and an `evicted` `Set<string>`.",
                        "Run a `runGc(op.ts)` sweep at the start of every operation to evict inactive entries with `ts - inactiveSince >= gcTime`.",
                        "Keep `inactiveSince = null` whenever `subs > 0`; set it to `op.ts` when `set` runs with 0 subscribers or when `unsubscribe` drops count to 0.",
                    ],
                    "hint_ladder_zh": [
                        "分别维护订阅计数 `subs`、存活条目 `entries` 和已回收键集合 `evicted`。",
                        "在执行每条操作前先调用 `runGc(op.ts)`，清理所有无订阅且 `ts - inactiveSince >= gcTime` 的条目。",
                        "只要活跃订阅数大于 0 就将 `inactiveSince` 置为 `null`；归零或无订阅写入时记为 `op.ts`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Hierarchical Prefix Invalidation & In-Flight Deduplication",
                    "title_zh": "Part 2：层级前缀失效与在途请求去重追踪",
                    "prompt_markdown_en": """### Problem Statement
Query keys in TanStack Query are hierarchical tuples such as `["users", "42", "posts"]`. Mutations invalidate entire subtrees by prefix (e.g., invalidating `["users"]`), while concurrent reads for the same key share a single in-flight network request.

Implement `simulateQueryDedupeAndInvalidate(ops)`:
- Each `queryKey` is an array of non-empty strings (containing no `"/"`). Canonical string key = `queryKey.join("/")`.
- **Segment Prefix Match**: `prefix` matches `queryKey` iff `prefix.length <= queryKey.length` and `prefix[i] === queryKey[i]` for every `0 <= i < prefix.length` (note: empty prefix `[]` matches ALL keys, while `["user"]` does **NOT** match `["users", "1"]`!).
- Process each operation in `ops` sequentially:
  - `{ type: "fetch", queryKey: string[], requestId: string }`:
    1. If `cache[k]` exists AND `cache[k].stale === false` -> log `{ requestId, action: "cache-hit" }` (no network call).
    2. Else if an in-flight request already exists for `k` -> log `{ requestId, action: "deduped" }` (joins existing in-flight request).
    3. Else -> start an in-flight request for `k` (`invalidatedWhileInFlight: false`), increment `networkFetches`, and log `{ requestId, action: "network-fetch" }`.
  - `{ type: "resolve", queryKey: string[], data: any }`:
    - If an in-flight request exists for `k`: remove it from `inFlight` and write `cache[k] = { data, stale: inFlightEntry.invalidatedWhileInFlight }`. (If no in-flight request exists for `k`, no-op.)
  - `{ type: "invalidate", prefix: string[] }`:
    - For every cached entry whose `queryKey` starts with `prefix`: set `entry.stale = true`.
    - For every currently **in-flight** request whose `queryKey` starts with `prefix`: set `inFlightEntry.invalidatedWhileInFlight = true` (so when that older request eventually resolves, its cached value is marked `stale: true` and the next fetch will refresh it!).
- Return `{ networkFetches, events, cache }` where `cache` maps canonical string keys (`queryKey.join("/")`) to `{ data, stale }`.

### Example
```js
simulateQueryDedupeAndInvalidate([
  { type: "fetch", queryKey: ["users", "1"], requestId: "r1" },
  { type: "fetch", queryKey: ["users", "1"], requestId: "r2" },
  { type: "resolve", queryKey: ["users", "1"], data: { id: 1 } },
  { type: "fetch", queryKey: ["users", "1"], requestId: "r3" },
]);
// networkFetches: 1, events: [network-fetch, deduped, cache-hit], cache: { "users/1": { data: { id: 1 }, stale: false } }
```""",
                    "prompt_markdown_zh": """### 题目要求
TanStack Query 使用层级数组作为查询键（如 `["users", "42", "posts"]`），既支持按前缀批量失效整棵子树，也支持对同一 Key 的并发在途请求自动去重。

实现 `simulateQueryDedupeAndInvalidate(ops)`：
- 每个 `queryKey` 为不含 `"/"` 的字符串数组，规范化字符串键为 `queryKey.join("/")`。
- **段级前缀匹配**：`prefix` 匹配 `queryKey` 当且仅当 `prefix.length <= queryKey.length` 且逐段严格相等（空前缀 `[]` 匹配全部键；`["user"]` **不匹配** `["users", "1"]`！）。
- 按序模拟每条操作：
  - `{ type: "fetch", queryKey, requestId }`：
    1. 若缓存命中且 `stale === false` -> 记录 `{ requestId, action: "cache-hit" }`；
    2. 否则若该键已有在途请求 -> 记录 `{ requestId, action: "deduped" }`；
    3. 否则发起新在途请求（`invalidatedWhileInFlight: false`），`networkFetches++`，记录 `{ requestId, action: "network-fetch" }`。
  - `{ type: "resolve", queryKey, data }`：结束该键在途请求（若存在），写入缓存 `{ data, stale: inFlightEntry.invalidatedWhileInFlight }`。
  - `{ type: "invalidate", prefix }`：将所有匹配 `prefix` 的缓存条目标记 `stale = true`，并将所有匹配 `prefix` 的**在途请求**标记 `invalidatedWhileInFlight = true`（保证旧响应落盘后仍视为过期，下次读取会重新拉取）。
- 返回 `{ networkFetches, events, cache }`，其中 `cache` 键为 `queryKey.join("/")`，值为 `{ data, stale }`。""",
                    "glossary_en": {
                        "in-flight deduplication": "Coalescing concurrent fetches for the same query key onto one active network promise.",
                        "prefix invalidation": "Marking all cached or in-flight queries sharing a leading key tuple prefix as stale.",
                    },
                    "glossary_zh": {
                        "在途去重 (In-Flight Deduplication)": "多个组件同时请求同一 Query Key 时复用同一个在途网络请求。",
                        "前缀失效 (Prefix Invalidation)": "按数组层级前缀批量将整组关联查询标记为过期（stale）。",
                    },
                    "reading_traps": [
                        "Match prefixes segment-by-segment on the string array, NEVER with `keyStr.startsWith(prefixStr)` (`['user']` must NOT match `['users', '1']`)",
                        "An invalidation while a request is in-flight marks that in-flight request `staleOnResolve = true` so its eventual response lands as `stale: true`",
                        "An empty prefix `[]` matches every cached and in-flight query key",
                    ],
                    "entry_function": {
                        "javascript": "simulateQueryDedupeAndInvalidate",
                        "typescript": "simulateQueryDedupeAndInvalidate",
                    },
                    "starter_code": {
                        "javascript": """function simulateQueryDedupeAndInvalidate(ops) {
  // Return { networkFetches, events, cache }
  return { networkFetches: 0, events: [], cache: {} };
}
""",
                        "typescript": """type QueryDedupeOp =
  | { type: "fetch"; queryKey: string[]; requestId: string }
  | { type: "resolve"; queryKey: string[]; data: any }
  | { type: "invalidate"; prefix: string[] };

interface QueryDedupeResult {
  networkFetches: number;
  events: Array<{ requestId: string; action: "cache-hit" | "deduped" | "network-fetch" }>;
  cache: Record<string, { data: any; stale: boolean }>;
}

function simulateQueryDedupeAndInvalidate(ops: QueryDedupeOp[]): QueryDedupeResult {
  return { networkFetches: 0, events: [], cache: {} };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateQueryDedupeAndInvalidate(ops) {
  const cacheMap = new Map();
  const inFlight = new Map();
  const events = [];
  let networkFetches = 0;

  const isPrefix = (prefix, keyParts) => {
    if (prefix.length > keyParts.length) return false;
    for (let i = 0; i < prefix.length; i++) {
      if (prefix[i] !== keyParts[i]) return false;
    }
    return true;
  };

  for (const op of ops || []) {
    if (op.type === "fetch") {
      const k = op.queryKey.join("/");
      const cached = cacheMap.get(k);
      if (cached && !cached.stale) {
        events.push({ requestId: op.requestId, action: "cache-hit" });
      } else if (inFlight.has(k)) {
        events.push({ requestId: op.requestId, action: "deduped" });
      } else {
        inFlight.set(k, { keyParts: op.queryKey.slice(), invalidatedWhileInFlight: false });
        networkFetches += 1;
        events.push({ requestId: op.requestId, action: "network-fetch" });
      }
    } else if (op.type === "resolve") {
      const k = op.queryKey.join("/");
      const flight = inFlight.get(k);
      if (!flight) continue;
      inFlight.delete(k);
      cacheMap.set(k, {
        keyParts: flight.keyParts,
        data: op.data,
        stale: flight.invalidatedWhileInFlight,
      });
    } else if (op.type === "invalidate") {
      for (const entry of cacheMap.values()) {
        if (isPrefix(op.prefix, entry.keyParts)) {
          entry.stale = true;
        }
      }
      for (const flight of inFlight.values()) {
        if (isPrefix(op.prefix, flight.keyParts)) {
          flight.invalidatedWhileInFlight = true;
        }
      }
    }
  }

  const cache = {};
  for (const [k, entry] of cacheMap.entries()) {
    cache[k] = { data: entry.data, stale: entry.stale };
  }

  return { networkFetches, events, cache };
}
""",
                        "typescript": """type QueryDedupeOp =
  | { type: "fetch"; queryKey: string[]; requestId: string }
  | { type: "resolve"; queryKey: string[]; data: any }
  | { type: "invalidate"; prefix: string[] };

interface QueryDedupeResult {
  networkFetches: number;
  events: Array<{ requestId: string; action: "cache-hit" | "deduped" | "network-fetch" }>;
  cache: Record<string, { data: any; stale: boolean }>;
}

function simulateQueryDedupeAndInvalidate(ops: QueryDedupeOp[]): QueryDedupeResult {
  const cacheMap = new Map<string, { keyParts: string[]; data: any; stale: boolean }>();
  const inFlight = new Map<string, { keyParts: string[]; invalidatedWhileInFlight: boolean }>();
  const events: Array<{ requestId: string; action: "cache-hit" | "deduped" | "network-fetch" }> = [];
  let networkFetches = 0;

  const isPrefix = (prefix: string[], keyParts: string[]): boolean => {
    if (prefix.length > keyParts.length) return false;
    for (let i = 0; i < prefix.length; i++) {
      if (prefix[i] !== keyParts[i]) return false;
    }
    return true;
  };

  for (const op of ops || []) {
    if (op.type === "fetch") {
      const k = op.queryKey.join("/");
      const cached = cacheMap.get(k);
      if (cached && !cached.stale) {
        events.push({ requestId: op.requestId, action: "cache-hit" });
      } else if (inFlight.has(k)) {
        events.push({ requestId: op.requestId, action: "deduped" });
      } else {
        inFlight.set(k, { keyParts: op.queryKey.slice(), invalidatedWhileInFlight: false });
        networkFetches += 1;
        events.push({ requestId: op.requestId, action: "network-fetch" });
      }
    } else if (op.type === "resolve") {
      const k = op.queryKey.join("/");
      const flight = inFlight.get(k);
      if (!flight) continue;
      inFlight.delete(k);
      cacheMap.set(k, {
        keyParts: flight.keyParts,
        data: op.data,
        stale: flight.invalidatedWhileInFlight,
      });
    } else if (op.type === "invalidate") {
      for (const entry of cacheMap.values()) {
        if (isPrefix(op.prefix, entry.keyParts)) {
          entry.stale = true;
        }
      }
      for (const flight of inFlight.values()) {
        if (isPrefix(op.prefix, flight.keyParts)) {
          flight.invalidatedWhileInFlight = true;
        }
      }
    }
  }

  const cache: Record<string, { data: any; stale: boolean }> = {};
  for (const [k, entry] of cacheMap.entries()) {
    cache[k] = { data: entry.data, stale: entry.stale };
  }

  return { networkFetches, events, cache };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "concurrent_fetches_dedupe_then_hit_cache",
                            "args": [
                                [
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r1"},
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r2"},
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r3"},
                                    {"type": "resolve", "queryKey": ["users", "1"], "data": {"id": 1}},
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r4"},
                                ]
                            ],
                            "expected": {
                                "networkFetches": 1,
                                "events": [
                                    {"requestId": "r1", "action": "network-fetch"},
                                    {"requestId": "r2", "action": "deduped"},
                                    {"requestId": "r3", "action": "deduped"},
                                    {"requestId": "r4", "action": "cache-hit"},
                                ],
                                "cache": {"users/1": {"data": {"id": 1}, "stale": False}},
                            },
                        },
                        {
                            "name": "prefix_invalidation_targets_matching_subtree_only",
                            "args": [
                                [
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r1"},
                                    {"type": "resolve", "queryKey": ["users", "1"], "data": "u1"},
                                    {"type": "fetch", "queryKey": ["users", "1", "posts"], "requestId": "r2"},
                                    {"type": "resolve", "queryKey": ["users", "1", "posts"], "data": ["p1"]},
                                    {"type": "fetch", "queryKey": ["settings"], "requestId": "r3"},
                                    {"type": "resolve", "queryKey": ["settings"], "data": {"dark": True}},
                                    {"type": "invalidate", "prefix": ["users"]},
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r4"},
                                    {"type": "fetch", "queryKey": ["settings"], "requestId": "r5"},
                                    {"type": "resolve", "queryKey": ["users", "1"], "data": "u1-v2"},
                                ]
                            ],
                            "expected": {
                                "networkFetches": 4,
                                "events": [
                                    {"requestId": "r1", "action": "network-fetch"},
                                    {"requestId": "r2", "action": "network-fetch"},
                                    {"requestId": "r3", "action": "network-fetch"},
                                    {"requestId": "r4", "action": "network-fetch"},
                                    {"requestId": "r5", "action": "cache-hit"},
                                ],
                                "cache": {
                                    "users/1": {"data": "u1-v2", "stale": False},
                                    "users/1/posts": {"data": ["p1"], "stale": True},
                                    "settings": {"data": {"dark": True}, "stale": False},
                                },
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "invalidate_while_in_flight_marks_resolved_entry_stale",
                            "args": [
                                [
                                    {"type": "fetch", "queryKey": ["orders", "7"], "requestId": "r1"},
                                    {"type": "invalidate", "prefix": ["orders"]},
                                    {"type": "resolve", "queryKey": ["orders", "7"], "data": {"status": "old"}},
                                    {"type": "fetch", "queryKey": ["orders", "7"], "requestId": "r2"},
                                    {"type": "resolve", "queryKey": ["orders", "7"], "data": {"status": "new"}},
                                ]
                            ],
                            "expected": {
                                "networkFetches": 2,
                                "events": [
                                    {"requestId": "r1", "action": "network-fetch"},
                                    {"requestId": "r2", "action": "network-fetch"},
                                ],
                                "cache": {"orders/7": {"data": {"status": "new"}, "stale": False}},
                            },
                        },
                        {
                            "name": "segment_prefix_boundary_does_not_match_partial_word",
                            "args": [
                                [
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r1"},
                                    {"type": "resolve", "queryKey": ["users", "1"], "data": "ada"},
                                    {"type": "invalidate", "prefix": ["user"]},
                                    {"type": "fetch", "queryKey": ["users", "1"], "requestId": "r2"},
                                ]
                            ],
                            "expected": {
                                "networkFetches": 1,
                                "events": [
                                    {"requestId": "r1", "action": "network-fetch"},
                                    {"requestId": "r2", "action": "cache-hit"},
                                ],
                                "cache": {"users/1": {"data": "ada", "stale": False}},
                            },
                        },
                        {
                            "name": "empty_prefix_invalidates_all_keys",
                            "args": [
                                [
                                    {"type": "fetch", "queryKey": ["a"], "requestId": "r1"},
                                    {"type": "resolve", "queryKey": ["a"], "data": 1},
                                    {"type": "fetch", "queryKey": ["b", "c"], "requestId": "r2"},
                                    {"type": "resolve", "queryKey": ["b", "c"], "data": 2},
                                    {"type": "invalidate", "prefix": []},
                                ]
                            ],
                            "expected": {
                                "networkFetches": 2,
                                "events": [
                                    {"requestId": "r1", "action": "network-fetch"},
                                    {"requestId": "r2", "action": "network-fetch"},
                                ],
                                "cache": {
                                    "a": {"data": 1, "stale": True},
                                    "b/c": {"data": 2, "stale": True},
                                },
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(O * K * D)", "space": "O(K * D)"},
                    "hint_ladder": [
                        "Store the original `keyParts` array alongside each cached and in-flight entry so prefix matching compares array segments directly.",
                        "On `fetch`, check in exact order: fresh cache (`!stale`) -> `inFlight.has(k)` -> start new fetch.",
                        "On `invalidate`, mark both matching cached entries (`stale = true`) and matching in-flight entries (`invalidatedWhileInFlight = true`).",
                    ],
                    "hint_ladder_zh": [
                        "在缓存和在途表项中同时保存原始数组 `keyParts`，按数组逐段比较前缀。",
                        "处理 `fetch` 时严格按顺序判断：新鲜缓存命中 -> 在途去重 -> 发起新请求。",
                        "处理 `invalidate` 时，不仅要标脏已缓存项，还要给匹配前缀的在途请求打上 `invalidatedWhileInFlight` 标记。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Optimistic Mutation Stack & Out-of-Order Rollback",
                    "title_zh": "Part 3：并发乐观更新叠加与乱序回滚引擎",
                    "prompt_markdown_en": """### Problem Statement
To keep UIs instant under concurrent edits, optimistic mutations should **not** mutate confirmed server state directly. Instead, maintain confirmed `serverState` separately from an ordered queue of pending optimistic overlays, deriving `uiState` by replaying all remaining pending overlays on top of `serverState`.

Implement `simulateOptimisticMutations(initialState, ops)`:
- Initialize `serverState` as a shallow copy of `initialState` (do not mutate caller's object), `pending = []`, and `snapshots = []`.
- **Derived UI State**: `deriveUi()` starts with `{ ...serverState }` and applies `Object.assign(ui, m.patch)` for every pending mutation `m` in submission order.
- Process each operation in `ops` sequentially:
  - `{ type: "mutate", id: string, patch: Record<string, any> }`: append `{ id, patch }` to `pending`.
  - `{ type: "succeed", id: string, serverPatch?: Record<string, any> }`: find and remove the pending mutation with `id` (no-op if not found). Merge `serverPatch !== undefined ? serverPatch : mutation.patch` into `serverState` (`Object.assign(serverState, appliedPatch)`). Remaining pending mutations stay in `pending` and continue overlaying on top of the updated `serverState`.
  - `{ type: "fail", id: string }`: remove the pending mutation with `id` from `pending` (no-op if not found) **without** modifying `serverState`! Because `uiState` is recomputed from `serverState` + remaining `pending`, failed optimistic edits roll back cleanly without wiping out other succeeded or still-pending mutations.
  - `{ type: "snapshot" }`: push the current `deriveUi()` object onto `snapshots`.
- Return `{ serverState, uiState: deriveUi(), pendingIds: pending.map(m => m.id), snapshots }`.

### Example
```js
// initial: { title: "v0", likes: 10, pinned: false }
// mutate m1 { title: "v1" }, mutate m2 { likes: 11, pinned: true }
// succeed m2 -> serverState gets likes:11, pinned:true
// fail m1 -> title rolls back to "v0", while likes:11 and pinned:true stay intact!
```""",
                    "prompt_markdown_zh": """### 题目要求
在高并发交互下，若乐观更新直接覆写缓存并在失败时回退旧快照，并发乱序返回会互相踩踏覆盖。正确架构是将**已确认的服务端状态 `serverState`** 与**有序的待确认乐观变更队列 `pending`** 分离，每次实时派生 `uiState`。

实现 `simulateOptimisticMutations(initialState, ops)`：
- 初始化 `serverState = { ...initialState }`（不修改入参）、`pending = []`、`snapshots = []`。
- **视图派生规则 `deriveUi()`**：从 `{ ...serverState }` 出发，按提交顺序将 `pending` 中每条乐观变更的 `patch` 依次浅合并覆盖得到当前 UI 状态。
- 依次处理 `ops`：
  - `{ type: "mutate", id, patch }`：将 `{ id, patch }` 追加到 `pending` 队尾。
  - `{ type: "succeed", id, serverPatch? }`：从 `pending` 中查找并移除 `id`（不存在则忽略）；将 `serverPatch !== undefined ? serverPatch : mutation.patch` 合并进 `serverState`；其余未决乐观变更继续叠加在最新 `serverState` 之上。
  - `{ type: "fail", id }`：仅从 `pending` 中移除 `id`（不存在则忽略），**不动 `serverState`**，从而无损撤销该失败变更且保留其他已成功或仍在途的更新。
  - `{ type: "snapshot" }`：将当前 `deriveUi()` 快照追加到 `snapshots`。
- 返回 `{ serverState, uiState: deriveUi(), pendingIds, snapshots }`。""",
                    "glossary_en": {
                        "optimistic overlay": "A provisional client-side patch layered on top of confirmed server state until its mutation settles.",
                        "out-of-order settle": "When a later mutation completes on the server before an earlier in-flight mutation succeeds or fails.",
                    },
                    "glossary_zh": {
                        "乐观叠加层 (Optimistic Overlay)": "变更尚未落库前临时叠加在已确认服务端状态之上的客户端补丁。",
                        "乱序完成 (Out-of-Order Settle)": "后发起的变更请求先于早先请求返回成功或失败的并发时序场景。",
                    },
                    "reading_traps": [
                        "Never mutate `serverState` during `mutate` or `fail` — only `succeed` updates `serverState`",
                        "Preserve submission order in `pending` so newer pending patches override older pending patches on overlapping keys",
                        "If `succeed` supplies a `serverPatch` (e.g., canonicalized value or extra server fields), apply `serverPatch` instead of the optimistic `patch`",
                    ],
                    "entry_function": {
                        "javascript": "simulateOptimisticMutations",
                        "typescript": "simulateOptimisticMutations",
                    },
                    "starter_code": {
                        "javascript": """function simulateOptimisticMutations(initialState, ops) {
  // Return { serverState, uiState, pendingIds, snapshots }
  return { serverState: {}, uiState: {}, pendingIds: [], snapshots: [] };
}
""",
                        "typescript": """type OptimisticOp =
  | { type: "mutate"; id: string; patch: Record<string, any> }
  | { type: "succeed"; id: string; serverPatch?: Record<string, any> }
  | { type: "fail"; id: string }
  | { type: "snapshot" };

interface OptimisticResult {
  serverState: Record<string, any>;
  uiState: Record<string, any>;
  pendingIds: string[];
  snapshots: Array<Record<string, any>>;
}

function simulateOptimisticMutations(
  initialState: Record<string, any>,
  ops: OptimisticOp[],
): OptimisticResult {
  return { serverState: {}, uiState: {}, pendingIds: [], snapshots: [] };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function simulateOptimisticMutations(initialState, ops) {
  const serverState = Object.assign({}, initialState);
  const pending = [];
  const snapshots = [];

  const deriveUi = () => {
    const ui = Object.assign({}, serverState);
    for (const m of pending) {
      Object.assign(ui, m.patch);
    }
    return ui;
  };

  for (const op of ops || []) {
    if (op.type === "mutate") {
      pending.push({ id: op.id, patch: Object.assign({}, op.patch) });
    } else if (op.type === "succeed") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      const patchToCommit = op.serverPatch !== undefined ? op.serverPatch : removed.patch;
      Object.assign(serverState, patchToCommit);
    } else if (op.type === "fail") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx !== -1) pending.splice(idx, 1);
    } else if (op.type === "snapshot") {
      snapshots.push(deriveUi());
    }
  }

  return {
    serverState,
    uiState: deriveUi(),
    pendingIds: pending.map((m) => m.id),
    snapshots,
  };
}
""",
                        "typescript": """type OptimisticOp =
  | { type: "mutate"; id: string; patch: Record<string, any> }
  | { type: "succeed"; id: string; serverPatch?: Record<string, any> }
  | { type: "fail"; id: string }
  | { type: "snapshot" };

interface OptimisticResult {
  serverState: Record<string, any>;
  uiState: Record<string, any>;
  pendingIds: string[];
  snapshots: Array<Record<string, any>>;
}

function simulateOptimisticMutations(
  initialState: Record<string, any>,
  ops: OptimisticOp[],
): OptimisticResult {
  const serverState: Record<string, any> = Object.assign({}, initialState);
  const pending: Array<{ id: string; patch: Record<string, any> }> = [];
  const snapshots: Array<Record<string, any>> = [];

  const deriveUi = (): Record<string, any> => {
    const ui: Record<string, any> = Object.assign({}, serverState);
    for (const m of pending) {
      Object.assign(ui, m.patch);
    }
    return ui;
  };

  for (const op of ops || []) {
    if (op.type === "mutate") {
      pending.push({ id: op.id, patch: Object.assign({}, op.patch) });
    } else if (op.type === "succeed") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      const patchToCommit = op.serverPatch !== undefined ? op.serverPatch : removed.patch;
      Object.assign(serverState, patchToCommit);
    } else if (op.type === "fail") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx !== -1) pending.splice(idx, 1);
    } else if (op.type === "snapshot") {
      snapshots.push(deriveUi());
    }
  }

  return {
    serverState,
    uiState: deriveUi(),
    pendingIds: pending.map((m) => m.id),
    snapshots,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "out_of_order_settle_rollback_preserves_committed_mutation",
                            "args": [
                                {"title": "v0", "likes": 10, "pinned": False},
                                [
                                    {"type": "mutate", "id": "m1", "patch": {"title": "v1"}},
                                    {"type": "mutate", "id": "m2", "patch": {"likes": 11, "pinned": True}},
                                    {"type": "snapshot"},
                                    {"type": "succeed", "id": "m2"},
                                    {"type": "fail", "id": "m1"},
                                    {"type": "snapshot"},
                                ],
                            ],
                            "expected": {
                                "serverState": {"title": "v0", "likes": 11, "pinned": True},
                                "uiState": {"title": "v0", "likes": 11, "pinned": True},
                                "pendingIds": [],
                                "snapshots": [
                                    {"title": "v1", "likes": 11, "pinned": True},
                                    {"title": "v0", "likes": 11, "pinned": True},
                                ],
                            },
                        },
                        {
                            "name": "overlapping_field_pending_rollback_preserves_later_overlay",
                            "args": [
                                {"status": "draft"},
                                [
                                    {"type": "mutate", "id": "m1", "patch": {"status": "review"}},
                                    {"type": "mutate", "id": "m2", "patch": {"status": "published"}},
                                    {"type": "fail", "id": "m1"},
                                    {"type": "snapshot"},
                                    {"type": "fail", "id": "m2"},
                                    {"type": "snapshot"},
                                ],
                            ],
                            "expected": {
                                "serverState": {"status": "draft"},
                                "uiState": {"status": "draft"},
                                "pendingIds": [],
                                "snapshots": [
                                    {"status": "published"},
                                    {"status": "draft"},
                                ],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "canonical_server_patch_and_remaining_pending_overlay",
                            "args": [
                                {"count": 1, "tag": "a"},
                                [
                                    {"type": "mutate", "id": "m1", "patch": {"count": 2}},
                                    {"type": "mutate", "id": "m2", "patch": {"tag": "b"}},
                                    {"type": "succeed", "id": "m1", "serverPatch": {"count": 5, "synced": True}},
                                    {"type": "snapshot"},
                                ],
                            ],
                            "expected": {
                                "serverState": {"count": 5, "tag": "a", "synced": True},
                                "uiState": {"count": 5, "tag": "b", "synced": True},
                                "pendingIds": ["m2"],
                                "snapshots": [{"count": 5, "tag": "b", "synced": True}],
                            },
                        },
                        {
                            "name": "unknown_mutation_ids_are_safe_noops",
                            "args": [
                                {"x": 1},
                                [
                                    {"type": "succeed", "id": "ghost"},
                                    {"type": "fail", "id": "ghost"},
                                    {"type": "mutate", "id": "m1", "patch": {"x": 2}},
                                    {"type": "fail", "id": "m1"},
                                    {"type": "fail", "id": "m1"},
                                ],
                            ],
                            "expected": {
                                "serverState": {"x": 1},
                                "uiState": {"x": 1},
                                "pendingIds": [],
                                "snapshots": [],
                            },
                        },
                        {
                            "name": "pending_overlay_overrides_confirmed_server_until_settled",
                            "args": [
                                {"name": "old"},
                                [
                                    {"type": "mutate", "id": "m1", "patch": {"name": "v1"}},
                                    {"type": "mutate", "id": "m2", "patch": {"name": "v2"}},
                                    {"type": "succeed", "id": "m1", "serverPatch": {"name": "v1-server"}},
                                    {"type": "snapshot"},
                                    {"type": "fail", "id": "m2"},
                                    {"type": "snapshot"},
                                ],
                            ],
                            "expected": {
                                "serverState": {"name": "v1-server"},
                                "uiState": {"name": "v1-server"},
                                "pendingIds": [],
                                "snapshots": [{"name": "v2"}, {"name": "v1-server"}],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(O * P)", "space": "O(P + S)"},
                    "hint_ladder": [
                        "Keep `serverState` strictly for confirmed server results, and store unconfirmed optimistic mutations in an ordered `pending` array.",
                        "Write a small `deriveUi()` helper that shallow-clones `serverState` and replays every `m.patch` in `pending` in order.",
                        "On `succeed`, splice the entry out of `pending` and merge `op.serverPatch ?? entry.patch` into `serverState`; on `fail`, simply splice it out of `pending`.",
                    ],
                    "hint_ladder_zh": [
                        "将已确认的 `serverState` 与待确认队列 `pending` 严格分离，绝不在 `mutate` 时改写 `serverState`。",
                        "封装 `deriveUi()`：先浅拷贝 `serverState`，再按提交顺序把 `pending` 中所有 `patch` 依次合并覆盖。",
                        "`succeed` 时移出 `pending` 并将 `serverPatch ?? entry.patch` 写入 `serverState`；`fail` 时只需从 `pending` 移出即可自动干净回滚。",
                    ],
                },
            ],
        },
    },
    # =========================================================================
    # FRONTEND EXTRA 7 (Senior): Responsive Dashboard Grid Packer & Collision Resolver
    # =========================================================================
    {
        "slug": "frontend-layout-flexbox-senior",
        "title": "Responsive Dashboard Grid Packer & Collision Resolver",
        "domain": "frontend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Responsive Dashboard Grid Packer & Collision Resolver",
            "title_zh": "响应式看板网格排布、碰撞避让与紧凑重排",
            "domain": "frontend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Build a Grafana / react-grid-layout style dashboard grid engine: top-left first-fit auto-placement, vertical gravity compaction, and cascading drag-move collision resolution.",
            "summary_zh": "实现类 Grafana / react-grid-layout 响应式看板网格排布引擎：左上角首次适应自动排版、垂直重力紧凑重排，以及拖拽移动时的级联碰撞下推与自动收紧。",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "CSS Grid vs JS Dashboard Grid Engines & Responsive Breakpoint Reflow",
                    "topic_zh": "CSS Grid 与 JS 看板网格引擎及响应式断点重排权衡",
                    "prompt_en": "When is native CSS Grid (`grid-auto-flow: dense`, `@container`) sufficient versus when do interactive analytics dashboards (like Grafana or Datadog) need a JavaScript grid coordinate engine? How do you preserve user customizations across desktop (12-col), tablet (6-col), and mobile (1-col) breakpoints?",
                    "prompt_zh": "什么场景下原生 CSS Grid（`grid-auto-flow: dense`、`@container`）就足够，什么场景下交互式数据看板（如 Grafana / Datadog）必须引入 JS 坐标布局引擎？在桌面（12 列）、平板（6 列）与移动端（1 列）切换时如何优雅重排并保留用户自定义布局？",
                    "key_points": [
                        "Native CSS Grid excels at declarative static/responsive layouts with zero JS overhead, but cannot easily provide real-time drag collision pushing, deterministic placeholder previews, or serializable `(x, y, w, h)` layouts",
                        "JS layout engines store canonical grid units `(x, y, w, h)` and map them to pixel CSS transforms per breakpoint",
                        "Store explicit per-breakpoint overrides (`layouts: { lg, md, sm }`) and fall back to deterministic clamping (`w = Math.min(w, cols)`) + compaction when deriving an unseen narrower breakpoint",
                    ],
                    "follow_ups": [
                        "Why can `grid-auto-flow: dense` create accessibility tab-order problems?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "60fps Drag-and-Drop Performance with CSS Transforms",
                    "topic_zh": "基于 CSS Transform 的 60fps 拖拽交互性能优化",
                    "prompt_en": "A user drags a chart card across a 40-widget dashboard at 120Hz pointer refresh rate. How do you keep drag interaction locked at 60fps without triggering expensive chart re-renders or layout thrashing on every pixel of pointer movement?",
                    "prompt_zh": "用户在包含 40 个图表卡片的看板上以 120Hz 鼠标采样率拖拽卡片，如何确保交互全程稳定 60fps，避免每移动 1 像素就触发昂贵的图表重渲染或布局抖动？",
                    "key_points": [
                        "Position cards via `transform: translate3d(px, py, 0)` on the compositor thread rather than `top`/`left`",
                        "Decouple continuous pixel dragging from discrete grid cell `(gx, gy)`: only run collision & compaction when the snapped grid cell actually changes",
                        "Memoize heavy chart contents (`React.memo`) so changing sibling positions only updates wrapper transform styles, and pause/throttle chart resize observers until drag ends",
                        "Use Pointer Events (`setPointerCapture`) and `requestAnimationFrame` coalescing to process at most one pointer delta per frame",
                    ],
                    "follow_ups": [
                        "What memory penalty occurs if you indiscriminately apply `will-change: transform` to all 40 dashboard cards at once?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: First-Fit Top-Left Dashboard Widget Auto-Placement",
                    "title_zh": "Part 1：左上角首次适应（First-Fit）自动排版",
                    "prompt_markdown_en": """### Background
When users add widgets to a responsive `cols`-column dashboard (or reflow widgets onto a narrower screen), the layout engine places each `w × h` widget into the earliest available top-left slot without overlapping existing widgets.

### Problem Statement
Implement `autoPlaceWidgets(cols, widgets)`:
- `cols`: positive integer grid column count (`x` ranges over `0 .. cols - 1`, `y >= 0` grows downward).
- `widgets`: ordered array of `{ id: string, w: number, h: number }`.
- For each widget in input order:
  1. Clamp its width for responsive safety: `effW = Math.min(w, cols)` (`effW >= 1`, `h >= 1`).
  2. Find the **smallest `y >= 0`**, and for that `y` the **smallest `x`** (`0 <= x <= cols - effW`), such that rectangle `[x, x + effW) × [y, y + h)` does **not** overlap any already-placed widget.
     - Two rectangles `a` and `b` overlap iff `a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h`.
  3. Record `{ id, x, y, w: effW, h }`.
- Return the array of placed widgets in the **same order as the input `widgets`**.

### Example
```js
autoPlaceWidgets(4, [
  { id: "nav", w: 1, h: 2 },
  { id: "kpi1", w: 2, h: 1 },
  { id: "kpi2", w: 1, h: 1 },
  { id: "chart", w: 3, h: 1 },
]);
// nav@(0,0,1,2), kpi1@(1,0,2,1), kpi2@(3,0,1,1), chart@(1,1,3,1)
```""",
                    "prompt_markdown_zh": """### 业务背景
当用户向 `cols` 列的响应式看板添加新卡片或切换窄屏重排时，网格引擎需要按顺序为每个 `w × h` 卡片寻找最靠上、最靠左的可用空位且不与已有卡片重叠。

### 题目要求
实现 `autoPlaceWidgets(cols, widgets)`：
- `cols`：正整数网格总列数（列坐标 `0 .. cols - 1`，行坐标 `y >= 0` 向下增长）。
- `widgets`：待排布卡片数组 `{ id, w, h }`，按输入顺序依次放置：
  1. 响应式宽度钳制：`effW = Math.min(w, cols)`。
  2. 寻找**最小的 `y >= 0`**，在该行寻找**最小的 `x`**（`0 <= x <= cols - effW`），使得矩形 `[x, x + effW) × [y, y + h)` 与所有已放置卡片**无重叠**（重叠判定：`a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h`）。
  3. 记录 `{ id, x, y, w: effW, h }`。
- 按**与输入 `widgets` 相同的顺序**返回排布结果数组。""",
                    "glossary_en": {
                        "first-fit top-left": "Scanning row-by-row (`y = 0, 1, ...`) and left-to-right (`x = 0 .. cols - w`) to pick the earliest non-overlapping cell.",
                        "axis-aligned bounding box (AABB) overlap": "Two grid rectangles overlap iff both their horizontal `[x, x + w)` and vertical `[y, y + h)` intervals intersect.",
                    },
                    "glossary_zh": {
                        "左上角首次适应 (First-Fit Top-Left)": "按 `y` 从小到大、同行 `x` 从小到大扫描，选取首个无碰撞位置。",
                        "矩形碰撞检测 (AABB Overlap)": "两个矩形在水平区间 `[x, x+w)` 和垂直区间 `[y, y+h)` 同时相交即发生重叠。",
                    },
                    "reading_traps": [
                        "Clamp `w = Math.min(widget.w, cols)` BEFORE scanning `x` so oversized widgets fit onto narrow breakpoints",
                        "Preserve the original input order in the returned array (do NOT re-sort by `y, x`)",
                        "Check full `w × h` footprint overlap, not just the top-left corner cell `(x, y)`",
                    ],
                    "entry_function": {
                        "javascript": "autoPlaceWidgets",
                        "typescript": "autoPlaceWidgets",
                    },
                    "starter_code": {
                        "javascript": """function autoPlaceWidgets(cols, widgets) {
  // Return array of { id, x, y, w, h } in input order
  return [];
}
""",
                        "typescript": """interface WidgetSpec {
  id: string;
  w: number;
  h: number;
}

interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function autoPlaceWidgets(cols: number, widgets: WidgetSpec[]): PlacedWidget[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function autoPlaceWidgets(cols, widgets) {
  const placed = [];

  const overlaps = (a, b) =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  for (const wSpec of widgets || []) {
    const effW = Math.min(wSpec.w, cols);
    const effH = wSpec.h;
    let found = null;
    for (let y = 0; !found; y++) {
      for (let x = 0; x <= cols - effW; x++) {
        const cand = { id: wSpec.id, x, y, w: effW, h: effH };
        let hit = false;
        for (let i = 0; i < placed.length; i++) {
          if (overlaps(cand, placed[i])) {
            hit = true;
            break;
          }
        }
        if (!hit) {
          found = cand;
          break;
        }
      }
    }
    placed.push(found);
  }

  return placed;
}
""",
                        "typescript": """interface WidgetSpec {
  id: string;
  w: number;
  h: number;
}

interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function autoPlaceWidgets(cols: number, widgets: WidgetSpec[]): PlacedWidget[] {
  const placed: PlacedWidget[] = [];

  const overlaps = (a: PlacedWidget, b: PlacedWidget): boolean =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  for (const wSpec of widgets || []) {
    const effW = Math.min(wSpec.w, cols);
    const effH = wSpec.h;
    let found: PlacedWidget | null = null;
    for (let y = 0; !found; y++) {
      for (let x = 0; x <= cols - effW; x++) {
        const cand: PlacedWidget = { id: wSpec.id, x, y, w: effW, h: effH };
        let hit = false;
        for (let i = 0; i < placed.length; i++) {
          if (overlaps(cand, placed[i])) {
            hit = true;
            break;
          }
        }
        if (!hit) {
          found = cand;
          break;
        }
      }
    }
    placed.push(found!);
  }

  return placed;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "packs_around_tall_sidebar_and_fills_gap",
                            "args": [
                                4,
                                [
                                    {"id": "nav", "w": 1, "h": 2},
                                    {"id": "kpi1", "w": 2, "h": 1},
                                    {"id": "kpi2", "w": 1, "h": 1},
                                    {"id": "chart", "w": 3, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "nav", "x": 0, "y": 0, "w": 1, "h": 2},
                                {"id": "kpi1", "x": 1, "y": 0, "w": 2, "h": 1},
                                {"id": "kpi2", "x": 3, "y": 0, "w": 1, "h": 1},
                                {"id": "chart", "x": 1, "y": 1, "w": 3, "h": 1},
                            ],
                        },
                        {
                            "name": "clamps_oversized_widget_width_to_cols",
                            "args": [
                                3,
                                [
                                    {"id": "a", "w": 2, "h": 1},
                                    {"id": "b", "w": 2, "h": 1},
                                    {"id": "wide", "w": 5, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "b", "x": 0, "y": 1, "w": 2, "h": 1},
                                {"id": "wide", "x": 0, "y": 2, "w": 3, "h": 1},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "single_column_mobile_stacks_vertically",
                            "args": [
                                1,
                                [
                                    {"id": "w1", "w": 4, "h": 2},
                                    {"id": "w2", "w": 2, "h": 3},
                                ],
                            ],
                            "expected": [
                                {"id": "w1", "x": 0, "y": 0, "w": 1, "h": 2},
                                {"id": "w2", "x": 0, "y": 2, "w": 1, "h": 3},
                            ],
                        },
                        {
                            "name": "later_small_widget_backfills_earlier_row_hole",
                            "args": [
                                4,
                                [
                                    {"id": "a", "w": 2, "h": 1},
                                    {"id": "b", "w": 3, "h": 1},
                                    {"id": "c", "w": 2, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "b", "x": 0, "y": 1, "w": 3, "h": 1},
                                {"id": "c", "x": 2, "y": 0, "w": 2, "h": 1},
                            ],
                        },
                        {
                            "name": "empty_widgets_returns_empty_list",
                            "args": [6, []],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N^2 * C * Y)", "space": "O(N)"},
                    "hint_ladder": [
                        "Clamp each widget's width via `effW = Math.min(w, cols)` before searching.",
                        "Increment `y = 0, 1, 2, ...` and for each `y` scan `x = 0 .. cols - effW`, testing AABB overlap against every already-placed widget.",
                        "Append each placed widget in input order so the returned order matches `widgets`.",
                    ],
                    "hint_ladder_zh": [
                        "先做宽度钳制 `effW = Math.min(w, cols)`，再开始坐标扫描。",
                        "外层按 `y = 0, 1, 2...` 递增，内层按 `x = 0 .. cols - effW` 枚举，检测是否与已放置矩形发生 AABB 重叠。",
                        "按输入顺序依次追加放置结果，不要重新排序。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Vertical Gravity Compaction",
                    "title_zh": "Part 2：垂直重力紧凑重排（保序上浮）",
                    "prompt_markdown_en": """### Problem Statement
After deleting or resizing widgets, empty vertical gaps remain in the dashboard. Vertical compaction slides widgets upward like reverse gravity without changing any widget's horizontal `x` or crossing past widgets positioned above them.

Implement `compactVertical(cols, layout)`:
- `cols`: positive integer column count.
- `layout`: valid non-overlapping array of `{ id: string, x: number, y: number, w: number, h: number }` (do not mutate caller's input objects).
- **Exact Compaction Rules**:
  1. Sort widgets in deterministic top-to-bottom order: `y ASC`, then `x ASC`, then `id ASC` (`a.id.localeCompare(b.id)`).
  2. Maintain a `compacted` list of already-settled widgets.
  3. For each widget `item` in that sorted order:
     - Keep `x`, `w`, `h` fixed (clamping `w = Math.min(item.w, cols)` and `x = Math.max(0, Math.min(item.x, cols - w))`).
     - Slide `item` straight **upward** until it hits `y = 0` or rests immediately below the lowest already-compacted widget that horizontally overlaps its columns `[x, x + w)`:
       - That is, `newY = max(0, max(p.y + p.h))` across all `p` in `compacted` where `p.x < x + w && x < p.x + p.w`.
     - Notice this **preserves vertical ordering** — a narrow widget below a wide ceiling widget will **NOT** teleport up through the ceiling into an empty hole above it!
  4. Return the compacted widget list sorted by `(y ASC, x ASC, id ASC)`.

### Example
```js
// tall@(1,0,1,2), bar@(0,2,2,1), small@(0,5,1,1) ->
// bar stays at y=2 (blocked by tall), small slides up to y=3 (stops under bar, does NOT jump to y=0!)
```""",
                    "prompt_markdown_zh": """### 题目要求
删除或缩小看板卡片后会留下垂直空隙。垂直紧凑重排（Vertical Compaction）会保持各卡片的水平坐标 `x` 不变，像反向重力一样让卡片向上贴紧，同时严格保持垂直相对顺序不发生“穿模越界”。

实现 `compactVertical(cols, layout)`：
- `cols`：网格列数；`layout`：无重叠的卡片数组 `{ id, x, y, w, h }`（不要原地修改入参）。
- **紧凑重排规则**：
  1. 按 `(y 升序, x 升序, id 字典序升序)` 对卡片排序。
  2. 维护已落位卡片列表 `compacted`，按排序结果依次处理每个卡片 `item`：
     - 保持 `x`、`w`、`h` 不变（先做越界安全钳制 `w = Math.min(item.w, cols)`、`x = Math.max(0, Math.min(item.x, cols - w))`）。
     - 将 `item` 垂直向上滑动，直至到达 `y = 0` 或被某个与其水平区间 `[x, x + w)` 重叠的已落位卡片挡住：
       - 即取所有满足 `p.x < x + w && x < p.x + p.w` 的已落位卡片 `p` 的 `p.y + p.h` 最大值（无重叠则为 `0`）作为 `newY`。
     - 该规则保证下方的窄卡片**绝不会**穿过上方宽卡片“瞬移”进顶部的空洞！
  3. 最终将结果按 `(y 升序, x 升序, id 字典序升序)` 排序返回。""",
                    "glossary_en": {
                        "vertical compaction": "Pulling widgets upward along their fixed columns to eliminate vertical whitespace while preserving relative vertical order.",
                        "ceiling blocking": "Preventing a lower widget from teleporting past an upper widget that spans across its column.",
                    },
                    "glossary_zh": {
                        "垂直紧凑重排 (Vertical Compaction)": "沿固定列将卡片向上收紧消除纵向空隙，同时维持上下相对次序。",
                        "顶板阻挡": "下层卡片上浮时被上层横跨该列的卡片挡住，不能穿模跳到其上方空洞。",
                    },
                    "reading_traps": [
                        "Sort input by `(y ASC, x ASC, id ASC)` before compacting AND sort final output by `(y ASC, x ASC, id ASC)` (a widget originally lower in another column can compact higher than one in a tall column!)",
                        "Use `max(p.y + p.h)` over horizontally overlapping already-placed widgets rather than searching from `y = 0`, which prevents ceiling teleportation and runs in O(N^2) even for huge `y`",
                        "Do not mutate the caller's input objects",
                    ],
                    "entry_function": {
                        "javascript": "compactVertical",
                        "typescript": "compactVertical",
                    },
                    "starter_code": {
                        "javascript": """function compactVertical(cols, layout) {
  // Return compacted array of { id, x, y, w, h } sorted by (y, x, id)
  return [];
}
""",
                        "typescript": """interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function compactVertical(cols: number, layout: PlacedWidget[]): PlacedWidget[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function compactVertical(cols, layout) {
  const cmp = (a, b) => a.y - b.y || a.x - b.x || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  const sorted = (layout || [])
    .map((item) => {
      const w = Math.min(item.w, cols);
      const x = Math.max(0, Math.min(item.x, cols - w));
      return { id: item.id, x, y: item.y, w, h: item.h };
    })
    .sort(cmp);

  const compacted = [];
  for (const item of sorted) {
    let ny = 0;
    for (let i = 0; i < compacted.length; i++) {
      const p = compacted[i];
      if (p.x < item.x + item.w && item.x < p.x + p.w) {
        if (p.y + p.h > ny) ny = p.y + p.h;
      }
    }
    compacted.push({ id: item.id, x: item.x, y: ny, w: item.w, h: item.h });
  }

  compacted.sort(cmp);
  return compacted;
}
""",
                        "typescript": """interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function compactVertical(cols: number, layout: PlacedWidget[]): PlacedWidget[] {
  const cmp = (a: PlacedWidget, b: PlacedWidget): number =>
    a.y - b.y || a.x - b.x || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);

  const sorted = (layout || [])
    .map((item) => {
      const w = Math.min(item.w, cols);
      const x = Math.max(0, Math.min(item.x, cols - w));
      return { id: item.id, x, y: item.y, w, h: item.h };
    })
    .sort(cmp);

  const compacted: PlacedWidget[] = [];
  for (const item of sorted) {
    let ny = 0;
    for (let i = 0; i < compacted.length; i++) {
      const p = compacted[i];
      if (p.x < item.x + item.w && item.x < p.x + p.w) {
        if (p.y + p.h > ny) ny = p.y + p.h;
      }
    }
    compacted.push({ id: item.id, x: item.x, y: ny, w: item.w, h: item.h });
  }

  compacted.sort(cmp);
  return compacted;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "removes_vertical_gaps_across_columns",
                            "args": [
                                4,
                                [
                                    {"id": "b", "x": 0, "y": 4, "w": 2, "h": 1},
                                    {"id": "a", "x": 0, "y": 1, "w": 2, "h": 1},
                                    {"id": "c", "x": 2, "y": 2, "w": 2, "h": 2},
                                ],
                            ],
                            "expected": [
                                {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "c", "x": 2, "y": 0, "w": 2, "h": 2},
                                {"id": "b", "x": 0, "y": 1, "w": 2, "h": 1},
                            ],
                        },
                        {
                            "name": "wide_ceiling_blocks_lower_widget_from_teleporting",
                            "args": [
                                2,
                                [
                                    {"id": "tall", "x": 1, "y": 0, "w": 1, "h": 2},
                                    {"id": "bar", "x": 0, "y": 2, "w": 2, "h": 1},
                                    {"id": "small", "x": 0, "y": 5, "w": 1, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "tall", "x": 1, "y": 0, "w": 1, "h": 2},
                                {"id": "bar", "x": 0, "y": 2, "w": 2, "h": 1},
                                {"id": "small", "x": 0, "y": 3, "w": 1, "h": 1},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "large_y_gap_compacts_cleanly",
                            "args": [
                                4,
                                [
                                    {"id": "top", "x": 1, "y": 500, "w": 2, "h": 2},
                                    {"id": "bot", "x": 2, "y": 10000, "w": 2, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "top", "x": 1, "y": 0, "w": 2, "h": 2},
                                {"id": "bot", "x": 2, "y": 2, "w": 2, "h": 1},
                            ],
                        },
                        {
                            "name": "right_column_floats_above_tall_left_column_and_sorts_output",
                            "args": [
                                3,
                                [
                                    {"id": "left1", "x": 0, "y": 0, "w": 1, "h": 3},
                                    {"id": "left2", "x": 0, "y": 3, "w": 1, "h": 1},
                                    {"id": "right", "x": 1, "y": 5, "w": 2, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "left1", "x": 0, "y": 0, "w": 1, "h": 3},
                                {"id": "right", "x": 1, "y": 0, "w": 2, "h": 1},
                                {"id": "left2", "x": 0, "y": 3, "w": 1, "h": 1},
                            ],
                        },
                        {
                            "name": "already_compact_layout_unchanged",
                            "args": [
                                2,
                                [
                                    {"id": "a", "x": 0, "y": 0, "w": 1, "h": 1},
                                    {"id": "b", "x": 1, "y": 0, "w": 1, "h": 1},
                                ],
                            ],
                            "expected": [
                                {"id": "a", "x": 0, "y": 0, "w": 1, "h": 1},
                                {"id": "b", "x": 1, "y": 0, "w": 1, "h": 1},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N^2)", "space": "O(N)"},
                    "hint_ladder": [
                        "Clone and sort all items by `(y ASC, x ASC, id ASC)` so every widget above `item` is compacted before `item`.",
                        "For each `item`, scan already-compacted widgets `p` that overlap horizontally (`p.x < item.x + item.w && item.x < p.x + p.w`) and set `item.y = max(0, max(p.y + p.h))`.",
                        "Re-sort the compacted result by `(y ASC, x ASC, id ASC)` before returning because widgets in independent columns may float past earlier rows.",
                    ],
                    "hint_ladder_zh": [
                        "先拷贝并按 `(y 升序, x 升序, id 升序)` 排序，确保上方卡片先完成落位。",
                        "对每个卡片，只需找出所有水平投影重叠的已落位卡片 `p`，取 `max(0, max(p.y + p.h))` 作为新 `y`。",
                        "独立列中的卡片上浮后行号可能变小，返回前别忘了再按 `(y, x, id)` 排一次序。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Drag-Move Collision Pushing & Re-Compaction",
                    "title_zh": "Part 3：拖拽移动级联碰撞下推与紧凑重排",
                    "prompt_markdown_en": """### Problem Statement
When a user drags widget `moveId` to a new grid coordinate `(targetX, targetY)`, any widgets it overlaps must cascade downward cleanly without ever pushing the dragged widget back, and then the whole layout compacts vertically to close gaps left behind!

Implement `moveWidgetAndCompact(cols, layout, moveId, targetX, targetY)`:
- `cols`: positive integer column count.
- `layout`: valid non-overlapping array of `{ id, x, y, w, h }` (do not mutate caller's input).
- If `moveId` does not exist in `layout`, simply return `compactVertical(cols, layout)`.
- **Exact Drag-Collision & Compaction Pipeline**:
  1. Clone all widgets (clamping `w = Math.min(item.w, cols)` and `x = Math.max(0, Math.min(item.x, cols - w))`).
  2. Move the dragged widget `moved` to clamped coordinates:
     - `moved.x = Math.max(0, Math.min(targetX, cols - moved.w))`
     - `moved.y = Math.max(0, targetY)`
  3. **Cascading Downward Collision Resolution** (FIFO queue starting with `[moved]`):
     - While `queue` is non-empty, dequeue `pusher`:
       - Find all widgets `other` where `other.id !== pusher.id`, `other.id !== moved.id`, and `overlaps(pusher, other)` is true, sorted by `(y ASC, x ASC, id ASC)`.
       - For each such `other`: push it strictly below `pusher` (`other.y = pusher.y + pusher.h`) and enqueue `other` so any downstream collisions it now causes also cascade downward!
  4. **Final Vertical Compaction**:
     - Run **Part 2**'s `compactVertical(cols, items)` on the resulting collision-free layout and return the result sorted by `(y ASC, x ASC, id ASC)`.

### Example
```js
// a@(0,0,2,1), b@(0,1,2,1), c@(0,2,2,1); drag "c" to (0, 0)
// c moves to (0,0) -> pushes a to (0,1) -> a pushes b to (0,2) -> compact ->
// [c@(0,0), a@(0,1), b@(0,2)]
```""",
                    "prompt_markdown_zh": """### 题目要求
当用户将看板卡片 `moveId` 拖拽到目标网格坐标 `(targetX, targetY)` 时，被遮挡的卡片需顺次向下级联避让（且绝不能把正在拖拽的卡片反推回去），随后对整张看板执行垂直紧凑重排以填补原位置留下的空缺。

实现 `moveWidgetAndCompact(cols, layout, moveId, targetX, targetY)`：
- `cols`：网格列数；`layout`：合法无重叠的卡片数组（勿原地修改入参）。若 `moveId` 不在 `layout` 中，直接返回 `compactVertical(cols, layout)`。
- **拖拽碰撞下推 + 紧凑重排流程**：
  1. 拷贝全部卡片（并对 `w`、`x` 做列范围安全钳制）。
  2. 将目标卡片 `moved` 放置到钳制后的目标位置：`moved.x = Math.max(0, Math.min(targetX, cols - moved.w))`、`moved.y = Math.max(0, targetY)`。
  3. **级联向下推开碰撞**（以 `[moved]` 初始化 FIFO 队列）：
     - 队首出队 `pusher`，找出所有满足 `other.id !== pusher.id`、`other.id !== moved.id` 且与 `pusher` 矩形重叠的卡片 `other`，按 `(y 升序, x 升序, id 升序)` 遍历：
     - 将其推到 `pusher` 正下方（`other.y = pusher.y + pusher.h`）并将 `other` 入队继续传递碰撞。
  4. **最终垂直紧凑重排**：对无重叠的中间布局执行 **Part 2** 的 `compactVertical`，按 `(y 升序, x 升序, id 升序)` 返回最终布局。""",
                    "glossary_en": {
                        "cascading push": "Propagating downward displacement via BFS when pushing one colliding widget causes it to overlap widgets underneath it.",
                        "pinned mover": "Locking the dragged widget at `(targetX, targetY)` during collision resolution so displaced widgets only move downward around it.",
                    },
                    "glossary_zh": {
                        "级联下推 (Cascading Push)": "当被推开的卡片与下方卡片产生新碰撞时，通过队列将位移继续向下传递。",
                        "拖拽锁定 (Pinned Mover)": "碰撞求解阶段固定拖拽卡片的落点，确保只有其他卡片向下让位。",
                    },
                    "reading_traps": [
                        "Clamp `targetX` to `[0, cols - moved.w]` and `targetY` to `>= 0` before running collision resolution",
                        "A wide downstream widget may be pushed twice if two side-by-side widgets of different heights push into it — always check `other.y < pusher.y + pusher.h` and enqueue it again when pushed further",
                        "Run `compactVertical` AFTER the collision cascade finishes so gaps left at `moved`'s old spot close cleanly",
                    ],
                    "entry_function": {
                        "javascript": "moveWidgetAndCompact",
                        "typescript": "moveWidgetAndCompact",
                    },
                    "starter_code": {
                        "javascript": """function moveWidgetAndCompact(cols, layout, moveId, targetX, targetY) {
  // Return final compacted array of { id, x, y, w, h } sorted by (y, x, id)
  return [];
}
""",
                        "typescript": """interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function moveWidgetAndCompact(
  cols: number,
  layout: PlacedWidget[],
  moveId: string,
  targetX: number,
  targetY: number,
): PlacedWidget[] {
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function moveWidgetAndCompact(cols, layout, moveId, targetX, targetY) {
  const cmp = (a, b) => a.y - b.y || a.x - b.x || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  const overlaps = (a, b) =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  const compact = (list) => {
    const sorted = list.slice().sort(cmp);
    const out = [];
    for (const item of sorted) {
      let ny = 0;
      for (let i = 0; i < out.length; i++) {
        const p = out[i];
        if (p.x < item.x + item.w && item.x < p.x + p.w) {
          if (p.y + p.h > ny) ny = p.y + p.h;
        }
      }
      out.push({ id: item.id, x: item.x, y: ny, w: item.w, h: item.h });
    }
    out.sort(cmp);
    return out;
  };

  const items = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const moved = items.find((it) => it.id === moveId);
  if (!moved) {
    return compact(items);
  }

  moved.x = Math.max(0, Math.min(targetX, cols - moved.w));
  moved.y = Math.max(0, targetY);

  const queue = [moved];
  for (let qi = 0; qi < queue.length; qi++) {
    const pusher = queue[qi];
    const collisions = items
      .filter((other) => other.id !== pusher.id && other.id !== moved.id && overlaps(pusher, other))
      .sort(cmp);
    for (const other of collisions) {
      const nextY = pusher.y + pusher.h;
      if (other.y < nextY) {
        other.y = nextY;
        queue.push(other);
      }
    }
  }

  return compact(items);
}
""",
                        "typescript": """interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function moveWidgetAndCompact(
  cols: number,
  layout: PlacedWidget[],
  moveId: string,
  targetX: number,
  targetY: number,
): PlacedWidget[] {
  const cmp = (a: PlacedWidget, b: PlacedWidget): number =>
    a.y - b.y || a.x - b.x || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);

  const overlaps = (a: PlacedWidget, b: PlacedWidget): boolean =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  const compact = (list: PlacedWidget[]): PlacedWidget[] => {
    const sorted = list.slice().sort(cmp);
    const out: PlacedWidget[] = [];
    for (const item of sorted) {
      let ny = 0;
      for (let i = 0; i < out.length; i++) {
        const p = out[i];
        if (p.x < item.x + item.w && item.x < p.x + p.w) {
          if (p.y + p.h > ny) ny = p.y + p.h;
        }
      }
      out.push({ id: item.id, x: item.x, y: ny, w: item.w, h: item.h });
    }
    out.sort(cmp);
    return out;
  };

  const items: PlacedWidget[] = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const moved = items.find((it) => it.id === moveId);
  if (!moved) {
    return compact(items);
  }

  moved.x = Math.max(0, Math.min(targetX, cols - moved.w));
  moved.y = Math.max(0, targetY);

  const queue: PlacedWidget[] = [moved];
  for (let qi = 0; qi < queue.length; qi++) {
    const pusher = queue[qi];
    const collisions = items
      .filter((other) => other.id !== pusher.id && other.id !== moved.id && overlaps(pusher, other))
      .sort(cmp);
    for (const other of collisions) {
      const nextY = pusher.y + pusher.h;
      if (other.y < nextY) {
        other.y = nextY;
        queue.push(other);
      }
    }
  }

  return compact(items);
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "drag_bottom_widget_to_top_cascades_downward",
                            "args": [
                                4,
                                [
                                    {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                                    {"id": "b", "x": 0, "y": 1, "w": 2, "h": 1},
                                    {"id": "c", "x": 0, "y": 2, "w": 2, "h": 1},
                                ],
                                "c",
                                0,
                                0,
                            ],
                            "expected": [
                                {"id": "c", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "a", "x": 0, "y": 1, "w": 2, "h": 1},
                                {"id": "b", "x": 0, "y": 2, "w": 2, "h": 1},
                            ],
                        },
                        {
                            "name": "drag_top_widget_below_lets_lower_widget_compact_up",
                            "args": [
                                4,
                                [
                                    {"id": "a", "x": 0, "y": 0, "w": 2, "h": 2},
                                    {"id": "b", "x": 0, "y": 2, "w": 2, "h": 1},
                                ],
                                "a",
                                0,
                                5,
                            ],
                            "expected": [
                                {"id": "b", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "a", "x": 0, "y": 1, "w": 2, "h": 2},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "wide_drag_pushes_uneven_siblings_and_cascades_shared_footer",
                            "args": [
                                4,
                                [
                                    {"id": "left", "x": 0, "y": 0, "w": 2, "h": 1},
                                    {"id": "right", "x": 2, "y": 0, "w": 2, "h": 2},
                                    {"id": "footer", "x": 0, "y": 2, "w": 4, "h": 1},
                                    {"id": "hero", "x": 0, "y": 3, "w": 4, "h": 2},
                                ],
                                "hero",
                                0,
                                0,
                            ],
                            "expected": [
                                {"id": "hero", "x": 0, "y": 0, "w": 4, "h": 2},
                                {"id": "left", "x": 0, "y": 2, "w": 2, "h": 1},
                                {"id": "right", "x": 2, "y": 2, "w": 2, "h": 2},
                                {"id": "footer", "x": 0, "y": 4, "w": 4, "h": 1},
                            ],
                        },
                        {
                            "name": "clamps_out_of_bounds_target_coords_and_compacts_old_column",
                            "args": [
                                4,
                                [
                                    {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                                    {"id": "b", "x": 0, "y": 1, "w": 2, "h": 1},
                                    {"id": "c", "x": 2, "y": 0, "w": 2, "h": 2},
                                ],
                                "a",
                                10,
                                -3,
                            ],
                            "expected": [
                                {"id": "b", "x": 0, "y": 0, "w": 2, "h": 1},
                                {"id": "a", "x": 2, "y": 0, "w": 2, "h": 1},
                                {"id": "c", "x": 2, "y": 1, "w": 2, "h": 2},
                            ],
                        },
                        {
                            "name": "unknown_move_id_falls_back_to_compaction",
                            "args": [
                                4,
                                [
                                    {"id": "a", "x": 0, "y": 3, "w": 2, "h": 1},
                                ],
                                "missing",
                                0,
                                0,
                            ],
                            "expected": [
                                {"id": "a", "x": 0, "y": 0, "w": 2, "h": 1},
                            ],
                        },
                    ],
                    "expected_complexity": {"time": "O(N^2)", "space": "O(N)"},
                    "hint_ladder": [
                        "Clamp `moved.x` to `[0, cols - moved.w]` and `moved.y` to `Math.max(0, targetY)` first.",
                        "Use a FIFO queue starting from `[moved]`: push any overlapping non-moved widget down to `pusher.y + pusher.h` and enqueue it for downstream cascade checks.",
                        "Finish by running Part 2's `compactVertical` so gaps vacated by `moved` close cleanly while preserving the pushed order.",
                    ],
                    "hint_ladder_zh": [
                        "先将目标位置钳制在合法网格范围内：`x in [0, cols - w]`、`y >= 0`。",
                        "以 `[moved]` 为起点做 FIFO 队列碰撞传播：遇到重叠的非拖拽卡片就推至 `pusher.y + pusher.h` 并入队继续下推。",
                        "碰撞消解完毕后调用 Part 2 的 `compactVertical`，收紧原位留下的空洞并按 `(y, x, id)` 输出。",
                    ],
                },
            ],
        },
    },
]
