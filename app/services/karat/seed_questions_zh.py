"""Full Chinese localization overlays for all 6 built-in Karat seed question sets."""
from __future__ import annotations

SEED_TRANSLATIONS_ZH: dict[str, dict] = {
    # =========================================================================
    # BACKEND 1 (Mid): Badge Access & Security Audit Log Analyzer
    # =========================================================================
    "backend-badge-audit-mid": {
        "title_zh": "门禁刷卡与安全审计日志分析系统",
        "summary_zh": "分析办公区安全室门禁刷卡日志，检测异常进出记录、60 分钟内高频刷卡突发，以及同时在室人数峰值群体。",
        "discussions": {
            "dq_1": {
                "topic_zh": "Redis 缓存与门禁权限实时失效",
                "prompt_zh": "假设你的后端服务把每位员工的门禁权限缓存在 Redis 里，设置了 15 分钟 TTL。如果某位员工突然离职需要立刻吊销门禁权限，仅靠 TTL 缓存会带来哪些安全隐患？你会如何重新设计缓存失效方案？",
            },
            "dq_2": {
                "topic_zh": "海量审计日志表的数据库索引与分表策略",
                "prompt_zh": "目前门禁审计表已累积 5 亿行数据，字段包含 (id, employee_id, action, swiped_at)。安全分析人员经常按 employee_id 查询近 7 天记录并按 swiped_at 倒序排列。你会建立怎样的联合索引？为什么字段顺序很重要？长期来看如何治理大表膨胀？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：检测进出不匹配的异常刷卡记录",
                "prompt_markdown_zh": """### 业务背景
我们正在为公司高安全机房开发一套门禁审计工具。每次员工进入或离开安全室，读卡器都会记录一条二元组 `[employee_name, action]`，其中 `action` 为 `"enter"`（进入）或 `"exit"`（离开）。

### 题目要求
给定按时间先后顺序排列的一整天刷卡日志 `records`。系统保证：**一天开始时安全室一定为空**，并且**一天结束时安全室也必须为空**。

请实现函数 `find_mismatched_entries(records)`（JS/TS 为 `findMismatchedEntries(records)`），返回一个包含两个列表的结果 `[missing_exit, missing_enter]`：
1. `missing_exit`：按字母序排列的**去重员工姓名列表**，包含所有“进入但缺少对应离开”的员工（包括一天结束时仍停留在室内的人，以及未离开就连续两次刷 `"enter"` 的人）。
2. `missing_enter`：按字母序排列的**去重员工姓名列表**，包含所有“离开但缺少对应进入”的员工（包括人已经在室外却刷了 `"exit"` 的人）。

### 边界约束与注意
- 即使某位员工多次违规，在 `missing_exit` 中**最多出现一次**，在 `missing_enter` 中也**最多出现一次**。
- **同一名员工**如果同时犯了两种违规，可以**同时出现在两个列表**中。
- 输入 `records` 可能为空列表 `[]`，此时返回 `[[], []]`。

### 示例
```text
records = [
  ["Paul", "enter"],
  ["Paul", "enter"],
  ["Curtis", "exit"],
  ["Paul", "exit"],
  ["Martha", "enter"],
  ["Martha", "exit"],
  ["Jennifer", "enter"]
]
输出: [["Jennifer", "Paul"], ["Curtis"]]
```""",
                "glossary_zh": {
                    "按时间先后顺序 (chronological)": "记录已严格按照实际发生时间排序，无需再次排序。",
                    "不匹配刷卡 (mismatched)": "进门没有配对的出门记录，或出门前没有配对的进门记录。",
                    "去重并排序": "每个名字在各自结果列表中只保留一次，并按字典序升序排列。",
                },
                "hint_ladder_zh": [
                    "可以顺着时间顺序扫描日志，用一个集合追踪“当前在安全室内”的员工状态。",
                    "如果刷 enter 时人已经在 inside 集合里，就记录一次 missing_exit；如果刷 exit 时人不在集合里，就记录一次 missing_enter。",
                    "别忘了循环结束后仍留在 inside 集合里的员工——他们直到下班都没刷出门，也属于 missing_exit。",
                ],
            },
            2: {
                "title_zh": "Part 2：检测 60 分钟内高频刷卡突发",
                "prompt_markdown_zh": """### 题目要求
安全团队现在希望找出**在任意 1 小时（60 分钟）内刷卡进入 3 次及以上**的员工。

给定 `badge_times`，每条记录是 `[employee_name, time_str]`，其中 `time_str` 是不带冒号的 24 小时制时间字符串（例如 `"830"` 表示 08:30，`"1315"` 表示 13:15，`"0"` 或 `"5"` 表示 00:00 / 00:05）。**注意：输入列表不保证按时间有序！**

请实现 `find_burst_access(badge_times)`（JS/TS 为 `findBurstAccess(badge_times)`），返回一个字典/对象，键为触发告警的员工姓名，值为该员工**最早触发条件的那一个 1 小时窗口内、按时间排序的原始 `time_str` 列表**。

### 核心细节（务必读清）
- 1 小时窗口**包含两端边界**：例如 `"855"` 到 `"955"` 刚好是 **60 分钟**（注意数值相减 `955 - 855 = 100`，但实际时间差是 60 分钟！）。
- 返回该最早窗口内落入的**全部**刷卡时间，而不只是前 3 条。
- 从未在 60 分钟内刷卡达到 3 次的员工不要出现在返回结果中。
- 输出中必须保留原始的 `time_str` 字符串格式（例如保留 `"830"`，不要补零变成 `"0830"` 或转成整数）。

### 示例
```text
badge_times = [
  ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
  ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
  ["John", "1630"]
]
输出:
{
  "Paul": ["1315", "1320", "1355", "1405"],
  "John": ["830", "835", "855", "915", "930"]
}
```""",
                "glossary_zh": {
                    "包含两端边界 (inclusive)": "两时间点差值 <= 60 分钟即算在同一个 1 小时窗口内。",
                    "最早触发窗口": "从员工最早的刷卡记录开始滑动，命中第一个长度 >= 3 的 60 分钟窗口即停止。",
                },
                "hint_ladder_zh": [
                    "先留意时间差的计算方式：把 HHMM 字符串换算成“从零点起经过的分钟数”可以彻底避免 60 进制坑。",
                    "按员工分组并对各自的分钟数排序后，从最早的记录出发做滑动窗口。",
                    "固定起点 i，不断右移 j 直到 minutes[j] - minutes[i] > 60；遇到第一个满足 j - i >= 3 的窗口就记录结果并跳出。",
                ],
            },
            3: {
                "title_zh": "Part 3：峰值同时在室员工群体",
                "prompt_markdown_zh": """### 题目要求
最后，安全团队想知道**同一时刻在安全室内人数最多的最大群体**，以及该峰值群体同时在室的**最早时间段 `[start, end]`**。

给定合法停留区间列表 `intervals`，每条记录为 `[employee_name, enter_min, exit_min]`（从零点开始的分钟整数，满足 `enter_min < exit_min`）。停留区间为**左闭右开 `[enter_min, exit_min)`**——即如果 Alice 在第 100 分钟离开、Bob 在第 100 分钟进入，两人**不算重叠**。

请实现 `find_peak_occupancy(intervals)`（JS/TS 为 `findPeakOccupancy(intervals)`），返回对象：
`{"members": 按字母排序的员工列表, "window": [start_min, end_min]}`。

### 约束与平局规则
- 如果存在多个时间段人数并列最多，返回**最早出现**的那个时间段（`start_min` 最小）。
- 如果 `intervals` 为空，返回 `{"members": [], "window": []}`。
- 同一员工自身不会有重叠区间，但一天内可能多次进出。

### 示例
```text
intervals = [
  ["Alice", 10, 50],
  ["Bob", 20, 40],
  ["Charlie", 30, 60],
  ["Dave", 40, 70]
]
输出: {"members": ["Alice", "Bob", "Charlie"], "window": [30, 40]}
```""",
                "glossary_zh": {
                    "左闭右开区间 [enter, exit)": "包含 enter 时刻但不包含 exit 时刻，因此同一时刻一出一进不重叠。",
                    "扫描线算法 (sweep line)": "将区间拆成进入(+1)和离开(-1)事件按时间排序依次处理。",
                },
                "hint_ladder_zh": [
                    "可以把每条停留区间拆成两个扫描线事件：在 start 处 +1（进入），在 end 处 -1（离开）。",
                    "同一时间戳上把所有事件一起处理（先处理离开，再处理进入），再统计当前区间 [t_i, t_{i+1}) 的人数。",
                    "只有严格满足 len(active) > best_count 时才更新最大值，这样平局时自然保留最早的时间段。",
                ],
            },
        },
    },

    # =========================================================================
    # BACKEND 2 (Senior): API Gateway Rate Limiter & Quota Engine
    # =========================================================================
    "backend-rate-limiter-senior": {
        "title_zh": "API 网关限流器与多租户配额引擎",
        "summary_zh": "依次实现固定窗口限流、精确滑动窗口日志限流，以及租户与用户双层原子配额引擎。",
        "discussions": {
            "dq_1": {
                "topic_zh": "分布式限流与 Redis 并发竞态条件",
                "prompt_zh": "假设负载均衡器后面部署了 20 个无状态 API 网关实例，共享 Redis 做滑动窗口限流。如果每个实例分别发 GET 再发 INCR/ZADD，会出现什么并发竞态问题？你会如何彻底消除这种竞态？",
            },
            "dq_2": {
                "topic_zh": "支付扣款接口的幂等性设计",
                "prompt_zh": "移动端调用 POST /charges 扣款接口时遇到网络超时自动重试，导致原始请求和重试请求都到达了后端。请详细讲讲如何设计幂等机制，确保用户绝不会被重复扣款？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：固定时间窗口单用户限流器",
                "prompt_markdown_zh": """### 业务背景
你正在为一个多租户 API 网关实现核心请求过滤引擎。

### 题目要求
给定按时间有序的请求列表 `requests`，每条记录为 `[request_id, user_id, timestamp_sec]`。请实现**固定窗口（Fixed Window）**限流策略：每位用户在每个对齐窗口 `[k * window_sec, (k + 1) * window_sec)`（即 `bucket = timestamp_sec // window_sec`）内最多允许通过 `limit` 条请求。

实现 `filter_fixed_window(requests, limit, window_sec)`（JS/TS 为 `filterFixedWindow(requests, limit, windowSec)`），按到达顺序返回所有**被放行的 `request_id` 字符串列表**。

### 约束与说明
- `window_sec > 0`，`limit >= 0`。
- 如果 `limit == 0`，所有请求都必须被拒绝，返回 `[]`。
- 不同窗口桶互不影响，即使两条请求只相差 1 秒（例如 `window_sec=60` 时的 `t=59` 和 `t=60`）。""",
                "glossary_zh": {
                    "固定窗口 (fixed-window)": "按 timestamp // window_sec 将时间切分为互不重叠的静态分桶。",
                    "多租户 (multi-tenant)": "多个隔离的企业客户共用同一套底层网关基础设施。",
                },
                "hint_ladder_zh": [
                    "用整除 `ts // window_sec` 计算每条请求所属的时间桶编号。",
                    "用一个哈希表以 `(user_id, bucket)` 为键统计当前桶已放行的请求次数。",
                ],
            },
            2: {
                "title_zh": "Part 2：精确滑动窗口日志限流器",
                "prompt_markdown_zh": """### 题目要求
固定窗口在跨桶边界时可能出现双倍突发流量（例如 `t=59` 和 `t=60`）。请升级为**滑动窗口日志（Sliding Window Log）**策略。

实现 `filter_sliding_window(requests, limit, window_sec)`（JS/TS 为 `filterSlidingWindow(requests, limit, windowSec)`）：
- 用户 `user_id` 在 `t` 时刻的请求能够通过，当且仅当该用户在左开右闭回看区间 `(t - window_sec, t]` 内**之前被放行的请求数严格小于 `limit`**（即任何时间戳 `<= t - window_sec` 的历史记录均已过期）。
- **关键规则**：被拒绝的请求**不消耗配额**，也**不能**被写入该用户的滑动窗口日志中。

### 示例
```text
requests = [["r1","u1",0], ["r2","u1",30], ["r3","u1",45], ["r4","u1",60]]
limit = 2, window_sec = 60
- r1 (t=0): 放行 [0]
- r2 (t=30): 放行 [0, 30]
- r3 (t=45): 窗口 (-15, 45] 已有 2 条 -> 拒绝（日志仍为 [0, 30]）
- r4 (t=60): t=0 已过期 (0 <= 60-60)，窗口内仅剩 [30] -> 放行
输出: ["r1", "r2", "r4"]
```""",
                "glossary_zh": {
                    "滑动窗口日志": "为每个用户维护已放行请求的时间戳队列，并实时淘汰早于当前窗口的旧时间戳。",
                },
                "hint_ladder_zh": [
                    "为每个用户维护一个双端队列（deque / queue），保存被放行请求的时间戳。",
                    "每次检查前先把队头所有 `<= ts - window_sec` 的过期时间戳弹出。",
                    "只有确实放行时才把当前 `ts` 压入队尾。",
                ],
            },
            3: {
                "title_zh": "Part 3：租户与用户双层原子配额",
                "prompt_markdown_zh": """### 题目要求
企业客户（Tenant）下所有用户共享一份租户总配额。现在每条请求格式升级为 `[request_id, tenant_id, user_id, timestamp_sec]`（按时间有序）。

实现 `filter_hierarchical_quota(requests, user_limit, tenant_limit, window_sec)`（JS/TS 为 `filterHierarchicalQuota(requests, userLimit, tenantLimit, windowSec)`）：
- 一条请求被放行**当且仅当同时满足**：
  1. 该用户在 `(t - window_sec, t]` 内已放行请求数 `< user_limit`，**并且**
  2. 该租户 `tenant_id` 在 `(t - window_sec, t]` 内已放行请求数 `< tenant_limit`。
- **原子性规则**：如果请求因**任意一层**超限被拒绝，用户队列和租户队列**都不能**写入该请求。
- **防碰撞注意**：不同租户可能存在同名的 `user_id`（例如两个租户都有 `"admin"`），用户维度请用 `(tenant_id, user_id)` 隔离统计。""",
                "glossary_zh": {
                    "原子性 (atomicity)": "要么两层配额同时扣减，要么都不修改，绝不出现半扣减状态。",
                },
                "hint_ladder_zh": [
                    "先分别淘汰用户队列和租户队列中 `<= ts - window_sec` 的过期记录。",
                    "确认两层队列长度都小于各自上限后，再同时往两个队列写入 `ts`。",
                ],
            },
        },
    },

    # =========================================================================
    # BACKEND 3 (Junior): Service Dependency & Build Pipeline Resolver
    # =========================================================================
    "backend-build-graph-junior": {
        "title_zh": "微服务依赖图与并行构建编排器",
        "summary_zh": "解析微服务有向依赖图，找出基础库与顶层服务，计算确定性拓扑构建顺序及最少并行构建波次。",
        "discussions": {
            "dq_1": {
                "topic_zh": "REST API 设计与异步长任务状态码",
                "prompt_zh": "你需要设计一个 REST API 来触发耗时约 2 分钟的异步构建流水线。接口应该选用哪个 HTTP 方法和状态码立即返回？客户端应该如何查询进度而不把服务器拖垮？",
            },
            "dq_2": {
                "topic_zh": "哈希表与有序数组二分查找的权衡",
                "prompt_zh": "请说明在内存查找场景中，什么时候优先选哈希表，什么时候优先选有序数组+二分查找？如果大量键发生哈希冲突，哈希表性能会发生什么退化？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：识别底层基础库与顶层入口服务",
                "prompt_markdown_zh": """### 业务背景
公司 Monorepo 使用有向边 `[service, dependency]` 定义构建依赖，含义是 **`service` 依赖于 `dependency`**（因此 `dependency` 必须先于 `service` 构建）。

### 题目要求
给定全部服务列表 `services` 以及依赖关系列表 `dependencies`（元素为 `[service, dep]`），实现 `find_base_and_top(services, dependencies)`（JS/TS 为 `findBaseAndTop(services, dependencies)`），返回 `[base_libs, top_services]`：
1. `base_libs`：按字母序排列、**没有任何依赖**的底层服务列表。
2. `top_services`：按字母序排列、**不被任何其他服务依赖**的顶层服务列表。

### 说明
- 完全孤立的服务（既不依赖别人、也没被别人依赖）会**同时出现在两个列表**中。
- `dependencies` 中出现的所有服务名均保证包含在 `services` 中。""",
                "glossary_zh": {
                    "有向边 (directed edge)": "带方向的依赖关系，[A, B] 表示 A 依赖 B。",
                    "Monorepo": "将多个微服务与公共库统一托管在同一个代码仓库中的架构。",
                },
                "hint_ladder_zh": [
                    "用两个集合分别记录：出现在第一个位置的服务（有依赖）和出现在第二个位置的服务（被依赖）。",
                ],
            },
            2: {
                "title_zh": "Part 2：确定性字典序构建顺序",
                "prompt_markdown_zh": """### 题目要求
计算一个合法的单线程构建顺序，确保每个 `dep` 都在依赖它的 `service` **之前**完成构建。

实现 `resolve_build_order(services, dependencies)`（JS/TS 为 `resolveBuildOrder(services, dependencies)`）：
- 当同一时刻有多个服务都满足依赖条件（可以立即构建）时，**总是优先构建字母序最小**的服务名。
- 如果存在循环依赖导致无法完成全部构建，返回空列表 `[]`。
- `dependencies` 中可能出现重复的 `[service, dep]` 边，注意去重，不要重复计算入度。""",
                "glossary_zh": {
                    "拓扑排序 (topological sort)": "让有向无环图中所有依赖项都排在被依赖项之前的线性序列。",
                },
                "hint_ladder_zh": [
                    "使用 Kahn 拓扑排序算法，建边方向为 `dep -> svc`。",
                    "使用最小堆（Min-Heap / 优先队列）维护当前入度为 0 的就绪节点，确保每次弹出字典序最小的服务。",
                ],
            },
            3: {
                "title_zh": "Part 3：最少并行构建波次（Stages）",
                "prompt_markdown_zh": """### 题目要求
CI 集群支持无限并发执行互不依赖的构建任务。请将所有服务划分为**数量最少的串行构建波次（Stages）**：
- 第 0 波次包含所有零依赖的基础服务。
- 第 `k` 波次包含所有“依赖项已在前 `0..k-1` 波次全部构建完成”的服务。
- 每个波次内部按服务名字母序排序。
- 若存在循环依赖，返回 `[]`。""",
                "glossary_zh": {
                    "波次 (stage / wave)": "可同时并行执行的一批互不依赖的任务集合。",
                },
                "hint_ladder_zh": [
                    "采用按层推进的 BFS（Kahn 算法）：每轮循环把当前全部就绪节点作为完整一层输出，再解锁下一层入度归零的节点。",
                ],
            },
        },
    },

    # =========================================================================
    # FRONTEND 1 (Mid): Async Request Pool & Deduplication Client
    # =========================================================================
    "frontend-async-pool-mid": {
        "title_zh": "前端异步并发池、失败重试与请求去重客户端",
        "summary_zh": "用 JS/TS 实现浏览器级并发控制任务池、错误隔离重试器，以及在途请求去重与 TTL 缓存客户端。",
        "discussions": {
            "dq_1": {
                "topic_zh": "JavaScript 事件循环：微任务与宏任务",
                "prompt_zh": "请梳理一下点击事件回调中同时触发 `setTimeout(fn, 0)`、已 resolve 的 `Promise.then(...)` 和 `requestAnimationFrame(...)` 时的执行顺序。为什么一个不断递归创建微任务的 Promise 链会彻底卡死浏览器页面？",
            },
            "dq_2": {
                "topic_zh": "React 大列表渲染性能与输入卡顿排查",
                "prompt_zh": "一个数据看板页面渲染了 2000 行表格外加一个实时搜索框，用户每次敲键盘输入框都明显卡顿。你会怎么一步步定位瓶颈，并采取哪些针对性的 React 优化手段？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：限制最大并发数的异步任务池",
                "prompt_markdown_zh": """### 业务背景
浏览器对同源并发 HTTP 连接数有限制，直接用 `Promise.all` 一次性并发 50 个接口请求既会阻塞网络也会拖慢页面交互。

### 题目要求
实现 `async function runWithConcurrency(tasks, limit)`：
- `tasks` 是一个由无参异步工厂函数组成的数组：`() => Promise<T>`。
- `limit` 为正整数，表示**任意时刻最多同时在执行的任务数**。
- 只要有任意一个在执行的任务完成，就**立刻**补位启动下一个排队任务（**不要**按 `limit` 分批等整批都结束再启下一批！）。
- 返回的 Promise 必须按 **`tasks` 的原始下标顺序**返回所有结果，即使后面的任务比前面的任务更早完成。
- 若 `tasks` 为空数组，立即返回 `[]`；若任意任务 reject，则整体 reject 该错误。

### 示例
```js
const tasks = [
  () => delay(40, "A"),
  () => delay(10, "B"),
  () => delay(10, "C"),
];
// limit = 2：A、B 同时启动 -> 10ms 后 B 完成 -> C 立刻启动 ->
// 最终结果依然严格保持 ["A", "B", "C"]！
```""",
                "glossary_zh": {
                    "工厂函数 (factory function)": "只有被调用时才真正创建并启动 Promise 的函数，避免数组构造时任务就全跑起来。",
                    "Worker 并发池": "启动固定数量的异步 worker 循环，共同从共享下标领取待执行任务。",
                },
                "hint_ladder_zh": [
                    "不要用固定分块 + Promise.all，那样只要块里有一个慢任务，其他槽位就会白白空等。",
                    "启动 `Math.min(limit, tasks.length)` 个共享自增下标 `nextIndex` 的异步 worker 函数。",
                    "每个 worker 在 while 循环里先拿到 `const idx = nextIndex++`，await 执行后写回 `results[idx]` 即可保证原序。",
                ],
            },
            2: {
                "title_zh": "Part 2：支持单任务重试与错误隔离的并发池",
                "prompt_markdown_zh": """### 题目要求
前端弱网环境下接口经常出现偶发失败。请升级实现 `async function runWithRetry(tasks, limit, maxRetries)`：
- 保持相同的最大并发数 `limit` 和原始下标顺序。
- 当某个任务 reject 时，最多额外重试 `maxRetries` 次（即每个任务最多总共尝试 `1 + maxRetries` 次）。
- **错误隔离**：某个任务最终失败**绝不能**导致整批任务中断或外层 Promise reject，而是返回类似 `Promise.allSettled` 风格的结果数组：
  - 成功：`{ status: "fulfilled", value, attempts }`
  - 重试耗尽仍失败：`{ status: "rejected", reason: String(err.message || err), attempts }`
- `attempts` 表示该任务实际被调用的总次数（例如首次即成功则 `attempts = 1`）。""",
                "glossary_zh": {
                    "错误隔离 (error isolation)": "单个子任务异常不会中断并发池中其余任务的正常完成。",
                },
                "hint_ladder_zh": [
                    "在 worker 内部把单个任务的执行包进 `try/catch` 重试循环里，确保失败只记录结果对象而不抛出异常。",
                ],
            },
            3: {
                "title_zh": "Part 3：在途请求去重与 TTL 缓存客户端",
                "prompt_markdown_zh": """### 题目要求
页面上多个 React 组件同时挂载时，经常在同一毫秒并发调用 `get("/api/user/42")`。

请实现 `createRequestClient(fetcher, ttlMs, nowFn = Date.now)`，返回 `{ get(key) }`：
1. **缓存命中**：若 `key` 已有成功缓存且存活时间 `nowFn() - cachedAt < ttlMs`，直接返回缓存值，不调用 `fetcher`。
2. **在途去重（In-Flight Dedup）**：若同一 `key` 的 `fetcher(key)` **正在进行中**，后续并发调用必须复用**同一个在途 Promise**，不能重复发请求。
3. **失败处理**：若 `fetcher(key)` 失败 reject，必须立刻从在途表清理，且**绝不缓存失败结果**——后续再次调用 `get(key)` 必须重新发起请求。""",
                "glossary_zh": {
                    "在途去重 (in-flight deduplication)": "把同一时间针对同一 key 的多个并发调用合并复用到同一条进行中的异步请求上。",
                },
                "hint_ladder_zh": [
                    "维护两个 Map：`cache` 存 `{ value, cachedAt }`，`inFlight` 存正在 pending 的 Promise。",
                    "无论 `.then` 还是 `.catch`，都要及时执行 `inFlight.delete(key)`，防止失败后永久卡死。",
                ],
            },
        },
    },

    # =========================================================================
    # FRONTEND 2 (Junior): Typed Event Bus & Reactive UI State Store
    # =========================================================================
    "frontend-event-store-junior": {
        "title_zh": "事件总线、通配符优先级调度与响应式状态库",
        "summary_zh": "实现可安全退订的发布订阅总线、支持前缀通配与优先级的事件调度器，以及支持浅比较 Selector 缓存的轻量 Store。",
        "discussions": {
            "dq_1": {
                "topic_zh": "SPA 单页应用中的闭包与内存泄漏",
                "prompt_zh": "为什么忘记移除 `window.addEventListener` 或全局事件总线订阅会导致单页应用内存泄漏？React 的 `useEffect` 清理函数是如何避免这类泄漏的？",
            },
            "dq_2": {
                "topic_zh": "自定义弹窗组件的无障碍访问（a11y）",
                "prompt_zh": "如果不依赖第三方组件库、手写一个 Modal 弹窗，对键盘用户和读屏用户而言，有哪些必不可少的键盘焦点管理和 ARIA 属性规范？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：支持安全退订的 Pub/Sub 事件总线",
                "prompt_markdown_zh": """### 题目要求
实现 `createEventBus()`，返回 `{ on, once, emit }`：
- `on(event, listener)`：订阅事件并返回一个**取消订阅函数** `() => void`。
- `once(event, listener)`：订阅最多触发一次的监听器，触发后自动移除；同时也返回一个取消函数，允许调用方在事件触发前提前取消。
- `emit(event, payload)`：按**注册先后顺序**依次调用当前事件的所有监听器。
- **重入安全**：如果某个监听器在 `emit` 执行过程中退订了自己或其他监听器，不能导致本次遍历跳过紧挨着的下一个监听器（提示：遍历前先对当前监听器列表做快照）。""",
                "glossary_zh": {
                    "重入安全 (re-entrancy safety)": "在遍历回调集合的过程中动态增删元素不会破坏当前遍历索引。",
                },
                "hint_ladder_zh": [
                    "在 `emit` 开始时先用 `arr.slice()` 复制一份快照再循环调用。",
                    "`once` 可以直接基于 `on` 封装：在包装回调里先调用 `off()` 再执行原 `fn`。",
                ],
            },
            2: {
                "title_zh": "Part 2：通配符主题匹配与优先级调度",
                "prompt_markdown_zh": """### 题目要求
埋点和日志模块需要按主题分组监听事件，并指定执行优先级。

实现 `createPriorityBus()`，返回 `{ on(pattern, fn, priority = 0), emit(topic, payload) }`：
- `pattern` 支持三种形式：
  - 精确匹配（如 `"cart.add"`）
  - 全局通配符 `"*"`（匹配所有主题）
  - 前缀通配符 `".*"`（例如 `"cart.*"` 匹配 `"cart.add"` 和 `"cart.item.remove"`，但**不能**匹配单独的 `"cart"` 或 `"cart2.add"`）。
- `emit(topic, payload)` 按 **`priority` 从高到低**触发所有命中的监听器；优先级相同时按**先注册先执行（FIFO）**打破平局。
- `on(...)` 返回取消订阅函数。""",
                "glossary_zh": {
                    "前缀通配符": "以 .* 结尾的模式，只匹配同一命名空间下的子主题。",
                },
                "hint_ladder_zh": [
                    "给每次注册分配一个自增序号 `order`，排序时用 `b.priority - a.priority || a.order - b.order`。",
                ],
            },
            3: {
                "title_zh": "Part 3：支持 Selector 浅比较防抖的响应式 Store",
                "prompt_markdown_zh": """### 题目要求
实现类似 Redux / Zustand 的轻量状态库 `createStore(initialState)`，返回 `{ getState, setState, subscribeSelector }`：
- `getState()` 返回当前状态对象。
- `setState(updater)` 同时支持传入部分状态对象（做浅合并 `{ ...state, ...updater }`）或更新函数 `(prevState) => nextState`。
- `subscribeSelector(selector, listener)` 订阅派生切片 `selector(state)`，**仅当切片值在浅比较（Shallow Equality）下确实发生变化时**才调用 `listener(nextSlice, prevSlice)`（基础类型用 `Object.is`，普通对象/数组比较第一层键和值）。
- 返回取消订阅函数。""",
                "glossary_zh": {
                    "浅比较 (shallow equality)": "基础类型按 Object.is 比较；对象或数组只比较第一层属性数量与每个直接属性值是否相等。",
                },
                "hint_ladder_zh": [
                    "订阅时先算好并缓存 `prevSlice = selector(state)`；每次 `setState` 后重新算 `nextSlice` 并用 `shallowEqual` 对比。",
                ],
            },
        },
    },

    # =========================================================================
    # FRONTEND 3 (Senior): Component Tree Query, Patch & Style Cascade Engine
    # =========================================================================
    "frontend-vdom-tree-senior": {
        "title_zh": "虚拟组件树查询、最小化 Diff 补丁与样式继承引擎",
        "summary_zh": "基于 JSON 虚拟 DOM 树实现复合选择器查询、最小化变更 Patch 计算以及 CSS 风格样式继承与显隐级联。",
        "discussions": {
            "dq_1": {
                "topic_zh": "浏览器渲染管线与强制同步布局（Layout Thrashing）",
                "prompt_zh": "请简述浏览器从 DOM/CSSOM 到像素上屏的渲染阶段。什么是强制同步布局（Layout Thrashing）？如果一段循环对 200 个元素交替读取 `offsetHeight` 并修改 `style.height`，你会如何重构？",
            },
            "dq_2": {
                "topic_zh": "前端安全：XSS、CSRF 与 CSP 防御组合",
                "prompt_zh": "Web 应用需要保存登录态 JWT 并渲染用户提交的 Markdown 评论。对比把 Token 存在 `localStorage` 与 `HttpOnly Cookie` 各自的优缺点，并说明需要配套哪些安全措施（CSP、SameSite、XSS 清洗）？",
            },
        },
        "parts": {
            1: {
                "title_zh": "Part 1：UI 组件树复合选择器查询",
                "prompt_markdown_zh": """### 业务背景
我们正在为一个 JSON 虚拟 DOM 树构建轻量级 UI 检查器。每个节点结构为：
`{ id: string, tag: string, classes?: string[], attrs?: Record<string, string>, children?: Node[] }`。

### 题目要求
实现 `queryTree(root, selector)`，按**前序深度优先遍历（Pre-order DFS）**顺序返回所有命中节点的 `id` 数组。
单个复合选择器 `selector` 可以任意组合以下条件（不含空格）：
- 标签名（如 `button`）
- 一个或多个 `.` 开头的类名（如 `.btn.primary`）
- 一个 `#` 开头的 ID（如 `#submit`）
- 例如 `button#submit.btn.primary` 仅在节点同时满足 `tag === "button"`、`id === "submit"` 且 `classes` 同时包含 `"btn"` 与 `"primary"` 时命中。
- 若 `root` 为 null/undefined，返回 `[]`。""",
                "glossary_zh": {
                    "复合选择器": "不含空格、要求同一个节点同时满足标签/ID/多个类名的选择器。",
                    "前序 DFS": "先检查当前节点本身，再从左到右递归遍历其 children。",
                },
                "hint_ladder_zh": [
                    "遍历前先把复合选择器一次性解析成 `{ tag, id, classes }`，再递归做前序 DFS 匹配。",
                ],
            },
            2: {
                "title_zh": "Part 2：虚拟 UI 树最小化 Patch Diff",
                "prompt_markdown_zh": """### 题目要求
给定两棵虚拟 UI 树 `prevNode` 和 `nextNode`（节点结构 `{ tag, props?: Record<string, any>, text?: string, children?: Node[] }`），实现 `diffTrees(prevNode, nextNode)`，返回按子节点下标路径 `path`（根节点为 `[]`）标识的最小变更操作列表：
- 如果 `prevNode.tag !== nextNode.tag`：输出 `{ op: "REPLACE", path, node: nextNode }`，并且**不再递归**比较其子节点。
- 否则：
  - 若 `props` 有新增、修改或删除（被删除的键用 `null` 表示），输出 `{ op: "PROPS", path, changes }`。
  - 若 `(prevNode.text ?? "") !== (nextNode.text ?? "")`，输出 `{ op: "TEXT", path, value: nextNode.text ?? "" }`。
  - 按索引 `0 .. max(lenPrev, lenNext) - 1` 对比 `children`：旧树缺失则 `{ op: "INSERT", path: [...path, i], node }`；新树缺失则 `{ op: "REMOVE", path: [...path, i] }`；都存在则继续递归。""",
                "glossary_zh": {
                    "Reconciliation（协调/Diff）": "对比新旧两棵虚拟树并产出最小化的真实 DOM 更新指令集。",
                },
                "hint_ladder_zh": [
                    "递归携带 `(prev, next, path)`，一旦发现 `prev.tag !== next.tag` 立刻产出 REPLACE 并 return 停止下探。",
                ],
            },
            3: {
                "title_zh": "Part 3：CSS 样式继承与显隐级联解析",
                "prompt_markdown_zh": """### 题目要求
实现 `resolveComputedStyles(root)`，返回树中所有**可见节点**的计算样式映射表 `Record<nodeId, ComputedStyle>`：
- 可继承属性：`"color"`（默认 `"black"`）和 `"fontSize"`（默认 `"16px"`）。子节点未显式声明时自动继承父节点的值。
- 不可继承属性（如 `"margin"`、`"background"`）：仅在节点自身 `node.style` 中显式声明时才保留，绝不传递给子节点。
- **显隐级联**：如果某节点声明了 `style.display === "none"`，必须将该节点**及其整棵子树全部排除**（即使子节点写了 `display: "block"` 也同样不可见）！""",
                "glossary_zh": {
                    "级联继承 (cascade)": "父节点上的特定样式属性向下传递至所有后代节点的过程。",
                },
                "hint_ladder_zh": [
                    "递归时只向下传递可继承属性字典 `{ color, fontSize }`；遇到 `display === 'none'` 直接 return 剪枝整棵子树。",
                ],
            },
        },
    },
}
