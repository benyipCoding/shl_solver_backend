"""Third bilingual technical discussion question (dq_3) for sets with two embedded questions.

Ensures every built-in Karat question set across all 6 Engineering Tracks (Backend, Frontend,
DevOps, Data, QA, ML/AI) includes at least 3 distinct, non-overlapping technical discussion
questions covering practical engineering architecture, reliability, and trade-offs.
"""
from __future__ import annotations

SEED_EXTRA_DISCUSSIONS: dict[str, list[dict]] = {
    # =========================================================================
    # BACKEND (14 sets)
    # =========================================================================
    "backend-badge-audit-mid": [
        {
            "id": "dq_3",
            "topic": "Out-of-Order Events & Audit Pipeline Reliability",
            "topic_zh": "乱序刷卡事件与审计日志可靠性",
            "prompt_en": "Suppose one office building's badge reader temporarily loses network connectivity for 10 minutes, buffers swipes locally, and then flushes them in a burst once connectivity returns. How would you prevent duplicate audit records and avoid false-positive security alerts caused by late-arriving events?",
            "prompt_zh": "假设某栋办公楼的门禁读卡器断网 10 分钟，期间把刷卡记录缓存在本地，恢复网络后一次性批量上报。你会如何防止审计日志重复入库，并避免因事件延迟乱序而触发误报？",
            "key_points": [
                "Assign deterministic event_id (reader_id + device_seq or swipe timestamp) and enforce idempotent upsert/unique constraint",
                "Distinguish event_time (device clock) from ingest_time (server arrival time) in storage and analytics",
                "Use watermarks or a grace window before flagging missing-exit alerts, or re-evaluate affected employee sessions on late arrival",
                "Handle device clock drift via NTP sync and monotonic sequence checks",
            ],
            "follow_ups": [
                "How would you handle backpressure if 50 offline readers reconnect and flush events simultaneously?",
            ],
        },
    ],
    "backend-rate-limiter-senior": [
        {
            "id": "dq_3",
            "topic": "Failure Modes: Fail-Open vs Fail-Closed & Multi-Region Quotas",
            "topic_zh": "限流组件故障降级与多地域配额同步",
            "prompt_en": "If the Redis cluster backing your API gateway rate limiter suffers a 30-second outage, should the gateway fail open or fail closed, and how would you protect downstream services? Furthermore, how would you enforce a global per-tenant rate limit across two active-active regions?",
            "prompt_zh": "如果支撑 API 网关限流的 Redis 集群发生 30 秒故障，网关应该选择放行（fail-open）还是拒绝（fail-closed），如何保护下游服务？另外，如果是双活多地域部署，你会如何控制同一个租户的全局限流配额？",
            "key_points": [
                "Fail-open for public/revenue traffic with local in-memory fallback token buckets to prevent total outage; fail-closed for high-risk auth/payment endpoints",
                "Downstream load shedding, concurrency limits, and circuit breakers as defense-in-depth",
                "Multi-region quota splitting (static or dynamically rebalanced local quota leases) or async gossip/crdt counter sync instead of synchronous cross-region Redis calls",
                "Trade-off between slight over-admission (eventual consistency) and cross-region p99 latency",
            ],
            "follow_ups": [
                "How would you prevent a single noisy tenant from exhausting the fallback in-memory limiter of all other tenants?",
            ],
        },
    ],
    "backend-build-graph-junior": [
        {
            "id": "dq_3",
            "topic": "Error Handling, Logging & Debugging Production Failures",
            "topic_zh": "服务异常处理、结构化日志与线上排障",
            "prompt_en": "Imagine your build service API intermittently returns HTTP 500 errors for a few users, but works fine on your laptop. What information should you log on each request to track down the root cause quickly, and what sensitive data must you be careful NOT to log?",
            "prompt_zh": "假设你的构建服务接口在线上偶发对部分用户返回 500 错误，但在你本地电脑上完全复现不了。你会在每次请求中记录哪些关键日志信息来快速定位根因？又有哪些敏感信息绝对不能直接打进日志？",
            "key_points": [
                "Structured logs with correlation/request ID, user/tenant ID, endpoint, status code, latency, and exception stack trace",
                "Propagate request ID across downstream service calls to trace the full lifecycle",
                "Never log passwords, API tokens, Authorization headers, session cookies, or raw PII/secrets",
                "Use appropriate log levels (INFO/WARN/ERROR) and avoid flooding logs inside hot loops",
            ],
            "follow_ups": [
                "Why is structured JSON logging usually easier to search in production than plain-text print statements?",
            ],
        },
    ],
    "backend-order-ledger-mid": [
        {
            "id": "dq_3",
            "topic": "Transactional Outbox & Reliable Webhook/Event Publishing",
            "topic_zh": "事务性发件箱与支付事件可靠投递",
            "prompt_en": "After committing a ledger entry in PostgreSQL, your service must publish an OrderPaid event to Kafka so fulfillment and email services react. What goes wrong if you simply commit the DB transaction and then call Kafka produce, and how does the Transactional Outbox pattern solve it?",
            "prompt_zh": "在 PostgreSQL 提交一条账本分录后，服务还需要向 Kafka 发送 OrderPaid 事件通知履约和邮件服务。如果直接先提交数据库事务再调用 Kafka 发送，会出现什么问题？事务性发件箱（Transactional Outbox）模式是如何解决的？",
            "key_points": [
                "Dual-write failure: DB commit succeeds but process crashes or Kafka call fails -> lost event and silent inconsistency",
                "Write the domain row and an outbox event row in the SAME local ACID database transaction",
                "A background relay worker or CDC (e.g., Debezium) tails the outbox table and publishes to Kafka with retries",
                "Downstream consumers must be idempotent because outbox relay provides at-least-once delivery",
            ],
            "follow_ups": [
                "How do you prevent the outbox table from growing indefinitely and slowing down queries?",
            ],
        },
    ],
    "backend-cache-ttl-mid": [
        {
            "id": "dq_3",
            "topic": "Hot Keys & Cache Consistency Across Database Replicas",
            "topic_zh": "热点 Key 击穿与主从复制延迟下的缓存一致性",
            "prompt_en": "Suppose one celebrity product key receives 100,000 reads per second on a single Redis shard, saturating its CPU. How would you mitigate this hot-key bottleneck? Also, why can reading from a PostgreSQL read replica right after a write poison your cache with stale data?",
            "prompt_zh": "假设某个爆款商品的 Key 每秒有 10 万次读请求打到同一个 Redis 分片导致 CPU 打满，你会如何缓解热点 Key 瓶颈？另外，为什么写完主库后立刻从 PostgreSQL 只读副本回源填充缓存，会导致脏数据长期滞留？",
            "key_points": [
                "Hot-key mitigation: local in-process L1 cache with short TTL, key salting/sharding across replicas, or read replicas for hot shards",
                "Replica lag race: write commits on primary, cache is invalidated, concurrent reader hits lagging replica and caches old value until TTL expires",
                "Fixes: read-from-primary on cache miss after recent write, delayed double-delete, or versioned/CDC-driven cache updates",
                "Monitor key access distribution and cache hit ratio per namespace",
            ],
            "follow_ups": [
                "What trade-offs do you accept when adding an in-process L1 cache in front of Redis?",
            ],
        },
    ],
    "backend-job-queue-mid": [
        {
            "id": "dq_3",
            "topic": "Graceful Worker Shutdown & Heartbeat Lease Extensions",
            "topic_zh": "异步 Worker 优雅停机与长任务心跳续约",
            "prompt_en": "Your background job workers run inside Kubernetes pods that frequently restart during deployments or autoscaling scale-in. How do you ensure an in-flight job isn't abruptly killed mid-way, and how do you handle jobs that legitimately take longer than the default queue visibility timeout?",
            "prompt_zh": "你的后台任务 Worker 跑在 Kubernetes Pod 里，发布或缩容时经常会重启销毁。你如何避免正在执行的任务被半路强杀？如果某个正常任务耗时超过默认可见性超时时间，又该如何处理？",
            "key_points": [
                "Handle SIGTERM cleanly: stop polling new jobs, finish active jobs within terminationGracePeriodSeconds, then exit",
                "Heartbeat / lease renewal thread periodically extends visibility timeout while the worker is healthy and making progress",
                "Cap maximum total lease/execution time so truly hung workers still time out and get reclaimed",
                "Pair with idempotent checkpoints or fencing tokens in case a stale worker wakes up after GC pause",
            ],
            "follow_ups": [
                "What happens if a worker freezes during a stop-the-world GC pause and another worker picks up the same job?",
            ],
        },
    ],
    "backend-feature-flag-mid": [
        {
            "id": "dq_3",
            "topic": "Progressive Rollouts, Telemetry Correlation & Flag Debt",
            "topic_zh": "灰度放量监控关联与 Feature Flag 技术债治理",
            "prompt_en": "Suppose your team rolls out a risky checkout refactor behind a feature flag from 1% to 25% of users. How would you correlate error-rate spikes directly with the flag evaluation, and what engineering practices prevent stale flags from turning the codebase into unmaintainable spaghetti?",
            "prompt_zh": "假设团队用 Feature Flag 把一次高风险的结账逻辑重构从 1% 灰度放到 25%。你会如何把线上报错率飙升与具体 Flag 命中结果关联起来？长期来看，如何防止废弃 Flag 堆积把代码库变成难以维护的分支迷宫？",
            "key_points": [
                "Emit structured flag evaluation events (flag_key, variant, rule_id) attached to request traces/metrics/logs",
                "Compare error rate and latency between treatment vs control cohorts with automated rollback triggers",
                "Enforce flag ownership, expiration dates, and CI/lint checks for permanent vs temporary release flags",
                "Keep flag evaluation at clean architectural boundaries rather than scattering conditionals deep in business logic",
            ],
            "follow_ups": [
                "Why is it risky to evaluate the same randomized flag twice inside a single HTTP request?",
            ],
        },
    ],
    "backend-inventory-lock-senior": [
        {
            "id": "dq_3",
            "topic": "Fencing Tokens, Distributed Lock Failures & Saga Compensation",
            "topic_zh": "分布式锁 Fencing Token 与跨服务 Saga 补偿",
            "prompt_en": "During a flash sale, Worker A acquires a Redis lock to reserve inventory, pauses for 15 seconds due to a GC pause while its lock expires, and Worker B acquires the lock and sells the same last unit. Why is a simple Redis lock unsafe here, and how do fencing tokens or Saga compensations guarantee correctness?",
            "prompt_zh": "秒杀期间，Worker A 拿到 Redis 锁准备扣减最后一件库存，但因 GC 停顿了 15 秒导致锁自动过期，此时 Worker B 拿到锁卖掉了同一件商品。为什么单纯靠 Redis 锁在这里不安全？如何通过 Fencing Token 或 Saga 补偿机制保证最终正确性？",
            "key_points": [
                "Lock TTL expiry during process/network pause breaks mutual exclusion once the paused client resumes",
                "Fencing token: monotonically increasing token issued with each lock and validated by the storage layer (reject stale writes with lower token)",
                "Conditional atomic DB update (e.g., WHERE stock >= qty AND version = expected) as the ultimate source-of-truth guard",
                "Saga pattern with explicit compensating actions (refund/restock) when downstream payment succeeds after reservation expires",
            ],
            "follow_ups": [
                "If a database already supports atomic conditional UPDATE, when do you still need a distributed lock?",
            ],
        },
    ],
    "backend-distributed-trace-senior": [
        {
            "id": "dq_3",
            "topic": "Tracing Overhead, High-Cardinality Span Attributes & PII Scrubbing",
            "topic_zh": "链路追踪性能开销、高基数标签与敏感数据脱敏",
            "prompt_en": "Your engineering team enabled OpenTelemetry tracing across 80 microservices, and suddenly trace ingestion costs tripled while p99 latency increased by 15ms. What are the most common causes of tracing overhead and cost blowups, and how would you govern span attributes and PII across teams?",
            "prompt_zh": "团队在 80 个微服务上全量接入 OpenTelemetry 后，链路采集费用突然翻了三倍，且服务 p99 延迟增加了 15 毫秒。造成链路开销和成本失控的常见原因是什么？你如何在多团队间治理 Span 标签基数与 PII 脱敏？",
            "key_points": [
                "Synchronous span export or unbuffered network calls on the request hot path instead of async batching exporters",
                "Over-instrumentation (creating spans inside tight loops) and unbounded high-cardinality tags or full request bodies",
                "Collector-level PII redaction processors, allowlists for span attributes, and dynamic rate/tail sampling rules",
                "Drop-on-overload bounded queues so telemetry backpressure never degrades production application latency",
            ],
            "follow_ups": [
                "How do you decide what belongs in metrics vs structured logs vs distributed traces?",
            ],
        },
    ],
    "backend-log-compaction-senior": [
        {
            "id": "dq_3",
            "topic": "Write/Read/Space Amplification & Backup Consistency in Storage Engines",
            "topic_zh": "存储引擎读写空间放大权衡与在线热备一致性",
            "prompt_en": "Compare size-tiered compaction and leveled compaction in an LSM-tree storage engine in terms of write amplification, read amplification, and temporary disk space overhead. Also, how can you take a consistent point-in-time snapshot backup while writes and compactions are actively running?",
            "prompt_zh": "请对比 LSM-Tree 存储引擎中 Size-Tiered Compaction 与 Leveled Compaction 在写放大、读放大和临时磁盘空间占用上的权衡。另外，在持续写入和后台 Compaction 同时进行时，如何安全地做一份时间点一致的热备份？",
            "key_points": [
                "Size-tiered: lower write amplification, higher read amplification and up to ~50% temporary disk space overhead during merges",
                "Leveled: lower space amplification and predictable read amplification (non-overlapping key ranges per level), higher write amplification",
                "Consistent snapshots leverage immutable SSTables via hard links + manifest file + current WAL offset (pinning files from deletion until backup finishes)",
                "Bloom filters and block caches mitigate read amplification across levels",
            ],
            "follow_ups": [
                "Why can a spike in background compaction hurt foreground p99 tail latency, and how do storage engines throttle it?",
            ],
        },
    ],
    "backend-url-shortener-junior": [
        {
            "id": "dq_3",
            "topic": "Short-Code Collisions, Input Validation & Open-Redirect Security",
            "topic_zh": "短链冲突处理、输入校验与安全防护",
            "prompt_en": "In a URL shortener service, how would you generate unique short codes without collisions as traffic grows? Also, what basic validation and security checks should you perform before accepting a user-submitted destination URL?",
            "prompt_zh": "在短链服务里，随着业务量增长，你会如何生成短码以避免冲突？另外，在接收用户提交的目标长链接之前，应该做哪些基本的合法性校验和安全防护？",
            "key_points": [
                "Use auto-increment/distributed ID + Base62 encoding OR random codes backed by a DB unique constraint with retry on collision",
                "Validate URL scheme allowlist (http/https only) to block javascript: or data: XSS payloads",
                "Prevent self-redirect loops (pointing to the shortener domain itself) and enforce max URL length",
                "Apply rate limiting and optional blocklist/safe-browsing checks to curb phishing abuse",
            ],
            "follow_ups": [
                "Why might sequential Base62 IDs be a privacy concern for some customers, and how could you make them harder to guess?",
            ],
        },
    ],
    "backend-shopping-cart-junior": [
        {
            "id": "dq_3",
            "topic": "Cart Persistence, Guest-to-User Merge & Price Staleness",
            "topic_zh": "购物车持久化、游客登录合并与价格过期校验",
            "prompt_en": "A shopper adds 3 items to their cart while logged out, then signs into their account which already had 2 items in its saved cart. How should the backend merge the two carts cleanly, and why should checkout never trust item prices sent from the browser?",
            "prompt_zh": "用户在未登录状态下往购物车加了 3 件商品，随后登录账号发现账号里原本就有 2 件商品。后端应该如何合理合并这两个购物车？另外，为什么结账接口绝对不能信任前端传过来的商品单价？",
            "key_points": [
                "Store guest cart by anonymous session/cookie ID and merge by SKU on login (summing quantities or taking max, enforcing stock/per-user limits)",
                "Run merge idempotently and clear guest cart after committing so refresh doesn't double-count",
                "Client payloads can be tampered with in DevTools/curl; always re-fetch authoritative prices, discounts, and tax rules on the server at checkout",
                "Surface a clear notification if a product's price changed or went out of stock since it was added to cart",
            ],
            "follow_ups": [
                "Should a shopping cart be stored in Redis, a relational database, or browser localStorage? What are the trade-offs?",
            ],
        },
    ],
    "backend-meeting-rooms-junior": [
        {
            "id": "dq_3",
            "topic": "Preventing Double Bookings Under Concurrent Requests",
            "topic_zh": "高并发场景下防止会议室重复预订",
            "prompt_en": "Two employees click 'Book Room A from 2:00 PM to 3:00 PM' at the exact same millisecond. If your code first runs a SELECT query to check availability and then runs an INSERT, why can both bookings still succeed, and how would you prevent that double-booking bug?",
            "prompt_zh": "两位员工在同一毫秒点击「预订 A 会议室 14:00-15:00」。如果你的代码先执行一条 SELECT 查询是否空闲，再执行 INSERT 写入，为什么依然可能出现两人同时预订成功的 Bug？你会如何彻底避免？",
            "key_points": [
                "Check-then-act race condition (TOCTOU): both transactions read 'no conflict' concurrently before either commits",
                "Database-level protection: PostgreSQL exclusion constraint (e.g., gist on room_id + tstzrange) or row-level locking on the room record (SELECT ... FOR UPDATE)",
                "Unique constraint on fixed time slots if bookings are slot-based",
                "Return HTTP 409 Conflict cleanly to the losing request rather than a 500 error",
            ],
            "follow_ups": [
                "Why is application-memory locking (like a Python mutex) insufficient once you run multiple backend server instances?",
            ],
        },
    ],
    "backend-support-tickets-junior": [
        {
            "id": "dq_3",
            "topic": "API Filtering, Input Validation & Preventing SQL Injection",
            "topic_zh": "列表多条件筛选、参数校验与防 SQL 注入",
            "prompt_en": "Users want to filter support tickets by status, priority, assignee, and a free-text keyword search, plus sort by created_at or updated_at. How would you build this dynamic SQL query safely without risking SQL injection, especially for the dynamic ORDER BY column?",
            "prompt_zh": "用户希望工单列表支持按状态、优先级、处理人、关键字搜索多条件筛选，并支持按创建时间或更新时间动态排序。你会如何安全地拼装这种动态 SQL 查询以杜绝 SQL 注入，尤其是动态 ORDER BY 字段？",
            "key_points": [
                "Always use parameterized queries / bound placeholders (or ORM query builders) for filter values—never string concatenation",
                "SQL parameters cannot bind column names or ASC/DESC keywords; validate `sort_by` and `sort_order` against an explicit server-side allowlist",
                "Validate pagination limits (cap max page_size) and escape LIKE wildcards if needed",
                "Add appropriate indexes on commonly filtered columns (e.g., status, assignee_id, created_at)",
            ],
            "follow_ups": [
                "Why can a leading-wildcard search like `LIKE '%timeout%'` become slow on a large tickets table?",
            ],
        },
    ],

    # =========================================================================
    # FRONTEND (14 sets)
    # =========================================================================
    "frontend-async-pool-mid": [
        {
            "id": "dq_3",
            "topic": "Request Cancellation, AbortController & Race Conditions in UI",
            "topic_zh": "前端异步请求取消、AbortController 与竞态防护",
            "prompt_en": "Suppose a user clicks Tab A (which triggers a slow 2-second fetch) and immediately switches to Tab B (which returns in 100ms). Without safeguards, Tab A's stale response arrives later and overwrites Tab B's screen. How would you prevent this stale-response race condition in React or vanilla JS?",
            "prompt_zh": "假设用户先点了 Tab A（触发一个耗时 2 秒的接口请求），紧接着立刻切到 Tab B（100 毫秒就返回了）。如果不做处理，Tab A 的旧响应后返回就会覆盖掉 Tab B 的界面。你会如何在 React 或原生 JS 中彻底避免这种竞态问题？",
            "key_points": [
                "Pass an AbortController signal into fetch and call abort() inside useEffect cleanup or before starting the next request",
                "Track a monotonically increasing request ID or local `cancelled` boolean flag so late responses are ignored even if abort isn't supported",
                "Handle AbortError gracefully without showing a false error toast to the user",
                "Bonus: caching/deduplication libraries (React Query / SWR) manage key-scoped staleness automatically",
            ],
            "follow_ups": [
                "Does calling `controller.abort()` guarantee the backend stops processing the request?",
            ],
        },
    ],
    "frontend-event-store-junior": [
        {
            "id": "dq_3",
            "topic": "Client-Side State Storage: Memory vs localStorage vs Cookies",
            "topic_zh": "浏览器端存储选型：内存、localStorage 与 Cookie",
            "prompt_en": "When building a web app, how do you decide what data belongs in React/JS memory, what belongs in localStorage or sessionStorage, and what should stay in an HttpOnly cookie? What risks come with storing auth tokens in localStorage?",
            "prompt_zh": "开发 Web 应用时，你如何区分哪些状态适合放在前端内存里、哪些放进 localStorage/sessionStorage、哪些应该用 HttpOnly Cookie？把登录 Token 存在 localStorage 有什么安全风险？",
            "key_points": [
                "JS memory: ephemeral UI state (modals, form drafts, in-flight loading); cleared on refresh",
                "localStorage/sessionStorage: non-sensitive user preferences (theme, layout ratio, draft filters); synchronous API and ~5MB quota",
                "HttpOnly + Secure + SameSite cookies: authentication session tokens because JS cannot read them even if XSS occurs",
                "Any XSS script can exfiltrate tokens stored in localStorage",
            ],
            "follow_ups": [
                "If you switch authentication to HttpOnly cookies, what other web vulnerability do you need to defend against?",
            ],
        },
    ],
    "frontend-vdom-tree-senior": [
        {
            "id": "dq_3",
            "topic": "Core Web Vitals (LCP, INP, CLS) & Bundle Optimization",
            "topic_zh": "Core Web Vitals 性能指标优化与前端包体治理",
            "prompt_en": "A content-heavy web app has poor LCP (4.2s) and high INP (380ms) on mid-tier mobile devices. How would you diagnose the bottlenecks in Chrome DevTools, and what concrete architectural changes would you make to improve both metrics?",
            "prompt_zh": "一个内容密集型 Web 应用在中端移动设备上的 LCP 高达 4.2 秒，INP 达到 380 毫秒。你会如何用 Chrome DevTools 定位瓶颈，并采取哪些具体优化手段来同时改善这两个核心指标？",
            "key_points": [
                "LCP: inspect Performance/Network waterfall; eliminate render-blocking CSS/JS, preload hero image with fetchpriority='high', use SSR/streaming & CDN caching",
                "INP: profile long main-thread tasks (>50ms) during interactions; break up heavy JS work (startTransition, scheduling/yielding, Web Workers), reduce DOM size & excessive re-renders",
                "Bundle hygiene: route-level code splitting, tree-shaking, lazy loading below-the-fold widgets and heavy third-party scripts",
                "Measure with Real User Monitoring (RUM) field data, not just synthetic Lighthouse lab runs",
            ],
            "follow_ups": [
                "Why can server-side rendering (SSR) still suffer from poor INP right after the page becomes visible?",
            ],
        },
    ],
    "frontend-router-matcher-mid": [
        {
            "id": "dq_3",
            "topic": "URL State as Source of Truth & Deep-Linking Design",
            "topic_zh": "URL 状态管理、深链接与刷新恢复设计",
            "prompt_en": "In a data-heavy dashboard with search filters, sorting, active tabs, and pagination, what are the benefits and pitfalls of storing filter state in URL query parameters instead of component state? How do you avoid polluting the browser's Back button history on every keystroke?",
            "prompt_zh": "在一个带筛选、排序、分页和标签页的数据后台里，把筛选状态同步到 URL Query 参数而不是只存在组件 state 里有哪些好处与坑点？如何避免用户每敲一个字就污染浏览器后退历史？",
            "key_points": [
                "Benefits: shareable deep links, refresh persistence, natural browser back/forward navigation",
                "Pitfalls: string serialization/validation (malformed params), URL length limits, and keeping URL and UI state cleanly synchronized without loops",
                "Use `history.replaceState` (or router `replace: true`) + debouncing for live typing/filter tweaks; use `pushState` for deliberate page/tab transitions",
                "Always sanitize and fall back to safe defaults if query params contain invalid values",
            ],
            "follow_ups": [
                "What should happen to the `page` query parameter when the user changes a search filter?",
            ],
        },
    ],
    "frontend-form-validator-mid": [
        {
            "id": "dq_3",
            "topic": "Client vs Server Validation & Multi-Step Form Resilience",
            "topic_zh": "前后端校验分工与多步骤表单容错设计",
            "prompt_en": "Why is client-side validation never a replacement for server-side validation, and how should a frontend form cleanly display field-level validation errors returned by a 422 API response? How would you protect users from losing data in a long multi-step form if they accidentally close the tab?",
            "prompt_zh": "为什么前端表单校验永远不能替代后端校验？当接口返回 422 字段级校验错误时，前端该如何优雅地映射并提示给用户？对于很长的多步骤表单，如何防止用户误关页面导致填写内容丢失？",
            "key_points": [
                "Client validation gives instant UX feedback; server validation enforces security, business invariants, and DB constraints",
                "Map structured server error payloads `{field: message}` back to specific inputs, scroll/focus the first invalid field, and show a top summary for non-field errors",
                "Persist non-sensitive drafts periodically to sessionStorage/localStorage (versioned by schema) and warn on `beforeunload` when form is dirty",
                "Prevent duplicate submissions by disabling submit button / tracking in-flight state + idempotency token",
            ],
            "follow_ups": [
                "When should you validate a field onChange vs onBlur vs onSubmit to avoid annoying users?",
            ],
        },
    ],
    "frontend-virtual-list-mid": [
        {
            "id": "dq_3",
            "topic": "Keyboard Navigation, Find-in-Page & Accessibility in Virtualized Lists",
            "topic_zh": "虚拟列表中的键盘导航、无障碍与页内搜索限制",
            "prompt_en": "Virtualizing a 50,000-row table dramatically improves rendering speed, but breaks native browser Ctrl+F search and can confuse screen readers or keyboard Tab navigation. What trade-offs does DOM virtualization introduce, and how can you mitigate accessibility and search UX gaps?",
            "prompt_zh": "对 5 万行表格做虚拟滚动能大幅提升渲染性能，但会破坏浏览器原生 Ctrl+F 搜索，也可能影响读屏器和键盘焦点管理。虚拟化会带来哪些体验权衡？你会如何弥补无障碍和搜索方面的短板？",
            "key_points": [
                "Off-screen rows are unmounted from the DOM, breaking Ctrl+F, native sticky focus, and screen-reader item counts",
                "Set proper ARIA grid/listbox roles with `aria-rowcount` / `aria-rowindex` (or `aria-setsize` / `aria-posinset`) so assistive tech knows total size",
                "Implement programmatic in-app search/filter + `scrollToIndex` instead of relying on browser Ctrl+F",
                "Use roving tabindex and ensure focused/overscan rows aren't abruptly unmounted mid-interaction",
            ],
            "follow_ups": [
                "How do you decide whether a list actually needs virtualization versus simple pagination or infinite scroll?",
            ],
        },
    ],
    "frontend-undo-history-mid": [
        {
            "id": "dq_3",
            "topic": "Offline Resilience, Autosave & Conflict Handling in Rich Editors",
            "topic_zh": "富文本/画布编辑器的自动保存、离线容错与冲突处理",
            "prompt_en": "In a browser-based document or canvas editor with undo/redo, users expect their work to autosave continuously without blocking typing. How would you design debounced autosave with offline detection, and what should happen if the user edits the same document in two open browser tabs?",
            "prompt_zh": "在支持撤销重做的浏览器文档或画布编辑器中，用户期望内容自动保存且不卡顿输入。你会如何设计防抖自动保存与断网容错？如果用户同时在两个浏览器标签页编辑同一份文档，该如何处理冲突？",
            "key_points": [
                "Debounce autosave (plus max-wait cap), serialize off the hot typing path, and maintain clear saved/saving/offline UI status",
                "Queue unsaved mutations in IndexedDB/localStorage when offline and retry with backoff on reconnect",
                "Detect concurrent edits via optimistic version numbers / ETags (HTTP 409/412) and cross-tab BroadcastChannel/storage events",
                "Prompt user to merge/reload or use CRDT/OT if true real-time multi-tab collaboration is required",
            ],
            "follow_ups": [
                "Why is IndexedDB preferred over localStorage for large editor documents?",
            ],
        },
    ],
    "frontend-reactive-signals-senior": [
        {
            "id": "dq_3",
            "topic": "State Architecture: Server Cache vs Local UI State vs Global Store",
            "topic_zh": "大型前端状态分层：服务端缓存、全局 Store 与局部状态",
            "prompt_en": "In a large frontend codebase, teams often dump API responses, form inputs, and modal flags all into one global store, causing performance regressions and tangled dependencies. How do you classify and separate different kinds of frontend state, and when would you choose signals/atoms vs Redux/Zustand vs a server-state cache?",
            "prompt_zh": "在大型前端项目里，团队经常把接口数据、表单输入和弹窗开关全塞进同一个全局 Store，导致性能下降和依赖缠绕。你会如何对前端状态做清晰分层？什么场景选细粒度 Signals/Atoms、Zustand/Redux 或服务端缓存库？",
            "key_points": [
                "Separate server state (remote async cache with staleness/revalidation -> React Query/SWR) from client UI state",
                "Keep ephemeral UI state co-located in local component state; lift only truly shared cross-tree state (auth, theme, workspace context)",
                "URL state for navigation/filterable views; fine-grained signals/selectors to avoid cascading full-subtree re-renders",
                "Normalize relational entities only when multiple views mutate the same records simultaneously",
            ],
            "follow_ups": [
                "How do you prevent selector over-subscription or accidental object-reference churn from triggering unnecessary re-renders?",
            ],
        },
    ],
    "frontend-query-cache-senior": [
        {
            "id": "dq_3",
            "topic": "HTTP Caching Headers, CDN Interaction & Cache Busting",
            "topic_zh": "HTTP 缓存策略、CDN 联动与静态资源版本更新",
            "prompt_en": "How do `Cache-Control: max-age`, `stale-while-revalidate`, `ETag`, and `Vary` headers work together between the browser, CDN, and API origin? Specifically, how do you cache hashed JS bundles aggressively while ensuring users immediately get a new HTML entry point after deployment?",
            "prompt_zh": "浏览器、CDN 和源站之间，Cache-Control 的 max-age、stale-while-revalidate、ETag 和 Vary 响应头是如何协同工作的？具体来说，如何对带哈希的 JS 资源做超长强缓存，同时确保每次发版用户都能立刻拿到最新的 HTML 入口？",
            "key_points": [
                "Content-hashed static assets (JS/CSS): `Cache-Control: public, max-age=31536000, immutable` for zero revalidation",
                "HTML entry point (`index.html`): `Cache-Control: no-cache` (or short max-age + ETag/Last-Modified) so browser revalidates before serving stale manifest",
                "`stale-while-revalidate` serves cached response instantly while refreshing asynchronously in background",
                "`Vary` header (e.g. Accept-Encoding, Authorization) prevents serving compressed or user-specific payloads to the wrong client",
            ],
            "follow_ups": [
                "What happens if a user stays on an old open tab and lazy-loads a JS chunk that was deleted in a newer deployment?",
            ],
        },
    ],
    "frontend-layout-flexbox-senior": [
        {
            "id": "dq_3",
            "topic": "Design System Tokens, Responsive Breakpoints & Container Queries",
            "topic_zh": "设计系统 Token、响应式断点与 CSS Container Queries",
            "prompt_en": "When building a reusable dashboard widget library that can be embedded in a narrow sidebar or a full-width panel, why do traditional viewport media queries fall short? How do CSS Container Queries and CSS Custom Properties (design tokens) improve component encapsulation and theming?",
            "prompt_zh": "在开发一套既可能放进窄侧边栏、又可能放进宽主区域的可复用仪表盘组件库时，传统的视口媒体查询（Media Queries）有什么局限？CSS Container Queries 和 CSS Custom Properties（设计 Token）是如何提升组件封装性与主题切换能力的？",
            "key_points": [
                "Media queries react only to viewport width, not the actual parent slot width where a reusable widget is placed",
                "CSS Container Queries (`container-type: inline-size` + `@container`) make components truly context-independent",
                "CSS Custom Properties cascade cleanly across light/dark themes without runtime JS re-renders or CSS-in-JS recalculation",
                "Watch out for layout containment constraints (e.g., intrinsic sizing requires inline-size containment rather than size containment)",
            ],
            "follow_ups": [
                "How do you avoid Flash of Unstyled/Wrong Theme (FOUC) when rendering dark mode with SSR?",
            ],
        },
    ],
    "frontend-search-autocomplete-junior": [
        {
            "id": "dq_3",
            "topic": "Handling Slow Networks, Loading States & Empty/Error UX",
            "topic_zh": "弱网加载态、错误兜底与搜索体验细节",
            "prompt_en": "When a user types into a search autocomplete box on a slow 3G connection, what UI states do you need to handle besides the happy path of showing results? How do you avoid showing stale results from an earlier typed query?",
            "prompt_zh": "用户在较慢的 3G 网络下使用搜索联想框时，除了正常展示结果外，前端还需要考虑哪些界面状态？如何避免用户删改关键词后，较早发出的慢请求后返回反而覆盖掉最新联想结果？",
            "key_points": [
                "Explicit states: idle, loading spinner/skeleton, empty 'no matches' state, and retryable error state",
                "Cancel previous in-flight fetch via AbortController or ignore responses whose query no longer matches the current input value",
                "Handle minimum query length / whitespace trimming and clear dropdown when input becomes empty",
                "Optional short in-memory cache per query string so pressing Backspace feels instant",
            ],
            "follow_ups": [
                "Why might showing a loading spinner immediately on every 50ms request make the UI feel flickery?",
            ],
        },
    ],
    "frontend-table-filter-sort-junior": [
        {
            "id": "dq_3",
            "topic": "Client-Side vs Server-Side Filtering, Sorting & Pagination",
            "topic_zh": "表格前端筛选排序与后端分页查询的选型权衡",
            "prompt_en": "Suppose your React table currently fetches all rows once and filters/sorts them in JavaScript. At what point does this client-side approach break down, and what changes are needed when migrating to server-side filtering, sorting, and pagination?",
            "prompt_zh": "假设你的 React 表格目前是一次性把全量数据拉到前端，在 JS 里做筛选和排序。随着数据量增长，这种方式会在什么地方遇到瓶颈？迁移到后端筛选、排序和分页时，前后端需要做哪些调整？",
            "key_points": [
                "Client-side breaks down as row count grows (thousands+ rows): large JSON payload, slow network/parse time, high browser memory, stale data",
                "Server-side passes query params (`page`, `pageSize`, `sortBy`, `sortOrder`, filter params) and returns `{items, totalCount}`",
                "UI must show loading states on filter/sort changes, reset to page 1 when filters change, and debounce text filters",
                "Cross-page row selection and export require explicit server support rather than local array slicing",
            ],
            "follow_ups": [
                "If a table only ever has 80 rows, why might keeping client-side filtering actually be a better user experience?",
            ],
        },
    ],
    "frontend-notification-toast-junior": [
        {
            "id": "dq_3",
            "topic": "Timers, Cleanup in React Effects & Toast Accessibility",
            "topic_zh": "React 定时器内存清理与 Toast 无障碍播报",
            "prompt_en": "Auto-dismissing toast notifications typically rely on `setTimeout`. What bugs can happen if you don't clean up timers when a toast is manually closed or unmounted? Also, how should you make toast messages accessible to screen-reader users without stealing keyboard focus?",
            "prompt_zh": "自动消失的 Toast 提示通常依赖 setTimeout。如果用户手动关闭或组件卸载时没有清理定时器，会引发什么问题？另外，如何让读屏器用户及时听到 Toast 提示，同时又不会粗暴抢走当前的键盘焦点？",
            "key_points": [
                "Always store timer IDs and call `clearTimeout` on manual dismiss, hover-pause, or component unmount to avoid memory leaks and stale state updates",
                "Pause auto-dismiss timer on mouse hover or focus so users have time to read longer messages",
                "Use ARIA live regions (`role='status'` / `aria-live='polite'` for info, `role='alert'` / `aria-live='assertive'` for urgent errors) without moving keyboard focus",
                "Cap maximum visible toasts and deduplicate repeated error toasts during network blips",
            ],
            "follow_ups": [
                "Why is it usually bad UX to auto-dismiss a critical error toast after 2 seconds?",
            ],
        },
    ],
    "frontend-tree-menu-junior": [
        {
            "id": "dq_3",
            "topic": "Recursive UI Components, Memoization & Keyboard Tree Navigation",
            "topic_zh": "递归组件渲染优化与树形菜单键盘交互",
            "prompt_en": "When rendering a deeply nested folder/tree menu in React, toggling one leaf node's checkbox can accidentally re-render the entire tree. How would you structure your component props and memoization to keep updates fast, and what keyboard interactions do users expect in a tree menu?",
            "prompt_zh": "在 React 中渲染深层嵌套的文件夹/树形菜单时，勾选一个叶子节点很容易触发整棵树重新渲染。你会如何设计组件结构和缓存策略来减少无谓渲染？树形菜单通常还需要支持哪些基础键盘操作？",
            "key_points": [
                "Use stable unique node IDs as React `key`s and wrap tree node items in `React.memo` with stable callbacks (`useCallback`) or pass IDs down",
                "Avoid mutating nested objects in place; use normalized node map (`byId`) or targeted path updates so unaffected branches keep referential equality",
                "Render children lazily only when a folder node is expanded (`isExpanded`) to keep DOM node count small",
                "Keyboard support: ArrowUp/ArrowDown to move focus, ArrowRight to expand, ArrowLeft to collapse, Enter/Space to select",
            ],
            "follow_ups": [
                "How would you handle loading subfolders dynamically from an API the first time a user expands a node?",
            ],
        },
    ],

    # =========================================================================
    # DEVOPS / SRE (14 sets)
    # =========================================================================
    "devops-incident-alerts-mid": [
        {
            "id": "dq_3",
            "topic": "SLO Error Budgets & Symptom-Based vs Cause-Based Alerting",
            "topic_zh": "SLO 错误预算与基于用户症状的告警设计",
            "prompt_en": "Your on-call team gets paged 20 times a week for CPU > 80% alerts even when users experience zero latency or error impact. How would you redesign alerting around SLIs, SLOs, and multi-window burn rates so pages only fire when user experience is truly at risk?",
            "prompt_zh": "值班团队每周因为「CPU 超过 80%」被叫醒 20 次，但实际用户侧延迟和报错率完全正常。你会如何围绕 SLI、SLO 和多时间窗口错误预算消耗率（Burn Rate）重新设计告警体系，做到只在真正影响用户体验时才触发值班电话？",
            "key_points": [
                "Page on user-facing symptoms (availability error rate, p99 latency) rather than raw infrastructure causes like CPU",
                "Define clear SLIs and SLOs (e.g., 99.9% success over 30 days) with an explicit error budget",
                "Use multi-window, multi-burn-rate alerts (fast burn for sudden outages, slow burn for gradual leaks) to balance detection speed and precision",
                "Demote CPU/disk utilization checks to dashboards or low-priority ticket alerts unless approaching hard exhaustion",
            ],
            "follow_ups": [
                "What should an engineering team do operationally when a service burns through 100% of its monthly error budget?",
            ],
        },
    ],
    "devops-rolling-deploy-senior": [
        {
            "id": "dq_3",
            "topic": "Zero-Downtime Database Schema Migrations & Backward Compatibility",
            "topic_zh": "零停机数据库变更与向后兼容发布策略",
            "prompt_en": "During a rolling deployment, old v1 pods and new v2 pods run side by side against the same production database. Suppose v2 wants to rename a column or drop a legacy column in PostgreSQL. Why will a direct `ALTER TABLE RENAME COLUMN` cause an outage, and how does the expand-and-contract migration pattern prevent it?",
            "prompt_zh": "滚动发布期间，旧版 v1 Pod 和新版 v2 Pod 会同时连接同一个生产数据库。如果 v2 需要重命名或删除 PostgreSQL 的某个字段，为什么直接执行 ALTER TABLE RENAME COLUMN 会引发线上故障？「扩展-收缩（Expand & Contract）」迁移模式该如何分步操作？",
            "key_points": [
                "Running v1 pods still query the old column name, so immediate rename/drop breaks live traffic; DDL locks can also block queries",
                "Expand phase: add new column (nullable/non-blocking), deploy code dual-writing both columns, backfill historical rows in throttled batches",
                "Switch reads to the new column once backfill & verification finish, then stop writing old column",
                "Contract phase: drop old column only in a later release after zero pods reference it",
            ],
            "follow_ups": [
                "Why can adding an index in PostgreSQL block production writes, and how do you avoid locking the table?",
            ],
        },
    ],
    "devops-env-config-junior": [
        {
            "id": "dq_3",
            "topic": "Configuration Validation, Fail-Fast Startup & Rollback Safety",
            "topic_zh": "配置启动强校验、快速失败与配置回滚安全",
            "prompt_en": "A developer accidentally deploys a staging database URL or leaves an API_KEY blank in production environment variables, and the app starts up silently only to crash 20 minutes later when a user hits checkout. How would you make configuration errors fail fast at startup and keep config changes safely rollback-able?",
            "prompt_zh": "某位同学不小心把测试环境数据库地址或者空白的 API_KEY 填进了生产环境变量，应用启动时没报错，结果 20 分钟后用户下单时才崩溃。你会如何让配置错误在启动阶段立刻暴露（Fail-Fast），并确保配置变更可安全回滚？",
            "key_points": [
                "Validate all required config keys, types, and formats (e.g., Pydantic/schema validation) at process boot before accepting traffic",
                "Combine startup validation with readiness/startup probes so Kubernetes halts a broken rollout before terminating healthy old pods",
                "Version-control non-secret configs (GitOps / immutable ConfigMaps) and store secrets in a versioned secret manager so rollbacks restore both code and config",
                "Separate environment namespaces strictly (staging vs prod IAM/network isolation) so prod pods cannot reach staging DBs",
            ],
            "follow_ups": [
                "Why is editing a ConfigMap in place inside a running cluster riskier than creating versioned/hashed ConfigMaps?",
            ],
        },
    ],
    "devops-ci-dag-runner-mid": [
        {
            "id": "dq_3",
            "topic": "Supply-Chain Security, Dependency Pinning & Reproducible Builds",
            "topic_zh": "CI/CD 供应链安全、依赖锁版本与可复现构建",
            "prompt_en": "A public npm/PyPI package or third-party GitHub Action your CI pipeline depends on gets compromised overnight. What concrete defenses would you build into your CI/CD pipelines to limit blast radius and keep builds reproducible?",
            "prompt_zh": "如果你的 CI 流水线依赖的某个开源 npm/PyPI 包或第三方 GitHub Action 突然遭遇投毒，你会在 CI/CD 体系里建立哪些防线来控制爆炸半径并保证构建可复现？",
            "key_points": [
                "Pin third-party actions by immutable commit SHA (not mutable tags like @v2) and lock dependencies via lockfiles + hash verification",
                "Least-privilege ephemeral CI credentials (OIDC short-lived tokens instead of long-lived static cloud keys) and restricted egress where possible",
                "Generate SBOMs, run automated vulnerability/secret scanning, and sign container images (e.g., Cosign) verified at deploy admission",
                "Isolate untrusted PR builds from production signing/deployment secrets",
            ],
            "follow_ups": [
                "Why should a pull request from an external fork never have access to production deployment secrets?",
            ],
        },
    ],
    "devops-log-quota-mid": [
        {
            "id": "dq_3",
            "topic": "Structured Logging, Retention Tiering & PII Redaction at Ingest",
            "topic_zh": "结构化日志规范、冷热分层存储与采集端脱敏",
            "prompt_en": "Your logging platform bill is growing 30% month over month, and security just discovered raw credit card numbers and JWTs in application logs. How would you architect log ingestion, scrubbing, and hot/warm/cold retention tiers without losing debugging visibility during incidents?",
            "prompt_zh": "日志平台账单每月上涨 30%，同时安全团队刚在应用日志里发现了明文银行卡号和 JWT。你会如何设计日志采集、脱敏以及热/温/冷分层存储方案，在不牺牲线上排障能力的前提下控成本并保合规？",
            "key_points": [
                "Enforce structured JSON logging with explicit schema and strip/redact PII at both SDK logger middleware and central collector (Vector/Fluent Bit/OTel)",
                "Hot/warm/cold tiering: keep 7–14 days indexed in hot search storage, archive raw logs compressed to S3/object storage for long-term compliance",
                "Drop noisy DEBUG/healthcheck logs at edge collectors and convert repetitive metrics-like logs into proper Prometheus counters",
                "Provide per-service quota visibility and chargeback/alerts when a deployment suddenly multiplies log volume",
            ],
            "follow_ups": [
                "How do you investigate a 45-day-old compliance issue if logs older than 14 days were archived to object storage?",
            ],
        },
    ],
    "devops-lb-health-mid": [
        {
            "id": "dq_3",
            "topic": "Connection Draining, Graceful Shutdown & Keep-Alive 502s",
            "topic_zh": "负载均衡优雅摘流、Keep-Alive 复用与 502 消除",
            "prompt_en": "Every time your team deploys a backend service behind Nginx/ALB, clients see a brief burst of HTTP 502 Bad Gateway errors for 2–3 seconds even though health checks look fine. What causes these deployment-time 502s, and how do you coordinate readiness probes, preStop hooks, and keep-alive timeouts to achieve zero dropped requests?",
            "prompt_zh": "每次后端发版重启时，即使健康检查看起来正常，Nginx/ALB 前面依然会爆发 2 到 3 秒的 502 Bad Gateway。造成发版期 502 的常见根因是什么？你会如何协同配置 Readiness Probe、preStop 钩子和 Keep-Alive 超时来实现零丢包发布？",
            "key_points": [
                "Async endpoint deregistration race: pod stops listening immediately on SIGTERM while LB/kube-proxy still routes traffic to its IP for a few seconds",
                "Add a `preStop` sleep (e.g., 5–10s) while failing readiness so LB drains the pod BEFORE the server stops accepting connections, then drain in-flight requests cleanly",
                "Keep-alive timeout mismatch: upstream server idle keep-alive timeout MUST be longer than the load balancer's idle timeout to avoid closing a reused socket mid-request",
                "Configure LB retries only for idempotent requests (GET/HEAD) or safely guarded endpoints",
            ],
            "follow_ups": [
                "Why shouldn't a load balancer blindly retry a failed POST payment request on a 502 timeout?",
            ],
        },
    ],
    "devops-oncall-rotation-mid": [
        {
            "id": "dq_3",
            "topic": "Runbooks, Automated Remediation & Preventing Repeat Incidents",
            "topic_zh": "运维 Runbook、故障自愈与防止同类事故复发",
            "prompt_en": "Your SRE team resolves the same disk-full and stuck-worker alerts every couple of weeks by SSHing in and running manual commands. How do you evolve from manual firefighting to reliable runbooks and safe automation, and how do you ensure postmortem action items actually get completed?",
            "prompt_zh": "SRE 团队每隔两周就要靠 SSH 登录手动处理同样的磁盘满和卡死 Worker 告警。你会如何把这种人工救火逐步演进为标准化 Runbook 与安全自愈？又该如何确保复盘报告（Postmortem）里的改进项真正落地而不是束之高阁？",
            "key_points": [
                "Start with clear, tested, version-controlled runbooks linked directly inside every paging alert",
                "Automate safe, bounded remediation (log rotation, disk quotas, liveness probes, auto-restart with circuit-breaker caps) before fixing the underlying root cause",
                "Prioritize P0/P1 postmortem action items with explicit owners, due dates, and recurring reliability review check-ins",
                "Track toil metrics (repeat alert count, MTTR) so leadership allocates sprint capacity to eliminate chronic failure modes",
            ],
            "follow_ups": [
                "What safeguards must an auto-remediation script have so it doesn't accidentally make an outage worse?",
            ],
        },
    ],
    "devops-autoscaler-hpa-senior": [
        {
            "id": "dq_3",
            "topic": "Cluster Autoscaler, Pod Disruption Budgets & Capacity Reservations",
            "topic_zh": "集群节点弹性扩容、PDB 保护与高峰容量预留",
            "prompt_en": "During a sudden 5x marketing traffic spike, your Kubernetes HPA immediately requests 60 new pods, but they stay stuck in Pending for 4 minutes waiting for cloud VMs to boot and pull a 1.5GB container image. How would you cut scale-out latency from minutes down to seconds without wildly overpaying during off-peak hours?",
            "prompt_zh": "营销活动带来 5 倍突发流量时，Kubernetes HPA 虽然立刻拉起 60 个新 Pod，但它们卡在 Pending 状态整整 4 分钟，都在等云主机启动和拉取 1.5GB 的镜像。你会如何在不大幅增加平时闲置成本的前提下，把扩容耗时从分钟级压缩到秒级？",
            "key_points": [
                "Over-provisioning / warm buffer using low-priority pause/placeholder pods that get preempted instantaneously when real pods need scheduling",
                "Shrink container images (multi-stage slim/distroless builds), use regional registries/image streaming, and keep fast node provisioning (e.g., Karpenter)",
                "Use scheduled/predictive scaling ahead of known marketing events combined with PodDisruptionBudgets (PDB) and topology spread constraints",
                "Right-size CPU/memory requests vs limits so bin-packing stays efficient without starving pods",
            ],
            "follow_ups": [
                "How can a misconfigured PodDisruptionBudget accidentally block Kubernetes node upgrades or scale-in?",
            ],
        },
    ],
    "devops-chaos-blast-senior": [
        {
            "id": "dq_3",
            "topic": "Retry Storms, Adaptive Concurrency Limits & Cascading Failures",
            "topic_zh": "重试风暴、自适应并发限流与雪崩级联故障防护",
            "prompt_en": "A downstream payment dependency slows down from 50ms to 2 seconds. Because three upstream microservice hops each retry 3 times with fixed 1-second delays, traffic multiplies by 27x and takes down the entire platform. How do you stop retry storms and prevent cascading failures across a microservice call graph?",
            "prompt_zh": "下游支付依赖响应时间从 50 毫秒劣化到 2 秒。由于上游 3 层微服务每一层都配了固定间隔 1 秒、重试 3 次，请求量瞬间被放大 27 倍并拖垮全站。你会如何遏制重试风暴并阻断微服务调用链上的级联雪崩？",
            "key_points": [
                "Retry only at a single layer (typically edge/caller closest to fault) with exponential backoff + full jitter and a strict per-service retry budget (e.g., max 10% retry ratio)",
                "Propagate end-to-end deadline / timeout budgets so downstream services abort work once the caller has already timed out",
                "Deploy circuit breakers and adaptive concurrency limiters / load shedding (reject excess load fast with 503/429)",
                "Isolate critical vs non-critical paths with separate thread/connection pools (bulkheads) and graceful fallbacks",
            ],
            "follow_ups": [
                "Why is adding random jitter to retry backoff critical even when exponential backoff is already enabled?",
            ],
        },
    ],
    "devops-terraform-plan-senior": [
        {
            "id": "dq_3",
            "topic": "Blast-Radius Isolation, Multi-Account State Layout & Drift Detection",
            "topic_zh": "Terraform 状态拆分、爆炸半径隔离与漂移巡检",
            "prompt_en": "A company keeps its entire production AWS VPC, RDS databases, EKS clusters, and 40 microservices inside a single monolithic Terraform state file. What operational and security risks does this create, and how would you refactor state boundaries, CI workflows, and drift detection safely?",
            "prompt_zh": "某公司把全套生产 AWS VPC、RDS 数据库、EKS 集群和 40 个微服务的配置全都放在同一个单体 Terraform State 文件里。这会带来哪些运维与安全风险？你会如何安全地拆分 State 边界、规划 CI 流程与配置漂移检测？",
            "key_points": [
                "Risks: huge blast radius from one bad apply, slow plan/apply times, state lock contention across teams, and overly broad IAM permissions",
                "Split state by lifecycle & ownership (foundation networking, shared data stores, per-service app stacks) and separate prod/staging accounts",
                "Refactor safely using `moved` blocks or `terraform state mv` without destroying live resources",
                "Run scheduled read-only `terraform plan` drift-detection jobs with alerts and block manual console mutations via IAM guardrails",
            ],
            "follow_ups": [
                "How do you share outputs (like VPC subnet IDs) across split Terraform states without creating fragile tight coupling?",
            ],
        },
    ],
    "devops-access-log-junior": [
        {
            "id": "dq_3",
            "topic": "Disk Space Exhaustion, Log Rotation & Open Deleted Files",
            "topic_zh": "Linux 磁盘打满排查、日志轮转与已删除文件句柄释放",
            "prompt_en": "An application server's disk hits 100% full (`df -h`), so you delete a huge 30GB Nginx access log file—yet `df -h` still shows 100% used! Why did that happen in Linux, how do you verify and recover immediately, and how do you prevent logs from filling disks in the future?",
            "prompt_zh": "线上服务器磁盘被占满 100%（df -h），你直接删掉了一个 30GB 的 Nginx 访问日志，结果再看 df -h 依然显示 100%！Linux 下为什么会出现这种现象？如何立刻确认并释放空间？长期如何防止日志打满磁盘？",
            "key_points": [
                "A running process (Nginx) still holds an open file descriptor to the unlinked inode, so Linux doesn't reclaim disk blocks until closed",
                "Verify with `lsof +L1` or `lsof | grep deleted`; recover cleanly by reloading/signaling the process (e.g., `nginx -s reopen`) or truncating (`truncate -s 0`) instead of `rm`",
                "Prevent recurrence with `logrotate` (daily/size-based rotation, compression, max retention) and monitoring alerts at 75–85% disk usage",
                "Also check inode exhaustion (`df -i`) when many tiny files exist",
            ],
            "follow_ups": [
                "Why is truncating a live log file with `> app.log` safer than `rm app.log` during an emergency?",
            ],
        },
    ],
    "devops-docker-compose-junior": [
        {
            "id": "dq_3",
            "topic": "Docker Networking, Persistent Volumes & Non-Root Container Security",
            "topic_zh": "Docker 容器网络互通、持久化卷与非 Root 安全基线",
            "prompt_en": "In Docker Compose, why can your backend container connect to PostgreSQL using the hostname `db:5432` instead of `localhost:5432`, and what happens to database data if you forget to mount a named volume? Also, why is it important to run production containers as a non-root user?",
            "prompt_zh": "在 Docker Compose 里，为什么后端容器要通过 `db:5432` 而不是 `localhost:5432` 连 PostgreSQL？如果忘了挂载持久化 Volume，重建容器时数据会怎样？另外，为什么生产容器建议用非 Root 用户运行？",
            "key_points": [
                "Each container has its own network namespace, so `localhost` refers only to itself; Docker's embedded DNS resolves Compose service names on the shared bridge network",
                "Container writable layers are ephemeral—without a named volume or bind mount, recreating/removing the container wipes the database",
                "Running as a non-root `USER` limits blast radius if an app vulnerability allows command execution or container breakout",
                "Also avoid baking `.env` secrets into image layers (pass at runtime via env_file/secret mount)",
            ],
            "follow_ups": [
                "Why can a backend container still fail to connect to `db` right at startup even when `depends_on: [db]` is set?",
            ],
        },
    ],
    "devops-cron-backup-junior": [
        {
            "id": "dq_3",
            "topic": "Backup Restore Testing, 3-2-1 Strategy & Encryption",
            "topic_zh": "备份可恢复性演练、3-2-1 备份原则与安全加密",
            "prompt_en": "Your nightly database backup cron job has reported exit code 0 for six months straight, so the team assumes backups are safe. Why is checking exit code 0 alone not enough, and what practices (like the 3-2-1 rule and restore drills) make backups truly trustworthy?",
            "prompt_zh": "每晚的数据库备份定时任务连续半年都返回退出码 0，团队觉得高枕无忧。为什么只看脚本退出码 0 远远不够？你会采取哪些措施（如 3-2-1 原则、加密和恢复演练）来确保备份在真正出事时能用得上？",
            "key_points": [
                "Silent failures: empty/truncated dumps, corrupted compression, missing schema/permissions, or cron never running at all ('dead-man's switch' monitoring)",
                "Schedule automated periodic restore tests into an isolated staging DB and verify row counts/checksums",
                "3-2-1 principle: multiple copies, off-site/cross-region storage (e.g., S3 with object lock/immutability against ransomware)",
                "Encrypt backups at rest and in transit, and separate backup delete permissions from daily app credentials",
            ],
            "follow_ups": [
                "How do you detect when a cron job completely fails to start (e.g., cron daemon crashed) if it never sends an error alert?",
            ],
        },
    ],
    "devops-ssl-dns-audit-junior": [
        {
            "id": "dq_3",
            "topic": "TLS Termination, Certificate Chain Errors & Zero-Downtime Rotation",
            "topic_zh": "TLS 终结位置、证书链缺失排障与平滑续期",
            "prompt_en": "After renewing an SSL certificate on Nginx, desktop Chrome loads the site fine, but mobile apps and `curl` fail with 'unable to verify the first certificate'. What usually causes this, and how would you monitor certificate expiry across dozens of domains so none ever expire unexpectedly?",
            "prompt_zh": "给 Nginx 更新 SSL 证书后，电脑端 Chrome 打开正常，但手机 App 和 curl 请求却报「unable to verify the first certificate」。这通常是什么原因造成的？如果你管理几十个域名，如何监控证书有效期避免意外过期？",
            "key_points": [
                "Missing intermediate CA certificate in the server config (serving leaf cert only instead of `fullchain.pem`); desktop browsers sometimes cache/AIA-fetch intermediates while curl/mobile clients fail",
                "Verify full chain with `openssl s_client -connect host:443 -showcerts`",
                "Automate renewal (Certbot/ACME + reload hook) at ~30 days before expiry instead of waiting until the last day",
                "Monitor live TLS endpoints externally (e.g., Blackbox Exporter / synthetic probes) alerting at 21d, 14d, and 7d remaining",
            ],
            "follow_ups": [
                "Why is it important to reload Nginx after Certbot renews a certificate file on disk?",
            ],
        },
    ],

    # =========================================================================
    # DATA / QA / ML_AI (6 sets)
    # =========================================================================
    "data-ecommerce-sql-mid": [
        {
            "id": "dq_3",
            "topic": "Metric Definition Drift, Null Semantics & Slowly Changing Dimensions",
            "topic_zh": "指标口径一致、SQL NULL 陷阱与缓慢变化维（SCD）",
            "prompt_en": "Product and Finance teams report two different 'Monthly Net Revenue' numbers from the same warehouse tables, and a product category change last week retroactively altered last quarter's dashboard. What SQL pitfalls (like JOIN fan-out or NULL handling) and dimensional modeling gaps cause this, and how does SCD Type 2 fix historical accuracy?",
            "prompt_zh": "产品团队和财务团队查同一套数仓表，算出来的「月净营收」却对不上；而且上周改了某个商品类目后，连上季度的历史报表数据都变了。常见的 SQL 陷阱（如 JOIN 膨胀、NULL 处理）和建模缺失会导致哪些问题？SCD Type 2（拉链表）是如何保证历史口径准确的？",
            "key_points": [
                "Common metric mismatches: timezone cutoffs, refund/cancelled order filters, gross vs net discounts, and 1:N JOIN fan-out double-counting revenue",
                "NULL pitfalls: `COUNT(*)` vs `COUNT(col)`, `NOT IN` with NULLs, `AVG` ignoring NULLs vs `COALESCE(..., 0)`",
                "SCD Type 2 preserves historical dimension attributes with `effective_from` / `effective_to` (or snapshot date) so past orders retain the category at purchase time",
                "Centralize certified metric definitions in a single semantic/dbt mart layer with automated reconciliation tests",
            ],
            "follow_ups": [
                "How would you quickly detect a JOIN fan-out bug when reviewing a teammate's SQL query?",
            ],
        },
    ],
    "data-etl-pipeline-mid": [
        {
            "id": "dq_3",
            "topic": "Schema Evolution, Partitioning Strategy & Small-File Compaction",
            "topic_zh": "数据管道 Schema 演进、分区设计与小文件治理",
            "prompt_en": "An upstream service adds a new optional JSON field and changes an integer column to a string without warning, breaking your nightly Parquet ETL job. How would you handle schema evolution safely in an analytics pipeline, and how do you avoid the 'small files problem' in object-storage data lakes?",
            "prompt_zh": "上游业务服务未提前通知就新增了一个可选 JSON 字段，还把某个整型字段改成了字符串，直接把你每晚的 Parquet ETL 任务跑挂了。你会如何在数据管道中安全应对 Schema 演进？另外，对象存储数据湖里的「小文件问题」该如何治理？",
            "key_points": [
                "Enforce producer-consumer schema contracts (Schema Registry / Avro / Protobuf) and validate at ingestion; quarantine breaking records to a dead-letter bucket instead of silently corrupting tables",
                "Support backward-compatible additive changes cleanly while alerting on breaking type changes",
                "Choose partition keys matching query patterns (typically event_date) without over-partitioning by high-cardinality columns like user_id",
                "Run periodic file compaction (e.g., Iceberg/Delta Lake optimize or Spark coalesce) to merge tiny files into ~128–256MB Parquet files",
            ],
            "follow_ups": [
                "Why do thousands of 100KB Parquet files degrade warehouse query speed so severely?",
            ],
        },
    ],
    "qa-api-contract-mid": [
        {
            "id": "dq_3",
            "topic": "Test Pyramid Balance, Test Data Isolation & CI Pipeline Speed",
            "topic_zh": "测试金字塔配比、测试数据隔离与 CI 执行提速",
            "prompt_en": "Your company's CI suite takes 45 minutes per PR because 70% of coverage lives in slow browser E2E tests sharing one staging database, causing frequent cross-PR interference. How would you rebalance the test strategy, isolate test data, and cut PR feedback time under 10 minutes?",
            "prompt_zh": "公司每次提 PR 跑 CI 要花 45 分钟，因为 70% 的用例都是跑在同一个共享测试库上的慢速浏览器 E2E 测试，不同 PR 之间还经常互相污染数据。你会如何重构测试分层、做好测试数据隔离，并把 PR 反馈时间压到 10 分钟以内？",
            "key_points": [
                "Rebalance toward the test pyramid: fast deterministic unit + API/component/contract tests on every PR; reserve E2E for a lean set of critical user journeys",
                "Isolate test data via ephemeral per-run containers/transactions or unique tenant/entity factories (no shared mutable fixtures)",
                "Parallelize test shards in CI, run impacted/smoke subsets on PR and full regression nightly/pre-release",
                "Quarantine flaky tests with tracked SLOs so engineers trust red builds again",
            ],
            "follow_ups": [
                "What kinds of bugs can only be caught by an E2E or integration test rather than unit tests?",
            ],
        },
    ],
    "qa-release-gate-junior": [
        {
            "id": "dq_3",
            "topic": "Regression Testing, Risk-Based Prioritization & Release Go/No-Go",
            "topic_zh": "回归测试范围评估、风险分级与上线 Go/No-Go 决策",
            "prompt_en": "It's Friday 4 PM and an engineer pushes a hotfix touching the checkout discount calculation, asking to ship in 30 minutes. You don't have time to run the entire 3-hour manual regression suite. How do you prioritize what to test, and what criteria would make you block the release?",
            "prompt_zh": "周五下午 4 点，开发紧急提交了一个修改「结账折扣计算」的热修复，希望 30 分钟后上线，但完整手工回归要 3 小时。你会如何按风险优先级挑选必测场景？什么情况下你会果断叫停这次发布？",
            "key_points": [
                "Risk-based testing: focus first on the changed discount paths (boundary amounts, stacking coupons, 0%/100% discounts, rounding/currency, negative/empty inputs)",
                "Run core smoke checks on adjacent revenue-critical flows (add to cart, checkout, payment, order total consistency, refund)",
                "Verify automated unit/API test pass, rollback plan, and monitoring/feature-flag readiness",
                "Block release on any Sev1/Sev2 defect (wrong charges, payment failures, data corruption) or missing rollback safety",
            ],
            "follow_ups": [
                "After a hotfix ships safely, what follow-up test work should happen the next week?",
            ],
        },
    ],
    "ml-rag-retrieval-mid": [
        {
            "id": "dq_3",
            "topic": "Offline & Online RAG Evaluation, Chunking Strategy & Access Control",
            "topic_zh": "RAG 离线与在线评估体系、切块策略与文档权限隔离",
            "prompt_en": "You are launching an internal enterprise RAG assistant over HR, Engineering, and Finance documents. How would you build an objective evaluation dataset to measure retrieval and answer quality before launch, and how do you guarantee an intern's query never retrieves confidential Finance chunks?",
            "prompt_zh": "你正在上线一个面向公司内部 HR、研发和财务文档的 RAG 问答助手。上线前你会如何搭建客观的离线评估集来分别衡量检索质量和生成质量？另外，如何确保实习生的提问绝对不会召回机密财务文档的切片？",
            "key_points": [
                "Build a golden eval set of real queries + expected source docs/answers; evaluate retrieval (Recall@K, MRR/NDCG) separately from generation (faithfulness/groundedness, answer relevance)",
                "Tune chunk size, overlap, metadata enrichment, and hybrid retrieval (BM25 + dense embeddings + reranker) using eval metrics rather than guesswork",
                "Enforce document ACLs/permissions via pre-filtering metadata inside the vector/search index at query time (never rely on prompt instructions to hide secret chunks!)",
                "Track online user feedback (thumbs up/down, citation clicks, abstain rate) to continuously expand the eval set",
            ],
            "follow_ups": [
                "Why is post-filtering permissions AFTER Top-K vector search dangerous for recall and latency?",
            ],
        },
    ],
    "ml-model-metrics-senior": [
        {
            "id": "dq_3",
            "topic": "Production Concept Drift, Shadow Deployments & Decision Thresholds",
            "topic_zh": "线上概念漂移监控、影子发布与业务阈值动态调优",
            "prompt_en": "Your fraud detection model achieved strong offline AUC, but two months after launch fraudsters adapt their tactics and chargeback losses creep up—yet ground-truth chargeback labels arrive 30 days late. How do you detect model degradation early before labels arrive, and how do you safely roll out a retrained model in production?",
            "prompt_zh": "你的反欺诈模型离线 AUC 表现很好，但上线两个月后黑产变换了手法，拒付损失悄悄攀升，而真实拒付标签要延迟 30 天才能回流。在真实标签到达之前，你如何尽早发现模型退化？重新训练的新模型又该如何安全上线？",
            "key_points": [
                "Monitor upstream feature distribution drift (PSI/KS/null-rate spikes) and prediction score distribution shift as leading indicators before delayed labels arrive",
                "Use proxy short-term signals (manual review overturn rate, customer dispute rate, velocity rule triggers) to spot concept drift early",
                "Roll out retrained models via shadow mode (score live traffic without acting) -> calibrated threshold selection optimizing expected business cost -> canary/A-B ramp with automated fallback",
                "Log exact feature vectors and model version at inference time so offline retraining stays free of training-serving skew",
            ],
            "follow_ups": [
                "Why can a model with the exact same ROC-AUC still require re-calibrating its probability threshold after retraining?",
            ],
        },
    ],
}
